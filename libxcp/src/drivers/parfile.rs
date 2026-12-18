/*
 * Copyright © 2018, Steve Smith <tarkasteve@gmail.com>
 *
 * This program is free software: you can redistribute it and/or
 * modify it under the terms of the GNU General Public License version
 * 3 as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful, but
 * WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

//! Parallelise copying at the file level. This can improve speed on
//! modern NVME devices, but can bottleneck on larger files.

use crossbeam_channel as cbc;
use log::{debug, error, info};
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use crate::config::Config;
use crate::control::{is_cancelled_error, JobControl};
use crate::drivers::{collect_join, copy_special, CopyDriver, Failures};
use crate::errors::{Result, XcpError};
use crate::feedback::{StatusUpdate, StatusUpdater};
use crate::operations::{replace_link_target, CopyHandle, Operation, tree_walker};

// ********************************************************************** //

pub struct Driver {
    config: Arc<Config>,
}

impl Driver {
    pub fn new(config: Arc<Config>) -> Result<Self> {
        Ok(Self {
            config,
        })
    }
}

impl CopyDriver for Driver {
    fn copy_with_control(
        &self,
        sources: Vec<PathBuf>,
        dest: &Path,
        stats: Arc<dyn StatusUpdater>,
        control: JobControl,
    ) -> Result<()> {
        let (work_tx, work_rx) = cbc::unbounded();

        // Thread which walks the file tree and sends jobs to the
        // workers. The worker tx channel is moved to the walker so it is
        // closed, which will cause the workers to shutdown on completion.
        let walk_worker = {
            let sc = stats.clone();
            let d = dest.to_path_buf();
            let o = self.config.clone();
            let ctl = control.clone();
            thread::spawn(move || tree_walker(sources, &d, &o, work_tx, sc, ctl))
        };

        // Worker threads. Will consume work and then shutdown once the
        // queue is closed by the walker.
        let failures = Arc::new(Failures::new(&self.config));
        let nworkers = self.config.num_workers();
        let mut joins = Vec::with_capacity(nworkers);
        for _ in 0..nworkers {
            let copy_worker = {
                let wrx = work_rx.clone();
                let sc = stats.clone();
                let conf = self.config.clone();
                let ctl = control.clone();
                let fl = failures.clone();
                thread::spawn(move || copy_worker(wrx, &conf, sc, ctl, &fl))
            };
            joins.push(copy_worker);
        }

        let mut cancelled = false;
        // Join every thread before returning, so no worker is still
        // writing after copy() returns; report the first error.
        let mut first_err = collect_join(walk_worker.join(), "Error walking copy tree", &control, &mut cancelled).err();
        for handle in joins {
            let r = collect_join(handle.join(), "Error during copy operation", &control, &mut cancelled);
            if let Err(e) = r {
                first_err.get_or_insert(e);
            }
        }
        if let Some(e) = first_err {
            return Err(e);
        }

        if cancelled {
            return Err(XcpError::Cancelled.into());
        }
        failures.result()
    }

}

// ********************************************************************** //

fn copy_worker(
    work: cbc::Receiver<Operation>,
    config: &Arc<Config>,
    updates: Arc<dyn StatusUpdater>,
    control: JobControl,
    failures: &Failures,
) -> Result<()> {
    debug!("Starting copy worker {:?}", thread::current().id());
    for op in work {
        control.check()?;
        if failures.stopped() {
            debug!("Copy worker {:?}: disk full, stopping", thread::current().id());
            break;
        }
        debug!("Received operation {op:?}");

        match op {
            Operation::Copy(from, to) => {
                info!("Worker[{:?}]: Copy {:?} -> {:?}", thread::current().id(), from, to);
                // copy_file() sends back its own updates, but we should
                // send back any errors as they may have occurred
                // before the copy started..
                let size = from.metadata().map(|m| m.len()).unwrap_or(0);
                updates.send(StatusUpdate::FileStart { path: from.clone(), size })?;
                let started = Instant::now();
                let r = CopyHandle::new(&from, &to, config, &control)
                    .and_then(|hdl| hdl.copy_file(&updates));
                if r.is_ok() {
                    updates.send(StatusUpdate::FileEnd {
                        path: from.clone(),
                        size,
                        elapsed: started.elapsed(),
                    })?;
                }
                if let Err(e) = r {
                    if is_cancelled_error(&e) {
                        info!("Worker[{:?}]: Cancelled during {:?}", thread::current().id(), from);
                        return Err(e)
                    }
                    if !failures.keep_going() {
                        updates.send(StatusUpdate::Error(XcpError::CopyError(e.to_string())))?;
                        error!("Error copying: {from:?} -> {to:?}; aborting.");
                        return Err(e)
                    }
                    failures.go_on(&from, e, &updates)?;
                }
            }

            Operation::Link(from, to) => {
                info!("Worker[{:?}]: Symlink {:?} -> {:?}", thread::current().id(), from, to);
                if let Err(e) = replace_link_target(&to, config) {
                    failures.go_on(&from, e, &updates)?;
                    continue;
                }
                if let Err(e) = symlink(&from, &to) {
                    if failures.keep_going() {
                        failures.go_on(&from, e.into(), &updates)?;
                        continue;
                    }
                    updates.send(StatusUpdate::Error(XcpError::CopyError(e.to_string())))?;
                    error!("Error symlinking: {from:?} -> {to:?}; aborting.");
                    return Err(e.into())
                }
            }

            Operation::Special(from, to) => {
                info!("Worker[{:?}]: Special file {:?} -> {:?}", thread::current().id(), from, to);
                if let Err(e) = copy_special(&from, &to, config) {
                    failures.go_on(&from, e, &updates)?;
                }
            }

        }
    }
    debug!("Copy worker {:?} shutting down", thread::current().id());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::{self, Permissions};
    use std::os::unix::fs::PermissionsExt;
    use std::sync::Mutex;
    use tempfile::TempDir;

    struct Recorder(Mutex<Vec<StatusUpdate>>);

    impl StatusUpdater for Recorder {
        fn send(&self, update: StatusUpdate) -> Result<()> {
            self.0.lock().unwrap().push(update);
            Ok(())
        }
    }

    /// Counts `FileStart` and `Error` updates and fails every `Copied`
    /// with ENOSPC, as a full destination would.
    #[derive(Default)]
    struct FullDisk {
        starts: Mutex<u32>,
        errors: Mutex<u32>,
    }

    impl StatusUpdater for FullDisk {
        fn send(&self, update: StatusUpdate) -> Result<()> {
            match update {
                StatusUpdate::FileStart { .. } => *self.starts.lock().unwrap() += 1,
                StatusUpdate::Error(_) => *self.errors.lock().unwrap() += 1,
                StatusUpdate::Copied(_) => return Err(std::io::Error::from_raw_os_error(28).into()),
                _ => {}
            }
            Ok(())
        }
    }

    // In keep-going mode a full disk stops the copy at the first file
    // and is reported, instead of failing every remaining file.
    #[test]
    fn keep_going_stops_on_full_disk() {
        let dir = TempDir::new().unwrap();
        let src = dir.path().join("src");
        fs::create_dir(&src).unwrap();
        for i in 0..5 {
            fs::write(src.join(format!("f{i}")), b"data").unwrap();
        }
        let dest = dir.path().join("dest");

        let config = Arc::new(Config { workers: 1, keep_going: true, ..Config::default() });
        let updates = Arc::new(FullDisk::default());
        let r = Driver::new(config).unwrap().copy(vec![src], &dest, updates.clone());

        let err = r.unwrap_err();
        assert!(crate::drivers::is_disk_full(err.chain()), "not the ENOSPC error: {err}");
        assert_eq!(*updates.starts.lock().unwrap(), 1, "copy went on after a full disk");
        assert_eq!(*updates.errors.lock().unwrap(), 1);
    }

    /// Fails the `Copied` of the thread copying `small` with ENOSPC;
    /// the thread copying `big` sleeps first and then marks itself done.
    #[derive(Default)]
    struct OneFullOneSlow {
        failing: Mutex<Option<thread::ThreadId>>,
        slow_done: std::sync::atomic::AtomicBool,
    }

    impl StatusUpdater for OneFullOneSlow {
        fn send(&self, update: StatusUpdate) -> Result<()> {
            let me = thread::current().id();
            match update {
                StatusUpdate::FileStart { path, .. } if path.ends_with("small") => {
                    *self.failing.lock().unwrap() = Some(me);
                }
                StatusUpdate::FileStart { path, .. } if path.ends_with("big") => {
                    thread::sleep(std::time::Duration::from_millis(300));
                    self.slow_done.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                StatusUpdate::Copied(_) if *self.failing.lock().unwrap() == Some(me) => {
                    return Err(std::io::Error::from_raw_os_error(28).into());
                }
                _ => {}
            }
            Ok(())
        }
    }

    // When one worker fails, copy() still joins the others before it
    // returns, so none of them is working after it.
    #[test]
    fn failed_worker_joins_the_others() {
        let dir = TempDir::new().unwrap();
        let src = dir.path().join("src");
        fs::create_dir(&src).unwrap();
        fs::write(src.join("small"), b"data").unwrap();
        fs::write(src.join("big"), b"data").unwrap();
        let dest = dir.path().join("dest");

        let config = Arc::new(Config { workers: 2, ..Config::default() });
        let updates = Arc::new(OneFullOneSlow::default());
        let r = Driver::new(config).unwrap().copy(vec![src], &dest, updates.clone());

        let err = r.unwrap_err();
        assert!(crate::drivers::is_disk_full(err.chain()), "not the ENOSPC error: {err}");
        assert!(updates.slow_done.load(std::sync::atomic::Ordering::SeqCst),
                "copy() returned while a worker was still running");
    }

    #[test]
    fn failed_symlink_fails_the_copy() {
        let dir = TempDir::new().unwrap();
        let src = dir.path().join("link");
        symlink("target", &src).unwrap();
        let rodir = dir.path().join("ro");
        fs::create_dir(&rodir).unwrap();
        fs::set_permissions(&rodir, Permissions::from_mode(0o555)).unwrap();
        if fs::write(rodir.join("probe"), b"").is_ok() {
            eprintln!("skipping: read-only directory is writable (root?)");
            return;
        }
        let dest = rodir.join("link");

        let config = Arc::new(Config { workers: 1, ..Config::default() });
        let updates = Arc::new(Recorder(Mutex::new(Vec::new())));
        let r = Driver::new(config).unwrap()
            .copy(vec![src], &dest, updates.clone());

        fs::set_permissions(&rodir, Permissions::from_mode(0o755)).unwrap();
        assert!(r.is_err(), "symlink into a read-only directory should fail the copy");
        assert!(updates.0.lock().unwrap().iter().any(|u| matches!(u, StatusUpdate::Error(_))),
                "no StatusUpdate::Error sent");
        assert!(dest.symlink_metadata().is_err());
    }
}
