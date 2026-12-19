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
use log::debug;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;

use crate::config::Config;
use crate::control::JobControl;
use crate::drivers::{run_driver, run_operation, with_failed, CopyDriver, Failures, FileCopied};
use crate::errors::Result;
use crate::feedback::StatusUpdater;
use crate::operations::{CopyHandle, Operation};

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
        // One worker per file: each copies whole files from the queue.
        let failures = Failures::new(&self.config);
        let worker = |work| copy_worker(work, &self.config, &stats, &control, &failures);
        let r = run_driver(sources, dest, &self.config, &stats, &control, self.config.num_workers(), worker);
        with_failed(r, failures.failed())
    }
}

// ********************************************************************** //

fn copy_worker(
    work: cbc::Receiver<Operation>,
    config: &Arc<Config>,
    updates: &Arc<dyn StatusUpdater>,
    control: &JobControl,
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
        run_operation(op, config, updates, failures, |from, to, _size| {
            CopyHandle::new(from, to, config, control)?.copy_file(updates)?;
            Ok(FileCopied::Done)
        })?;
    }
    debug!("Copy worker {:?} shutting down", thread::current().id());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feedback::StatusUpdate;
    use std::fs::{self, Permissions};
    use std::os::unix::fs::{symlink, PermissionsExt};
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
                StatusUpdate::Error { .. } => *self.errors.lock().unwrap() += 1,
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
        assert!(updates.0.lock().unwrap().iter().any(|u| matches!(u, StatusUpdate::Error { .. })),
                "no StatusUpdate::Error sent");
        assert!(dest.symlink_metadata().is_err());
    }
}
