/*
 * Copyright © 2018-2019, Steve Smith <tarkasteve@gmail.com>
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

//! Support for pluggable copy drivers.
//!
//! Two drivers are currently supported:
//! * `parfile`: Parallelise copying at the file level. This can improve
//!   speed on modern NVME devices, but can bottleneck on larger files.
//! * `parblock`: Parallelise copying at the block level. Block-size is
//!   configurable. This can have better performance for large files,
//!   but has a higher overhead.
//!
//! Drivers are configured with the [Config] struct. A convenience
//! function [load_driver()] is provided to load a dynamic-dispatched
//! instance of each driver.
//!
//! # Example
//!
//! See the example in top-level module.

pub mod parfile;
#[cfg(feature = "parblock")]
pub mod parblock;

use std::error::Error;
use std::fmt::Display;
use std::io;
use std::path::{Path, PathBuf};
use std::result;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use crossbeam_channel as cbc;
use log::{error, info};

use crate::config::Config;
use crate::control::{is_cancelled_error, JobControl};
use crate::errors::{Result, XcpError};
use crate::feedback::{StatusUpdate, StatusUpdater};
use crate::operations::{copy_link, copy_special, tree_walker, Operation};

/// The trait specifying driver operations; drivers should implement
/// this.
pub trait CopyDriver {
    /// Recursively copy a set of directories or files to a
    /// destination. `dest` can be a file if a single file is provided
    /// the source.  `StatusUpdater.send()` will be called with
    /// `StatusUpdate` objects depending on the driver configuration.
    /// `copy()` itself will block until all work is complete, so
    /// should be run in a thread if real-time updates are required.
    fn copy(&self, sources: Vec<PathBuf>, dest: &Path, stats: Arc<dyn StatusUpdater>) -> Result<()> {
        self.copy_with_control(sources, dest, stats, JobControl::new())
    }

    /// As [CopyDriver::copy()], but the copy can be cancelled or
    /// paused through `control` (see [crate::control]). A cancelled
    /// copy waits for its workers, removes the partially written
    /// file(s) and returns [XcpError::Cancelled].
    fn copy_with_control(
        &self,
        sources: Vec<PathBuf>,
        dest: &Path,
        stats: Arc<dyn StatusUpdater>,
        control: JobControl,
    ) -> Result<()>;
}

/// Collect the result of a joined driver thread. Without a cancel, an
/// error (or a panic) is returned at once, as before. Once the job is
/// cancelled, any error, whether `Cancelled` or another one raised
/// while stopping, is recorded in `cancelled` instead, so the caller
/// still joins its other threads (which remove their partial files)
/// before it returns [XcpError::Cancelled].
pub(crate) fn collect_join(
    joined: thread::Result<Result<()>>,
    msg: &str,
    control: &JobControl,
    cancelled: &mut bool,
) -> Result<()> {
    let r = match joined {
        Ok(r) => r,
        Err(_) => Err(XcpError::CopyError(msg.to_string()).into()),
    };
    match r {
        Ok(()) => Ok(()),
        Err(e) if *cancelled || control.is_cancelled() || is_cancelled_error(&e) => {
            *cancelled = true;
            Ok(())
        }
        Err(e) => Err(e),
    }
}

/// The per-file failures of a copy in keep-going mode
/// ([Config::keep_going]).
pub(crate) struct Failures {
    keep_going: bool,
    count: AtomicU64,
    /// A full disk stopped the copy: workers take no more files.
    stopped: AtomicBool,
}

impl Failures {
    pub(crate) fn new(config: &Config) -> Self {
        Self { keep_going: config.keep_going, count: AtomicU64::new(0), stopped: AtomicBool::new(false) }
    }

    pub(crate) fn keep_going(&self) -> bool {
        self.keep_going
    }

    /// A full disk stopped the copy in keep-going mode: copy no more
    /// files.
    pub(crate) fn stopped(&self) -> bool {
        self.stopped.load(Ordering::Relaxed)
    }

    /// Count a failed file and report its error once, naming `path`.
    pub(crate) fn record(&self, path: &Path, err: &dyn Display, updates: &Arc<dyn StatusUpdater>) -> Result<()> {
        self.count.fetch_add(1, Ordering::Relaxed);
        error!("Error copying {path:?}: {err}; continuing.");
        send_error(Some(path), err, updates)
    }

    /// Handle the error `err` of the file `path`. In keep-going mode
    /// record it and return `Ok` so the caller goes on with the next
    /// file. Otherwise, and for errors that stop any copy
    /// ([crate::config::Conflict::Abort], a full disk), report it and return it; a full
    /// disk also stops the other workers. A cancel is returned as it is.
    pub(crate) fn go_on(&self, path: &Path, err: anyhow::Error, updates: &Arc<dyn StatusUpdater>) -> Result<()> {
        if is_cancelled_error(&err) {
            return Err(err);
        }
        if self.keep_going && !stops_copy(&err) {
            return self.record(path, &err, updates);
        }
        if self.keep_going && is_disk_full(err.chain()) {
            self.stopped.store(true, Ordering::Relaxed);
        }
        error!("Error copying {path:?}: {err}; stopping.");
        send_error(Some(path), &err, updates)?;
        Err(err)
    }

    /// The number of failed files so far.
    pub(crate) fn failed(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    /// The copy's result once all files are done: [XcpError::FilesFailed]
    /// if any file failed.
    pub(crate) fn result(&self) -> Result<()> {
        with_failed(Ok(()), self.failed())
    }
}

/// Add `n` failed files to the result `r` of a copy: an [XcpError::FilesFailed]
/// count grows by `n`, success becomes `FilesFailed(n)`, and any other
/// error is kept as it is.
pub(crate) fn with_failed(r: Result<()>, n: u64) -> Result<()> {
    if n == 0 {
        return r;
    }
    match r {
        Ok(()) => Err(XcpError::FilesFailed(n).into()),
        Err(e) => match e.downcast_ref::<XcpError>() {
            Some(XcpError::FilesFailed(m)) => Err(XcpError::FilesFailed(m + n).into()),
            _ => Err(e),
        },
    }
}

/// Send `err` as a [StatusUpdate::Error] for `path`.
pub(crate) fn send_error(path: Option<&Path>, err: &dyn Display, updates: &Arc<dyn StatusUpdater>) -> Result<()> {
    let err = XcpError::CopyError(err.to_string());
    updates.send(StatusUpdate::Error { path: path.map(Path::to_path_buf), err })
}

/// Report an error of the tree walk, which is not sent as it happens,
/// before the driver returns it. A cancel is not an error, and an
/// [XcpError::EarlyShutdown] was reported by the walker itself.
pub(crate) fn report_walk_error(r: Result<()>, updates: &Arc<dyn StatusUpdater>) -> Result<()> {
    if let Err(e) = &r
        && !is_cancelled_error(e)
        && !matches!(e.downcast_ref::<XcpError>(), Some(XcpError::EarlyShutdown(_)))
    {
        send_error(None, e, updates)?;
    }
    r
}

/// Errors that stop the copy even in keep-going mode.
pub(crate) fn stops_copy(err: &anyhow::Error) -> bool {
    is_cancelled_error(err)
        || matches!(err.downcast_ref::<XcpError>(), Some(XcpError::DestinationExists(..)))
        || is_disk_full(err.chain())
}

/// Whether an error in `chain` (an error and its sources) is ENOSPC or
/// EDQUOT: the destination is full, so every further file would fail.
pub(crate) fn is_disk_full<'a>(mut chain: impl Iterator<Item = &'a (dyn Error + 'static)>) -> bool {
    fn full(kind: io::ErrorKind) -> bool {
        matches!(kind, io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded)
    }
    chain.any(|e| {
        if let Some(io) = e.downcast_ref::<io::Error>() {
            return full(io.kind());
        }
        // libfs::Error is transparent: its source skips the wrapped error.
        match e.downcast_ref::<libfs::Error>() {
            Some(libfs::Error::IOError(io)) => full(io.kind()),
            Some(libfs::Error::OSError(errno)) => full(io::Error::from_raw_os_error(errno.raw_os_error()).kind()),
            _ => false,
        }
    })
}

/// Run a copy job: walk `sources` on one thread and hand the operations
/// to `consumers` threads, each running `consumer` until the queue is
/// closed. Every thread is joined before this returns, so nothing is
/// still writing afterwards. Returns the first error (a walk error is
/// reported first), or [XcpError::Cancelled] once the job is cancelled.
/// In keep-going mode the entries the walk failed on are added to the
/// result's [XcpError::FilesFailed] count (see [with_failed]).
pub(crate) fn run_driver<F>(
    sources: Vec<PathBuf>,
    dest: &Path,
    config: &Config,
    stats: &Arc<dyn StatusUpdater>,
    control: &JobControl,
    consumers: usize,
    consumer: F,
) -> Result<()>
where
    F: Fn(cbc::Receiver<Operation>) -> Result<()> + Sync,
{
    let (work_tx, work_rx) = cbc::unbounded();
    let walk_failures = Failures::new(config);
    let r = thread::scope(|s| {
        // The walker owns the sender, so the queue closes when it ends
        // and the consumers shut down once it is drained.
        let walker = {
            let (st, ctl) = (stats.clone(), control.clone());
            let failures = &walk_failures;
            s.spawn(move || tree_walker(sources, dest, config, work_tx, st, ctl, failures))
        };
        let joins: Vec<_> = (0..consumers)
            .map(|_| {
                let rx = work_rx.clone();
                let consumer = &consumer;
                s.spawn(move || consumer(rx))
            })
            .collect();
        drop(work_rx);

        let mut cancelled = false;
        let walked = match collect_join(walker.join(), "Error walking copy tree", control, &mut cancelled) {
            // Every consumer stopped early; their own errors say why.
            Err(e) if e.downcast_ref::<cbc::SendError<Operation>>().is_some() => Ok(()),
            r => r,
        };
        let mut first_err = report_walk_error(walked, stats).err();
        for join in joins {
            if let Err(e) = collect_join(join.join(), "Error during copy operation", control, &mut cancelled) {
                first_err.get_or_insert(e);
            }
        }
        match first_err {
            Some(e) => Err(e),
            None if cancelled => Err(XcpError::Cancelled.into()),
            None => Ok(()),
        }
    });
    with_failed(r, walk_failures.failed())
}

/// How a driver's copy of one file went, if it did not fail.
pub(crate) enum FileCopied {
    /// The file is copied: [run_operation] sends its `FileEnd`.
    Done,
    /// The copy is queued; the driver sends `FileEnd` when it finishes.
    Queued,
}

/// Carry out one operation from the walker, the same way in every
/// driver. A file is announced with `FileStart` and handed to `copy`
/// (source, destination, size), the driver's own scheduling of its
/// bytes; links and special files are near-instant and made inline.
/// Errors are handled by `failures` (see [Failures::go_on]).
pub(crate) fn run_operation(
    op: Operation,
    config: &Config,
    updates: &Arc<dyn StatusUpdater>,
    failures: &Failures,
    copy: impl FnOnce(&Path, &Path, u64) -> Result<FileCopied>,
) -> Result<()> {
    let id = thread::current().id();
    let (from, r) = match op {
        Operation::Copy(from, to) => {
            info!("Worker[{id:?}]: Copy {from:?} -> {to:?}");
            let size = from.metadata().map(|m| m.len()).unwrap_or(0);
            updates.send(StatusUpdate::FileStart { path: from.clone(), size })?;
            let started = Instant::now();
            match copy(&from, &to, size) {
                Ok(FileCopied::Done) => {
                    let elapsed = started.elapsed();
                    return updates.send(StatusUpdate::FileEnd { path: from, size, elapsed });
                }
                Ok(FileCopied::Queued) => return Ok(()),
                Err(e) => (from, Err(e)),
            }
        }
        Operation::Link { from, text, to } => {
            info!("Worker[{id:?}]: Symlink {from:?} ({text:?}) -> {to:?}");
            let r = copy_link(&text, &to, config);
            (from, r)
        }
        Operation::Special(from, to) => {
            info!("Worker[{id:?}]: Special file {from:?} -> {to:?}");
            let r = copy_special(&from, &to, config);
            (from, r)
        }
    };
    match r {
        Ok(()) => Ok(()),
        Err(e) => failures.go_on(&from, e, updates),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn other_error() -> thread::Result<Result<()>> {
        Ok(Err(XcpError::CopyError("No space left on device".to_string()).into()))
    }

    // Linux errno values.
    const ENOSPC: i32 = 28;
    const EDQUOT: i32 = 122;
    const EACCES: i32 = 13;

    fn os_error(code: i32) -> anyhow::Error {
        io::Error::from_raw_os_error(code).into()
    }

    /// Keeps the `Error` updates: path and message.
    struct Errors(std::sync::Mutex<Vec<(Option<PathBuf>, String)>>);

    impl StatusUpdater for Errors {
        fn send(&self, update: StatusUpdate) -> Result<()> {
            if let StatusUpdate::Error { path, err } = update {
                self.0.lock().unwrap().push((path, err.to_string()));
            }
            Ok(())
        }
    }

    fn errors() -> (Arc<Errors>, Arc<dyn StatusUpdater>) {
        let errors = Arc::new(Errors(std::sync::Mutex::new(Vec::new())));
        let updates: Arc<dyn StatusUpdater> = errors.clone();
        (errors, updates)
    }

    #[test]
    fn full_disk_stops_copy() {
        assert!(stops_copy(&os_error(ENOSPC)));
        assert!(stops_copy(&os_error(EDQUOT)));
        assert!(stops_copy(&os_error(ENOSPC).context("writing block")));
        assert!(stops_copy(&libfs::Error::IOError(io::Error::from_raw_os_error(EDQUOT)).into()));
        assert!(!stops_copy(&os_error(EACCES)));
        assert!(!stops_copy(&XcpError::CopyError("No space left on device".to_string()).into()));
    }

    // In keep-going mode a full disk is reported, stops the workers and
    // fails the copy; another error is counted and the copy goes on.
    #[test]
    fn keep_going_stops_on_full_disk() {
        let failures = Failures::new(&Config { keep_going: true, ..Config::default() });
        let (errors, updates) = errors();

        assert!(failures.go_on(Path::new("a"), os_error(EACCES), &updates).is_ok());
        assert!(!failures.stopped());
        let r = failures.go_on(Path::new("b"), os_error(ENOSPC), &updates);
        assert!(is_disk_full(r.unwrap_err().chain()));
        assert!(failures.stopped());
        let errors = errors.0.lock().unwrap();
        assert_eq!(errors.len(), 2);
        assert_eq!(errors[1].0.as_deref(), Some(Path::new("b")));
        assert!(errors[1].1.starts_with("Error during copy: No space left"), "{}", errors[1].1);
    }

    // An error that stops the copy is reported, with its path, in either
    // mode; a cancel is not reported.
    #[test]
    fn stopping_errors_are_reported() {
        for keep_going in [false, true] {
            let failures = Failures::new(&Config { keep_going, ..Config::default() });
            let (errors, updates) = errors();
            let exists = XcpError::DestinationExists("exists", PathBuf::from("t")).into();
            assert!(failures.go_on(Path::new("a"), exists, &updates).is_err());
            assert!(failures.go_on(Path::new("b"), XcpError::Cancelled.into(), &updates).is_err());
            let errors = errors.0.lock().unwrap();
            assert_eq!(errors.len(), 1, "keep_going {keep_going}: {errors:?}");
            assert_eq!(errors[0].0.as_deref(), Some(Path::new("a")));
        }
    }

    // A walk error is reported without a path; a cancel or an early
    // shutdown (reported by the walker) is not.
    #[test]
    fn with_failed_adds_to_the_count() {
        let count = |r: Result<()>| match r.unwrap_err().downcast_ref::<XcpError>() {
            Some(XcpError::FilesFailed(n)) => Some(*n),
            _ => None,
        };
        assert!(with_failed(Ok(()), 0).is_ok());
        assert_eq!(count(with_failed(Ok(()), 2)), Some(2));
        assert_eq!(count(with_failed(Err(XcpError::FilesFailed(3).into()), 2)), Some(5));
        assert_eq!(count(with_failed(Err(XcpError::Cancelled.into()), 2)), None);
    }

    #[test]
    fn walk_errors_are_reported() {
        let (errors, updates) = errors();
        assert!(report_walk_error(Err(os_error(EACCES)), &updates).is_err());
        assert!(report_walk_error(Err(XcpError::Cancelled.into()), &updates).is_err());
        assert!(report_walk_error(Err(XcpError::EarlyShutdown("x").into()), &updates).is_err());
        assert!(report_walk_error(Ok(()), &updates).is_ok());
        let errors = errors.0.lock().unwrap();
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert_eq!(errors[0].0, None);
    }

    /// Keeps a summary of every update except `Copied`, whose count
    /// depends on how the driver splits the bytes: only its total is kept.
    #[derive(Default)]
    struct Kinds {
        kinds: std::sync::Mutex<Vec<String>>,
        copied: AtomicU64,
    }

    impl StatusUpdater for Kinds {
        fn send(&self, update: StatusUpdate) -> Result<()> {
            let name = |p: &Path| p.file_name().unwrap().to_string_lossy().into_owned();
            let kind = match update {
                StatusUpdate::Copied(n) => {
                    self.copied.fetch_add(n, Ordering::Relaxed);
                    return Ok(());
                }
                StatusUpdate::Size(n) => format!("Size {n}"),
                StatusUpdate::ScanDone { files, bytes } => format!("ScanDone {files} {bytes}"),
                StatusUpdate::FileStart { path, size } => format!("FileStart {} {size}", name(&path)),
                StatusUpdate::FileEnd { path, size, .. } => format!("FileEnd {} {size}", name(&path)),
                StatusUpdate::Skipped { path, reason } => format!("Skipped {} {reason:?}", name(&path)),
                StatusUpdate::Error { path, .. } => format!("Error {:?}", path.as_deref().map(name)),
            };
            self.kinds.lock().unwrap().push(kind);
            Ok(())
        }
    }

    // Both drivers report the same updates for the same tree: files of
    // several sizes, a symlink, a fifo, an unreadable file (keep-going),
    // and a file skipped because its destination exists.
    #[cfg(feature = "parblock")]
    #[test]
    fn drivers_report_the_same_updates() {
        use std::os::unix::fs::{symlink, PermissionsExt};
        use crate::config::{Conflict, Reflink};

        let dir = tempfile::TempDir::new().unwrap();
        let src = dir.path().join("src");
        std::fs::create_dir_all(src.join("sub")).unwrap();
        for (name, n) in [("empty", 0usize), ("one", 1), ("block", 4096), ("blocks", 3 * 4096 + 7), ("sub/inner", 10)] {
            std::fs::write(src.join(name), vec![0x5a; n]).unwrap();
        }
        std::fs::write(src.join("kept"), b"new").unwrap();
        symlink("one", src.join("link")).unwrap();
        let fifo = std::process::Command::new("mkfifo").arg(src.join("fifo")).status();
        assert!(fifo.is_ok_and(|s| s.success()), "mkfifo failed");
        let locked = src.join("locked");
        std::fs::write(&locked, b"secret").unwrap();
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
        let unreadable = std::fs::File::open(&locked).is_err();

        let run = |driver: Drivers| {
            let dest = dir.path().join(format!("{driver:?}"));
            std::fs::create_dir_all(&dest).unwrap();
            std::fs::write(dest.join("kept"), b"old").unwrap();
            let config = Arc::new(Config {
                workers: 2,
                block_size: 4096,
                keep_going: true,
                reflink: Reflink::Never,
                conflict: Conflict::Skip,
                no_target_directory: true,
                ..Config::default()
            });
            let kinds = Arc::new(Kinds::default());
            let r = load_driver(driver, &config).unwrap().copy(vec![src.clone()], &dest, kinds.clone());
            let mut k = std::mem::take(&mut *kinds.kinds.lock().unwrap());
            // ScanDone comes after the walk, which runs alongside the copy.
            k.sort();
            (r.map_err(|e| e.to_string()), k, kinds.copied.load(Ordering::Relaxed), dest)
        };
        let (pf_r, pf, pf_copied, pf_dest) = run(Drivers::ParFile);
        let (pb_r, pb, pb_copied, pb_dest) = run(Drivers::ParBlock);
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o644)).unwrap();

        assert_eq!(pf, pb);
        assert_eq!(pf_r, pb_r);
        assert_eq!(pf_copied, pb_copied);
        assert!(pf.iter().any(|k| k == "Skipped kept Exists"), "{pf:?}");
        assert_eq!(pf.iter().filter(|k| k.starts_with("FileEnd")).count(), if unreadable { 5 } else { 6 }, "{pf:?}");
        assert_eq!(pf.iter().any(|k| k == "Error Some(\"locked\")"), unreadable, "{pf:?}");
        assert_eq!(pf_r.is_err(), unreadable);
        for dest in [pf_dest, pb_dest] {
            assert_eq!(std::fs::read(dest.join("blocks")).unwrap().len(), 3 * 4096 + 7);
            assert_eq!(std::fs::read_link(dest.join("link")).unwrap(), Path::new("one"));
            assert!(std::fs::symlink_metadata(dest.join("fifo")).is_ok());
            assert_eq!(std::fs::read(dest.join("kept")).unwrap(), b"old");
        }
    }

    #[test]
    fn error_without_cancel_returns_at_once() {
        let control = JobControl::new();
        let mut cancelled = false;
        assert!(collect_join(other_error(), "msg", &control, &mut cancelled).is_err());
        assert!(!cancelled);
        assert!(collect_join(Err(Box::new("panic")), "msg", &control, &mut cancelled).is_err());
        assert!(!cancelled);
    }

    #[test]
    fn error_during_cancel_takes_cancel_path() {
        // Worker 1 fails with a real error while the job is being
        // cancelled, worker 2 returns Cancelled: both must be joined.
        let control = JobControl::new();
        control.cancel();
        let mut cancelled = false;
        assert!(collect_join(other_error(), "msg", &control, &mut cancelled).is_ok());
        assert!(cancelled);
        let worker2: thread::Result<Result<()>> = Ok(Err(XcpError::Cancelled.into()));
        assert!(collect_join(worker2, "msg", &control, &mut cancelled).is_ok());
        assert!(collect_join(Err(Box::new("panic")), "msg", &control, &mut cancelled).is_ok());
        assert!(cancelled);
    }
}

/// An enum specifing the driver to use. This is just a helper for
/// applications to use with [load_driver()]. [FromStr] is implemented
/// to help with this.
#[derive(Debug, Clone, Copy)]
pub enum Drivers {
    ParFile,
    #[cfg(feature = "parblock")]
    ParBlock,
}

// String conversion helper as a convenience for command-line parsing.
impl FromStr for Drivers {
    type Err = XcpError;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "parfile" => Ok(Drivers::ParFile),
            #[cfg(feature = "parblock")]
            "parblock" => Ok(Drivers::ParBlock),
            _ => Err(XcpError::UnknownDriver(s.to_owned())),
        }
    }
}

/// Load and configure the given driver.
pub fn load_driver(driver: Drivers, config: &Arc<Config>) -> Result<Box<dyn CopyDriver + Send>> {
    let driver_impl: Box<dyn CopyDriver + Send> = match driver {
        Drivers::ParFile => Box::new(parfile::Driver::new(config.clone())?),
        #[cfg(feature = "parblock")]
        Drivers::ParBlock => Box::new(parblock::Driver::new(config.clone())?),
    };

    Ok(driver_impl)
}
