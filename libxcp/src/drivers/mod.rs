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
use std::fs::remove_file;
use std::io;
use std::path::{Path, PathBuf};
use std::result;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;

use libfs::copy_node;
use log::error;

use crate::config::{Config, Conflict};
use crate::control::{is_cancelled_error, JobControl};
use crate::errors::{Result, XcpError};
use crate::feedback::{StatusUpdate, StatusUpdater};
use crate::operations::backup_existing;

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
    /// ([Conflict::Abort], a full disk), report it and return it; a full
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

    /// The copy's result once all files are done: [XcpError::FilesFailed]
    /// if any file failed.
    pub(crate) fn result(&self) -> Result<()> {
        match self.count.load(Ordering::Relaxed) {
            0 => Ok(()),
            n => Err(XcpError::FilesFailed(n).into()),
        }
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
fn stops_copy(err: &anyhow::Error) -> bool {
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

/// Create the special file (fifo, device) `to` like `from`, handling an
/// existing destination by the conflict policy.
pub(crate) fn copy_special(from: &Path, to: &Path, config: &Config) -> Result<()> {
    let conflict = config.conflict_for(from);
    if to.exists() {
        if conflict == Conflict::Abort {
            return Err(XcpError::DestinationExists("Destination file exists and --no-clobber is set.", to.to_path_buf()).into());
        }
        if conflict == Conflict::Backup {
            backup_existing(to, conflict, config)?;
        } else {
            remove_file(to)?;
        }
    }
    copy_node(from, to)?;
    Ok(())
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
