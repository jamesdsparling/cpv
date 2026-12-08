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

use std::path::{Path, PathBuf};
use std::result;
use std::str::FromStr;
use std::sync::Arc;
use std::thread;

use crate::config::Config;
use crate::control::{is_cancelled_error, JobControl};
use crate::errors::{Result, XcpError};
use crate::feedback::StatusUpdater;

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

#[cfg(test)]
mod tests {
    use super::*;

    fn other_error() -> thread::Result<Result<()>> {
        Ok(Err(XcpError::CopyError("No space left on device".to_string()).into()))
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
