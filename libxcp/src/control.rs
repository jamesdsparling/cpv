/*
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

//! Job control: cancel and pause a running copy.
//!
//! A [JobControl] is passed to
//! [CopyDriver::copy_with_control()](crate::drivers::CopyDriver::copy_with_control).
//! The drivers check it once per block, once per tree entry while
//! scanning, and before each file operation. A cancel makes the copy
//! return [XcpError::Cancelled] and removes the partially written
//! current file(s); files already finished stay. A pause blocks the
//! copy at the same points until [JobControl::resume()] or
//! [JobControl::cancel()] is called.
//!
//! A cancel that arrives after the last block was written but before
//! the copy returned may still report [XcpError::Cancelled] with
//! nothing removed (all files complete).
//!
//! A `JobControl` is cheap to clone; all clones control the same job.

use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use crate::errors::{Result, XcpError};

#[derive(Debug, Default)]
struct State {
    cancelled: bool,
    paused: bool,
}

#[derive(Debug, Default)]
struct Inner {
    state: Mutex<State>,
    gate: Condvar,
}

/// Cancel and pause control for one copy job. See the module
/// documentation.
#[derive(Debug, Clone, Default)]
pub struct JobControl {
    inner: Arc<Inner>,
}

impl JobControl {
    /// A new control, neither cancelled nor paused.
    pub fn new() -> JobControl {
        JobControl::default()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // The state is two booleans, so a poisoned lock holds nothing
        // inconsistent.
        self.inner.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Cancel the job. This also releases a pause. Cancelling is final.
    pub fn cancel(&self) {
        self.state().cancelled = true;
        self.inner.gate.notify_all();
    }

    /// Pause the job at its next check.
    pub fn pause(&self) {
        self.state().paused = true;
    }

    /// Let a paused job go on.
    pub fn resume(&self) {
        self.state().paused = false;
        self.inner.gate.notify_all();
    }

    pub fn is_cancelled(&self) -> bool {
        self.state().cancelled
    }

    pub fn is_paused(&self) -> bool {
        self.state().paused
    }

    /// The check the drivers make: blocks while the job is paused and
    /// returns [XcpError::Cancelled] once it is cancelled.
    pub fn check(&self) -> Result<()> {
        let mut state = self.state();
        while state.paused && !state.cancelled {
            state = self.inner.gate.wait(state).unwrap_or_else(|e| e.into_inner());
        }
        if state.cancelled {
            Err(XcpError::Cancelled.into())
        } else {
            Ok(())
        }
    }
}

/// True if `err` is [XcpError::Cancelled].
pub fn is_cancelled_error(err: &anyhow::Error) -> bool {
    matches!(err.downcast_ref::<XcpError>(), Some(XcpError::Cancelled))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn fresh_control_passes() {
        let c = JobControl::new();
        assert!(c.check().is_ok());
        assert!(!c.is_cancelled());
        assert!(!c.is_paused());
    }

    #[test]
    fn cancel_fails_check() {
        let c = JobControl::new();
        c.clone().cancel();
        let err = c.check().unwrap_err();
        assert!(is_cancelled_error(&err));
    }

    #[test]
    fn pause_blocks_until_resume() {
        let c = JobControl::new();
        c.pause();
        let (tx, rx) = mpsc::channel();
        let c2 = c.clone();
        let t = thread::spawn(move || tx.send(c2.check().is_ok()).unwrap());
        assert!(rx.recv_timeout(Duration::from_millis(100)).is_err(), "check returned while paused");
        c.resume();
        assert!(rx.recv_timeout(Duration::from_secs(5)).unwrap());
        t.join().unwrap();
    }

    #[test]
    fn cancel_releases_pause() {
        let c = JobControl::new();
        c.pause();
        let (tx, rx) = mpsc::channel();
        let c2 = c.clone();
        let t = thread::spawn(move || tx.send(c2.check().is_err()).unwrap());
        assert!(rx.recv_timeout(Duration::from_millis(100)).is_err(), "check returned while paused");
        c.cancel();
        assert!(rx.recv_timeout(Duration::from_secs(5)).unwrap());
        t.join().unwrap();
    }
}
