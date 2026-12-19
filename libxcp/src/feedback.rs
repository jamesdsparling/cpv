/*
 * Copyright © 2024, Steve Smith <tarkasteve@gmail.com>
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

//! Support for runtime feedback of copy progress.
//!

//! Users of `libxcp` can implement the [StatusUpdater] trait and pass
//! an instance to the driver, usually using `load_driver()`. Two
//! implementations are provided:
//!
//! * [NoopUpdater]
//! * [ChannelUpdater]

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use crossbeam_channel as cbc;

use crate::config::Config;
use crate::errors::{Result, XcpError};

/// A struct representing an updated status.
#[derive(Debug)]
pub enum StatusUpdate {
    /// An update representing a successful copy of bytes between
    /// files.
    Copied(u64),
    /// An update representing that this number of bytes will need to be copied.
    Size(u64),
    /// The tree-scan has finished; totals are now final.
    ScanDone { files: u64, bytes: u64 },
    /// A file copy is about to begin.
    FileStart { path: PathBuf, size: u64 },
    /// A file copy has finished, with the wall-clock time it took.
    FileEnd { path: PathBuf, size: u64, elapsed: Duration },
    /// A source was not copied because its destination exists and the
    /// [Conflict](crate::config::Conflict) policy keeps it. `path` is the
    /// source path, as in `FileStart`; its bytes are not counted in
    /// `Size` or `ScanDone`.
    Skipped { path: PathBuf, reason: SkipReason },
    /// An error during a copy operation. `path` is the source path the
    /// error concerns, as in `FileStart`, or `None` for an error not
    /// tied to one file (the tree walk, a worker that died).
    Error { path: Option<PathBuf>, err: XcpError },
}

/// Why a source was skipped; see [StatusUpdate::Skipped].
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum SkipReason {
    /// The destination exists ([Conflict::Skip](crate::config::Conflict::Skip)).
    Exists,
    /// The destination exists and looks identical to the source
    /// ([Conflict::SkipIdentical](crate::config::Conflict::SkipIdentical)).
    Identical,
}

pub trait StatusUpdater: Sync + Send {
    fn send(&self, update: StatusUpdate) -> Result<()>;
}

/// An implementation of [StatusUpdater] which will return
/// [StatusUpdate] objects via a channel. On copy completion the
/// channel will be closed, allowing the caller to iterator over
/// returned updates. See the top-level module for an example of
/// usage.
pub struct ChannelUpdater {
    chan_tx: cbc::Sender<StatusUpdate>,
    chan_rx: cbc::Receiver<StatusUpdate>,
    config: Arc<Config>,
    sent: AtomicU64,
    reported: AtomicU64,
}

impl ChannelUpdater {
    /// Create a new ChannelUpdater, including the channels.
    pub fn new(config: &Arc<Config>) -> ChannelUpdater {
        let (chan_tx, chan_rx) = cbc::unbounded();
        ChannelUpdater {
            chan_tx,
            chan_rx,
            config: config.clone(),
            sent: AtomicU64::new(0),
            reported: AtomicU64::new(0),
        }
    }

    /// Retrieve a clone of the receive end of the update
    /// channel. Note: As ChannelUpdater is consumed by the driver
    /// call you should call this before then; e.g:
    ///
    ///     # use std::sync::Arc;
    ///     use libxcp::config::Config;
    ///     use libxcp::feedback::{ChannelUpdater, StatusUpdater};
    ///
    ///     let config = Arc::new(Config::default());
    ///     let updater = ChannelUpdater::new(&config);
    ///     let stat_rx = updater.rx_channel();
    ///     let stats: Arc<dyn StatusUpdater> = Arc::new(updater);
    pub fn rx_channel(&self) -> cbc::Receiver<StatusUpdate> {
        self.chan_rx.clone()
    }
}

impl StatusUpdater for ChannelUpdater {
    // Wrapper around channel-send that groups updates together
    fn send(&self, update: StatusUpdate) -> Result<()> {
        if let StatusUpdate::Copied(bytes) = update {
            // Avoid saturating the queue with small writes. Forward the
            // whole delta accumulated since the last send, otherwise
            // everything below block_size is dropped from the count.
            let bsize = self.config.block_size;
            let prev_written = self.sent.fetch_add(bytes, Ordering::Relaxed);
            let written = prev_written + bytes;
            if (written / bsize) > (prev_written / bsize) {
                let last = self.reported.fetch_max(written, Ordering::Relaxed);
                if written > last {
                    self.chan_tx.send(StatusUpdate::Copied(written - last))?;
                }
            }
        } else {
            self.chan_tx.send(update)?;
        }
        Ok(())
    }
}

impl Drop for ChannelUpdater {
    // Flush any sub-block remainder that the batching above held back.
    fn drop(&mut self) {
        let written = self.sent.load(Ordering::Relaxed);
        let last = self.reported.fetch_max(written, Ordering::Relaxed);
        if written > last {
            let _ = self.chan_tx.send(StatusUpdate::Copied(written - last));
        }
    }
}

/// A null updater for when no feedback is required.
pub struct NoopUpdater;

impl StatusUpdater for NoopUpdater {
    fn send(&self, _update: StatusUpdate) -> Result<()> {
        Ok(())
    }
}

/// How often a progress stream carries a `progress` event while bytes move. cpvd writes job
/// histories at this cadence and the CLI's in-process copy feeds its views at it, so a graph
/// drawn live samples what a replayed one does.
pub const PROGRESS_INTERVAL: Duration = Duration::from_millis(50);

/// Cumulative counts carried by a `progress` event.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProgressCounts {
    /// Bytes copied so far.
    pub bytes: u64,
    /// Bytes known to need copying so far.
    pub total: u64,
    /// Files finished so far.
    pub files_done: u64,
}

/// Turns raw [StatusUpdate]s into a stream of cumulative [ProgressCounts], at most one every
/// [PROGRESS_INTERVAL] and only when something changed.
///
/// Times are durations since the stream started. The caller sends the other events
/// (`file_end`, ...) as they come and asks [tick](Self::tick) after each one, so a `file_end`
/// always comes before the first `progress` that counts it.
#[derive(Debug, Default)]
pub struct ProgressTicker {
    counts: ProgressCounts,
    last_tick: Duration,
    /// The counts of the last tick that returned some.
    written: ProgressCounts,
}

impl ProgressTicker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Counts a `Copied`, `Size` or `FileEnd` update; ignores the others.
    pub fn apply(&mut self, update: &StatusUpdate) {
        match update {
            StatusUpdate::Copied(n) => self.copied(*n),
            StatusUpdate::Size(n) => self.size(*n),
            StatusUpdate::FileEnd { .. } => self.file_done(),
            _ => {}
        }
    }

    /// Counts `n` more bytes copied.
    pub fn copied(&mut self, n: u64) {
        self.counts.bytes += n;
    }

    /// Counts `n` more bytes to copy.
    pub fn size(&mut self, n: u64) {
        self.counts.total += n;
    }

    /// Replaces the total, for a caller that knows it outright.
    pub fn set_total(&mut self, total: u64) {
        self.counts.total = total;
    }

    /// Counts one more file finished.
    pub fn file_done(&mut self) {
        self.counts.files_done += 1;
    }

    /// The counts so far, sent or not.
    pub fn counts(&self) -> ProgressCounts {
        self.counts
    }

    /// How long after `now` the next tick is due.
    pub fn until_tick(&self, now: Duration) -> Duration {
        PROGRESS_INTERVAL.saturating_sub(now.saturating_sub(self.last_tick))
    }

    /// The counts to send at `now`: `None` when the interval since the last tick hasn't passed
    /// (unless `force`) or nothing changed since the last counts returned.
    pub fn tick(&mut self, now: Duration, force: bool) -> Option<ProgressCounts> {
        if !force && now.saturating_sub(self.last_tick) < PROGRESS_INTERVAL {
            return None;
        }
        self.last_tick = now;
        if self.counts == self.written {
            return None;
        }
        self.written = self.counts;
        Some(self.counts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn counts(bytes: u64, total: u64, files_done: u64) -> Option<ProgressCounts> {
        Some(ProgressCounts { bytes, total, files_done })
    }

    #[test]
    fn ticker_sends_cumulative_progress_at_most_every_interval() {
        let mut t = ProgressTicker::new();
        let mut got = Vec::new();
        let mut step = |at: u64, u: StatusUpdate| {
            t.apply(&u);
            if let Some(c) = t.tick(ms(at), false) {
                got.push((ms(at), c));
            }
        };
        step(10, StatusUpdate::Size(1000));
        step(20, StatusUpdate::Copied(100));
        step(50, StatusUpdate::Copied(100));
        step(70, StatusUpdate::Copied(100));
        step(100, StatusUpdate::Copied(100));
        step(120, StatusUpdate::Copied(100));
        let got: Vec<_> = got.into_iter().map(|(at, c)| (at, Some(c))).collect();
        assert_eq!(got, [(ms(50), counts(200, 1000, 0)), (ms(100), counts(400, 1000, 0))]);
    }

    #[test]
    fn ticker_skips_unchanged_progress() {
        let mut t = ProgressTicker::new();
        t.copied(5);
        assert_eq!(t.tick(ms(60), false), counts(5, 0, 0));
        t.copied(0);
        assert_eq!(t.tick(ms(120), false), None);
        assert_eq!(t.tick(ms(130), true), None, "forced, but nothing changed");
    }

    #[test]
    fn ticker_counts_file_ends_and_forces() {
        let mut t = ProgressTicker::new();
        t.apply(&StatusUpdate::FileEnd { path: "/a".into(), size: 1, elapsed: ms(1) });
        t.apply(&StatusUpdate::ScanDone { files: 9, bytes: 9 });
        assert_eq!(t.until_tick(ms(10)), ms(40));
        assert_eq!(t.tick(ms(10), false), None);
        assert_eq!(t.tick(ms(10), true), counts(0, 0, 1));
        assert_eq!(t.until_tick(ms(70)), Duration::ZERO);
    }
}
