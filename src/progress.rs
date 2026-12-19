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

//! Progress displays (the graph and the classic bar) and what feeds them.
//!
//! A display is a [`View`]: it is driven only by a stream of [`Event`]s, each timed by the
//! milliseconds since the job started, the same stream `cpvd` writes as a job's history
//! (`design/daemon.md`, "Event format"). Replaying a history therefore draws the graph exactly as
//! it was drawn live. The in-process copy reaches a view through a [`Feed`], which turns libxcp's
//! raw byte counts into that stream the way the daemon does: one cumulative `progress` event at
//! most every [`PROGRESS_INTERVAL`].

use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::graph::GraphBar;
use crate::options::Opts;

use libxcp::errors::Result;
use terminal_size::Width;

/// How often a [`Feed`] sends a `progress` event while bytes move: the daemon's interval and the
/// graph's sample interval, so a live view samples what a replay samples.
pub const PROGRESS_INTERVAL: Duration = Duration::from_millis(50);

/// One event of a job, as the displays consume it. The display-relevant kinds of `cpv-proto`'s
/// `EventKind`; a client maps those onto these and skips the rest.
#[derive(Clone, Debug, PartialEq)]
pub enum Event {
    /// Cumulative bytes copied, bytes known so far and files finished. Cumulative, so a view
    /// that joins mid-stream needs no earlier `Progress`.
    Progress { bytes: u64, total: u64, files_done: u64 },
    /// The tree scan has finished; totals are now final.
    ScanDone { files: u64, bytes: u64 },
    /// A file copy is about to begin.
    FileStart { path: PathBuf, size: u64 },
    /// A file copy has finished, with the time it took.
    FileEnd { path: PathBuf, size: u64, elapsed: Duration },
    /// The view's job is over (or no longer followed); the view shows its final frame.
    End(Ending),
}

/// Why a view's [`Event::End`] came. Only a completed job is drawn as fully copied; the
/// others freeze the last frame where the job stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    Completed,
    /// The user stopped watching; the job goes on.
    Detached,
    Failed,
    Cancelled,
    Interrupted,
    /// The job ended but its final state is not known (the daemon no longer lists it).
    Ended,
}

impl Ending {
    /// How a summary of a job that stopped short starts: "Detached at", "Cancelled after", ...
    pub fn stopped_at(self) -> &'static str {
        match self {
            Ending::Completed => "Copied",
            Ending::Detached => "Detached at",
            Ending::Failed => "Failed after",
            Ending::Cancelled => "Cancelled after",
            Ending::Interrupted => "Interrupted after",
            Ending::Ended => "Ended after",
        }
    }
}

/// A progress display fed from an event stream.
pub trait View {
    /// Applies one event at `t`, the time since the job started.
    fn apply(&self, t: Duration, ev: &Event);

    /// Applies a run of events, such as a job's history before following it live.
    #[allow(dead_code)] // The entry point for `cpv attach` (#10).
    fn replay(&self, events: &mut dyn Iterator<Item = (Duration, Event)>) {
        for (t, ev) in events {
            self.apply(t, &ev);
        }
    }
}

/// What the in-process copy calls as libxcp reports progress.
pub trait ProgressBar {
    /// The tree-scan has finished; totals are now final.
    fn scan_done(&self, _files: u64, _bytes: u64) {}
    /// A file copy is about to begin.
    fn file_start(&self, _path: &Path, _size: u64) {}
    /// A file copy has finished, with the time it took.
    fn file_end(&self, _path: &Path, _size: u64, _elapsed: Duration) {}
    #[allow(unused)]
    fn set_size(&self, size: u64);
    fn inc_size(&self, size: u64);
    fn inc(&self, size: u64);
    fn end(&self);
}

struct FeedState {
    bytes: u64,
    total: u64,
    files_done: u64,
    last_tick: Duration,
    /// Values of the last `Progress` sent.
    written: (u64, u64, u64),
    ended: bool,
}

/// Turns the in-process copy's raw updates into the event stream and passes it to a [`View`].
pub struct Feed {
    view: Box<dyn View>,
    started: Instant,
    state: Mutex<FeedState>,
}

impl Feed {
    pub fn new(view: Box<dyn View>) -> Self {
        Feed {
            view,
            started: Instant::now(),
            state: Mutex::new(FeedState {
                bytes: 0,
                total: 0,
                files_done: 0,
                last_tick: Duration::ZERO,
                written: (0, 0, 0),
                ended: false,
            }),
        }
    }

    fn now(&self) -> Duration {
        self.started.elapsed()
    }

    /// Applies `f` to the counters, then sends `Progress` if the interval has passed (or
    /// `force`) and something changed.
    fn update(&self, t: Duration, force: bool, f: impl FnOnce(&mut FeedState)) {
        let Ok(mut st) = self.state.lock() else {
            return;
        };
        f(&mut st);
        if st.ended || (!force && t.saturating_sub(st.last_tick) < PROGRESS_INTERVAL) {
            return;
        }
        st.last_tick = t;
        let now = (st.bytes, st.total, st.files_done);
        if now == st.written {
            return;
        }
        st.written = now;
        drop(st);
        self.view.apply(t, &Event::Progress { bytes: now.0, total: now.1, files_done: now.2 });
    }

    fn send(&self, t: Duration, ev: Event) {
        self.view.apply(t, &ev);
    }

    fn inc_at(&self, t: Duration, n: u64) {
        self.update(t, false, |st| st.bytes += n);
    }

    fn inc_size_at(&self, t: Duration, n: u64) {
        self.update(t, false, |st| st.total += n);
    }

    fn file_end_at(&self, t: Duration, path: &Path, size: u64, elapsed: Duration) {
        // As the daemon writes them: `file_end` first, then a `progress` counting it.
        self.send(t, Event::FileEnd { path: path.to_path_buf(), size, elapsed });
        self.update(t, false, |st| st.files_done += 1);
    }

    fn end_at(&self, t: Duration) {
        self.update(t, true, |_| {});
        let first = match self.state.lock() {
            Ok(mut st) => !std::mem::replace(&mut st.ended, true),
            Err(_) => false,
        };
        if first {
            // The in-process copy only ends a successful copy; errors exit before this.
            self.send(t, Event::End(Ending::Completed));
        }
    }
}

impl ProgressBar for Feed {
    fn scan_done(&self, files: u64, bytes: u64) {
        self.send(self.now(), Event::ScanDone { files, bytes });
    }

    fn file_start(&self, path: &Path, size: u64) {
        self.send(self.now(), Event::FileStart { path: path.to_path_buf(), size });
    }

    fn file_end(&self, path: &Path, size: u64, elapsed: Duration) {
        self.file_end_at(self.now(), path, size, elapsed);
    }

    fn set_size(&self, size: u64) {
        self.update(self.now(), false, |st| st.total = size);
    }

    fn inc_size(&self, size: u64) {
        self.inc_size_at(self.now(), size);
    }

    fn inc(&self, size: u64) {
        self.inc_at(self.now(), size);
    }

    fn end(&self) {
        self.end_at(self.now());
    }
}

struct NoopBar;

impl ProgressBar for NoopBar {
    fn set_size(&self, _size: u64) {}
    fn inc_size(&self, _size: u64) {}
    fn inc(&self, _size: u64) {}
    fn end(&self) {}
}

impl View for NoopBar {
    fn apply(&self, _t: Duration, _ev: &Event) {}
}

/// The classic single-line bar (`--classic`).
struct VisualBar {
    bar: indicatif::ProgressBar,
}

impl View for VisualBar {
    fn apply(&self, _t: Duration, ev: &Event) {
        match ev {
            Event::Progress { bytes, total, .. } => {
                self.bar.set_length(*total);
                self.bar.set_position(*bytes);
            }
            Event::ScanDone { bytes, .. } => self.bar.set_length(*bytes),
            Event::End(Ending::Completed) => self.bar.finish(),
            Event::End(_) => self.bar.abandon(),
            Event::FileStart { .. } | Event::FileEnd { .. } => {}
        }
    }
}

impl VisualBar {
    fn new(size: u64) -> Result<Self> {
        let bar = indicatif::ProgressBar::new(size).with_style(
            indicatif::ProgressStyle::default_bar()
                .template(
		    match terminal_size::terminal_size() {
			Some((Width(width), _)) if width < 160 => "[{wide_bar:.cyan/blue}]\n{bytes:>11} / {total_bytes:<11} | {percent:>3}% | {bytes_per_sec:^13} | {eta_precise} remaining",
			_ => "[{wide_bar:.cyan/blue}] {bytes:>11} / {total_bytes:<11} | {percent:>3}% | {bytes_per_sec:^13} | {eta_precise} remaining",
		    }
		)?
                .progress_chars("#>-"),
        );
        Ok(Self { bar })
    }
}

/// The view the options ask for: none without a terminal or with `--no-progress`, the classic
/// bar with `--classic`, otherwise the graph.
pub fn create_view(opts: &Opts, size: u64) -> Result<Box<dyn View>> {
    // The graph needs a real terminal; it queries the cursor position
    // to anchor its viewport, which never answers on a pipe.
    if opts.no_progress || !std::io::stdout().is_terminal() {
        Ok(Box::new(NoopBar {}))
    } else if opts.classic {
        Ok(Box::new(VisualBar::new(size)?))
    } else {
        Ok(Box::new(GraphBar::new(opts.style)?))
    }
}

/// The in-process copy's progress display: the chosen view behind a [`Feed`].
pub fn create_bar(opts: &Opts, size: u64) -> Result<Box<dyn ProgressBar>> {
    if opts.no_progress || !std::io::stdout().is_terminal() {
        return Ok(Box::new(NoopBar {}));
    }
    Ok(Box::new(Feed::new(create_view(opts, size)?)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[derive(Clone, Default)]
    struct Recording(Arc<Mutex<Vec<(Duration, Event)>>>);

    impl View for Recording {
        fn apply(&self, t: Duration, ev: &Event) {
            self.0.lock().unwrap().push((t, ev.clone()));
        }
    }

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    fn progress(bytes: u64, total: u64, files_done: u64) -> Event {
        Event::Progress { bytes, total, files_done }
    }

    #[test]
    fn feed_sends_cumulative_progress_at_most_every_interval() {
        let rec = Recording::default();
        let feed = Feed::new(Box::new(rec.clone()));
        feed.inc_size_at(ms(10), 1000);
        feed.inc_at(ms(20), 100);
        feed.inc_at(ms(50), 100);
        feed.inc_at(ms(70), 100);
        feed.inc_at(ms(100), 100);
        feed.inc_at(ms(120), 100);
        let got = rec.0.lock().unwrap().clone();
        assert_eq!(got, vec![(ms(50), progress(200, 1000, 0)), (ms(100), progress(400, 1000, 0))]);
    }

    #[test]
    fn feed_skips_unchanged_progress() {
        let rec = Recording::default();
        let feed = Feed::new(Box::new(rec.clone()));
        feed.inc_at(ms(60), 5);
        feed.inc_at(ms(120), 0);
        let got = rec.0.lock().unwrap().clone();
        assert_eq!(got, vec![(ms(60), progress(5, 0, 0))]);
    }

    #[test]
    fn feed_end_flushes_progress_then_ends_once() {
        let rec = Recording::default();
        let feed = Feed::new(Box::new(rec.clone()));
        feed.inc_size_at(ms(1), 10);
        feed.inc_at(ms(2), 10);
        feed.file_end_at(ms(3), Path::new("/a"), 10, ms(2));
        feed.end_at(ms(4));
        feed.end_at(ms(5));
        feed.inc_at(ms(200), 1);
        let got = rec.0.lock().unwrap().clone();
        assert_eq!(got, vec![
            (ms(3), Event::FileEnd { path: "/a".into(), size: 10, elapsed: ms(2) }),
            (ms(4), progress(10, 10, 1)),
            (ms(4), Event::End(Ending::Completed)),
        ]);
    }

    #[test]
    fn replay_applies_every_event_in_order() {
        let rec = Recording::default();
        let events = vec![(ms(0), progress(1, 2, 0)), (ms(50), progress(2, 2, 1)), (ms(60), Event::End(Ending::Completed))];
        rec.replay(&mut events.clone().into_iter());
        assert_eq!(*rec.0.lock().unwrap(), events);
    }
}
