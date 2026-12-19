/*
 * Copyright © 2026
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

//! A file-copy progress display plotting speed against progress, in
//! the manner of the Windows file-copy dialog.
//!
//! The graph is a [`View`]: its state changes only through the event stream, and every sample
//! is taken at an event's own time, so a replayed history draws the same graph as the live run.

use std::io::{Stdout, stdout};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use clap::ValueEnum;
use ratatui::backend::CrosstermBackend;
use ratatui::buffer::Buffer;
use ratatui::crossterm::execute;
use ratatui::crossterm::terminal::{EnterAlternateScreen, LeaveAlternateScreen};
use ratatui::layout::{Position, Rect};
use ratatui::style::Color;
use ratatui::{Terminal, TerminalOptions, Viewport};

use libxcp::errors::Result;

use crate::progress::{Ending, Event, PROGRESS_INTERVAL, View};

const FILL: Color = Color::Rgb(60, 190, 90);
const ABOVE: Color = Color::Rgb(26, 54, 34);
const REMBG: Color = Color::Rgb(22, 24, 26);
const GRID: Color = Color::Rgb(52, 60, 54);
const TXT: Color = Color::Rgb(200, 205, 200);
const DIM: Color = Color::Rgb(120, 128, 122);
const ACC: Color = Color::Rgb(110, 220, 130);

/// Number of progress buckets kept for the speed history. Downsampled
/// to the graph width at draw time, so it is independent of the
/// terminal size.
const BUCKETS: usize = 512;

const DRAW_INTERVAL: Duration = Duration::from_millis(60);
/// The daemon writes `progress` at this interval, so each one is sampled.
const SAMPLE_INTERVAL: Duration = PROGRESS_INTERVAL;

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum)]
pub enum GraphStyle {
    /// Compact; graph, current file and time remaining.
    A,
    /// Minimal; two lines.
    B,
    /// Detailed; adds a speed axis and a progress axis.
    C,
    /// Graph plus a separate progress bar.
    D,
    /// Fill the terminal.
    Full,
}

impl GraphStyle {
    fn height(&self) -> u16 {
        match self {
            GraphStyle::A => 9,
            GraphStyle::B => 2,
            GraphStyle::C => 14,
            GraphStyle::D => 6,
            GraphStyle::Full => 0,
        }
    }

    fn fullscreen(&self) -> bool {
        *self == GraphStyle::Full
    }
}

struct State {
    /// Time since the job started, of the latest event.
    now: Duration,
    total_bytes: u64,
    total_files: u64,
    scan_done: bool,
    copied: u64,
    files_done: u64,
    current: Option<String>,
    recent: Vec<String>,

    last_sample: Duration,
    last_copied: u64,
    last_bucket: usize,
    speed: f64,
    peak: f64,
    hist: Vec<f32>,

    shown_eta: Option<f64>,
    last_draw: Option<Instant>,
    finished: bool,
    /// Why the job ended, once `finished`.
    ending: Ending,
}

impl State {
    fn new() -> Self {
        State {
            now: Duration::ZERO,
            total_bytes: 0,
            total_files: 0,
            scan_done: false,
            copied: 0,
            files_done: 0,
            current: None,
            recent: Vec::new(),
            last_sample: Duration::ZERO,
            last_copied: 0,
            last_bucket: 0,
            speed: 0.0,
            peak: 0.0,
            hist: vec![0.0; BUCKETS],
            shown_eta: None,
            last_draw: None,
            finished: false,
            ending: Ending::Completed,
        }
    }

    fn progress(&self) -> f64 {
        if self.total_bytes == 0 {
            0.0
        } else {
            (self.copied as f64 / self.total_bytes as f64).clamp(0.0, 1.0)
        }
    }

    /// Applies one event at `t`, the time since the job started.
    fn apply(&mut self, t: Duration, ev: &Event) {
        self.now = self.now.max(t);
        match ev {
            Event::Progress { bytes, total, files_done } => {
                self.copied = *bytes;
                if !self.scan_done {
                    self.total_bytes = *total;
                }
                self.files_done = *files_done;
                self.sample(self.now);
            }
            Event::ScanDone { files, bytes } => {
                self.scan_done = true;
                self.total_files = *files;
                self.total_bytes = *bytes;
            }
            Event::FileStart { path, .. } => {
                self.current = Some(path.display().to_string());
            }
            Event::FileEnd { path, .. } => {
                self.files_done += 1;
                self.recent.push(path.display().to_string());
                if self.recent.len() > 32 {
                    self.recent.remove(0);
                }
            }
            Event::End(ending) => self.finish(*ending),
        }
    }

    /// Marks the job finished, the speed the average over the whole job. A completed job has
    /// copied every byte; any other ending keeps the bytes copied so far.
    fn finish(&mut self, ending: Ending) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.ending = ending;
        if ending == Ending::Completed {
            self.copied = self.total_bytes;
            self.shown_eta = Some(0.0);
        } else {
            self.shown_eta = None;
        }
        let elapsed = self.now.as_secs_f64();
        if elapsed > 0.0 {
            self.speed = self.copied as f64 / elapsed;
        }
    }

    /// The one-line summary of a finished job, its parts joined by `sep`.
    fn summary(&self, sep: &str) -> String {
        let secs = self.now.as_secs_f64();
        let avg = human_rate(self.speed);
        if self.ending == Ending::Completed {
            format!(
                "Copied {} in {} files{sep}{secs:.1}s{sep}{avg} average",
                human_bytes(self.total_bytes as f64),
                self.total_files,
            )
        } else {
            format!(
                "{} {} of {}{sep}{} of {} files{sep}{secs:.1}s{sep}{avg} average",
                self.ending.stopped_at(),
                human_bytes(self.copied as f64),
                human_bytes(self.total_bytes as f64),
                self.files_done,
                self.total_files,
            )
        }
    }

    /// Fold the byte counter into a smoothed rate, and record it
    /// against the current progress position.
    fn sample(&mut self, now: Duration) {
        let dt = now.saturating_sub(self.last_sample).as_secs_f64();
        if dt < SAMPLE_INTERVAL.as_secs_f64() {
            return;
        }
        let delta = self.copied.saturating_sub(self.last_copied) as f64;
        let inst = delta / dt;
        // Half-life of roughly half a second.
        let alpha = 1.0 - (-dt / 0.5).exp();
        self.speed = if self.speed == 0.0 {
            inst
        } else {
            self.speed + alpha * (inst - self.speed)
        };
        self.last_sample = now;
        self.last_copied = self.copied;
        if self.speed > self.peak {
            self.peak = self.speed;
        }
        let idx = ((self.progress() * (BUCKETS - 1) as f64) as usize).min(BUCKETS - 1);
        // Progress can jump several buckets between samples, so carry
        // the rate across all of them; leaving gaps draws a comb. A
        // stall does the reverse and parks many samples in one bucket,
        // so keep the highest value seen there.
        let from = self.last_bucket.min(idx);
        for b in from..=idx {
            if self.speed as f32 > self.hist[b] {
                self.hist[b] = self.speed as f32;
            }
        }
        self.last_bucket = idx;
    }

    /// Seconds remaining, or None while there is nothing to go on.
    fn eta(&mut self) -> Option<f64> {
        if self.total_bytes == 0 || self.speed <= 0.0 {
            return None;
        }
        let remaining = self.total_bytes.saturating_sub(self.copied) as f64;
        let raw = remaining / self.speed;
        // Hysteresis; only move the displayed value when it has
        // really changed, otherwise it twitches every frame.
        let shown = match self.shown_eta {
            Some(prev) if (raw - prev).abs() < prev * 0.15 => prev,
            _ => raw,
        };
        self.shown_eta = Some(shown);
        Some(shown)
    }
}

fn human_bytes(b: f64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut v = b;
    let mut u = 0;
    while v >= 1024.0 && u < UNITS.len() - 1 {
        v /= 1024.0;
        u += 1;
    }
    if u == 0 {
        format!("{v:.0} {}", UNITS[u])
    } else {
        format!("{v:.1} {}", UNITS[u])
    }
}

/// Compact form for axis ticks; never wider than four columns.
fn human_axis(b: f64) -> String {
    const UNITS: [&str; 5] = ["", "K", "M", "G", "T"];
    let mut v = b;
    let mut u = 0;
    while v >= 1024.0 && u < UNITS.len() - 1 {
        v /= 1024.0;
        u += 1;
    }
    if u == 0 {
        format!("{v:.0}")
    } else if v >= 10.0 {
        format!("{v:.0}{}", UNITS[u])
    } else {
        format!("{v:.1}{}", UNITS[u])
    }
}

fn human_rate(b: f64) -> String {
    format!("{}/s", human_bytes(b))
}

/// Quantised like the Windows dialog; false precision here reads as
/// noise rather than information.
fn human_eta(secs: f64) -> String {
    let s = secs.round() as u64;
    match s {
        0..=1 => "less than a second".to_string(),
        2..=9 => format!("about {s} seconds"),
        10..=59 => format!("about {} seconds", s.div_ceil(5) * 5),
        60..=119 => "about a minute".to_string(),
        120..=3599 => format!("about {} minutes", (secs / 60.0).round() as u64),
        _ => format!("about {} hours", (secs / 3600.0).round().max(1.0) as u64),
    }
}

fn short_eta(secs: f64) -> String {
    let s = secs.round() as u64;
    if s < 60 {
        format!("{s}s")
    } else if s < 3600 {
        format!("{}m{:02}s", s / 60, s % 60)
    } else {
        format!("{}h{:02}m", s / 3600, (s % 3600) / 60)
    }
}

fn set_str(buf: &mut Buffer, x: u16, y: u16, s: &str, fg: Color, area: Rect) {
    for (i, ch) in s.chars().enumerate() {
        let cx = x.saturating_add(i as u16);
        if cx >= area.right() || y >= area.bottom() {
            return;
        }
        if let Some(cell) = buf.cell_mut((cx, y)) {
            cell.set_char(ch).set_fg(fg);
        }
    }
}

/// Truncate to fit, keeping the tail of a path rather than the head.
fn fit(s: &str, width: usize) -> String {
    let n = s.chars().count();
    if n <= width {
        s.to_string()
    } else if width <= 1 {
        String::new()
    } else {
        let skip = n - (width - 1);
        format!("…{}", s.chars().skip(skip).collect::<String>())
    }
}

/// The graph itself. Progress runs along x, speed up y; the region to
/// the right of the current position is the work still to do.
fn draw_graph(buf: &mut Buffer, area: Rect, st: &State, gridstep: u16) {
    if area.width == 0 || area.height == 0 {
        return;
    }
    let w = area.width;
    let h = area.height;
    let sub = (h * 2) as f64;
    let progress = st.progress();
    let filled = ((progress * w as f64).round() as u16).min(w);
    let peak = if st.peak > 0.0 { st.peak } else { 1.0 };

    for x in 0..w {
        let inside = x < filled;
        let bar = if inside {
            let frac = if filled <= 1 {
                0.0
            } else {
                x as f64 / (filled - 1).max(1) as f64 * progress
            };
            let idx = ((frac * (BUCKETS - 1) as f64) as usize).min(BUCKETS - 1);
            let v = st.hist[idx] as f64;
            if v <= 0.0 {
                0
            } else {
                ((v / peak) * sub).round().max(1.0) as u16
            }
        } else {
            0
        };

        for r in 0..h {
            let up = (h - 1 - r) * 2 + 1;
            let lo = (h - 1 - r) * 2;
            let cx = area.x + x;
            let cy = area.y + r;
            let Some(cell) = buf.cell_mut((cx, cy)) else {
                continue;
            };
            if inside {
                if bar > up {
                    cell.set_char(' ').set_bg(FILL);
                } else if bar > lo {
                    cell.set_char('▄').set_fg(FILL).set_bg(ABOVE);
                } else {
                    cell.set_char(' ').set_bg(ABOVE);
                }
            } else {
                let vgrid = gridstep > 0 && (x - filled) % gridstep == gridstep - 1;
                let hgrid = r % 2 == 1;
                let ch = match (vgrid, hgrid) {
                    (true, true) => '┼',
                    (true, false) => '│',
                    (false, true) => '─',
                    (false, false) => ' ',
                };
                cell.set_char(ch).set_fg(GRID).set_bg(REMBG);
            }
        }
    }
}

fn draw(buf: &mut Buffer, area: Rect, st: &mut State, style: GraphStyle) {
    let pct = (st.progress() * 100.0).round() as u64;
    let speed = human_rate(st.speed);
    let eta = st.eta();
    let w = area.width;
    let x0 = area.x;

    let done_line = st.finished.then(|| st.summary(" · "));

    let files_line = if st.scan_done {
        format!(
            "{} of {} files",
            st.files_done,
            st.total_files
        )
    } else {
        format!("scanning, {} so far", human_bytes(st.total_bytes as f64))
    };
    let current = st.current.clone().unwrap_or_default();

    match style {
        GraphStyle::B => {
            let gw = w.saturating_sub(26).min(40);
            draw_graph(buf, Rect::new(x0, area.y, gw, 2), st, 9);
            let tx = x0 + gw + 2;
            set_str(buf, tx, area.y, &format!("{pct}%"), TXT, area);
            set_str(buf, tx + 5, area.y, &speed, ACC, area);
            let tail = match (&done_line, eta) {
                (Some(_), _) => "done".to_string(),
                (None, Some(e)) => format!("{} left", short_eta(e)),
                (None, None) => "estimating".to_string(),
            };
            set_str(buf, tx, area.y + 1, &tail, DIM, area);
        }

        GraphStyle::A => {
            set_str(buf, x0, area.y, "▸", ACC, area);
            set_str(buf, x0 + 2, area.y, &files_line, TXT, area);
            set_str(buf, x0, area.y + 1, &format!("{pct}% complete"), TXT, area);
            set_str(buf, x0 + 15, area.y + 1, &speed, ACC, area);
            draw_graph(buf, Rect::new(x0, area.y + 2, w, 5), st, 9);
            let name = if done_line.is_some() { String::new() } else { current.clone() };
            set_str(buf, x0, area.y + 7, &fit(&name, w as usize), DIM, area);
            let tail = match (&done_line, eta) {
                (Some(d), _) => d.clone(),
                (None, Some(e)) => format!(
                    "{} left · {}",
                    human_eta(e),
                    human_bytes(st.total_bytes.saturating_sub(st.copied) as f64)
                ),
                (None, None) => "estimating…".to_string(),
            };
            set_str(buf, x0, area.y + 8, &fit(&tail, w as usize), DIM, area);
        }

        GraphStyle::D => {
            set_str(buf, x0, area.y, "copy", DIM, area);
            set_str(buf, x0 + 5, area.y, &fit(&current, w as usize - 5), TXT, area);
            draw_graph(buf, Rect::new(x0, area.y + 1, w, 3), st, 9);
            let f = (st.progress() * w as f64) as u16;
            for x in 0..w {
                if let Some(cell) = buf.cell_mut((x0 + x, area.y + 4)) {
                    cell.set_char('━').set_fg(if x < f { FILL } else { GRID });
                }
            }
            let tail = match (&done_line, eta) {
                (Some(d), _) => d.clone(),
                (None, Some(e)) => format!("{pct}% · {} · {} left", speed, short_eta(e)),
                (None, None) => format!("{pct}% · {speed}"),
            };
            set_str(buf, x0, area.y + 5, &fit(&tail, w as usize), TXT, area);
        }

        GraphStyle::C | GraphStyle::Full => {
            let gh = if style == GraphStyle::Full {
                area.height.saturating_sub(14).max(5)
            } else {
                7
            };
            set_str(buf, x0, area.y, "Copying", TXT, area);
            set_str(buf, x0 + 8, area.y, &files_line, DIM, area);

            let axw = 5u16;
            let gx = x0 + axw;
            let gw = w.saturating_sub(axw);
            draw_graph(buf, Rect::new(gx, area.y + 2, gw, gh), st, 10);

            // Speed axis, labelled from the running peak. Aim for a
            // handful of ticks whatever the height.
            let tick = (gh / 6).max(2);
            for r in 0..gh {
                if r % tick == 0 {
                    let frac = 1.0 - (r as f64 / (gh - 1).max(1) as f64);
                    let lab = format!("{:>4}", human_axis(st.peak * frac));
                    set_str(buf, x0, area.y + 2 + r, &lab, DIM, area);
                }
            }

            let ay = area.y + 2 + gh;
            let marker = ((st.progress() * gw as f64) as u16).min(gw.saturating_sub(1));
            for x in 0..gw {
                if let Some(cell) = buf.cell_mut((gx + x, ay)) {
                    if x == marker {
                        cell.set_char('▲').set_fg(ACC);
                    } else {
                        cell.set_char('─').set_fg(GRID);
                    }
                }
            }
            set_str(buf, gx, ay + 1, "0%", DIM, area);
            set_str(buf, gx + gw.saturating_sub(4), ay + 1, "100%", DIM, area);

            let sy = ay + 3;
            set_str(buf, x0, sy, &format!("{pct}% complete"), TXT, area);
            set_str(buf, x0 + 15, sy, &speed, ACC, area);
            if let (Some(e), None) = (eta, &done_line) {
                set_str(buf, x0 + 30, sy, &format!("{} left", human_eta(e)), TXT, area);
            }
            let last = done_line.clone().unwrap_or(current.clone());
            set_str(buf, x0, sy + 1, &fit(&last, w as usize), DIM, area);

            if style == GraphStyle::Full {
                let ly = sy + 3;
                set_str(buf, x0, ly, "Recent", DIM, area);
                for (i, name) in st.recent.iter().rev().take(5).enumerate() {
                    let y = ly + 1 + i as u16;
                    if y < area.bottom() {
                        set_str(buf, x0 + 2, y, &fit(name, w as usize - 2), DIM, area);
                    }
                }
            }
        }
    }
}

pub struct GraphBar {
    style: GraphStyle,
    state: Mutex<State>,
    term: Mutex<Terminal<CrosstermBackend<Stdout>>>,
}

impl GraphBar {
    pub fn new(style: GraphStyle) -> Result<Self> {
        if style.fullscreen() {
            execute!(stdout(), EnterAlternateScreen)?;
        }
        let viewport = if style.fullscreen() {
            Viewport::Fullscreen
        } else {
            Viewport::Inline(style.height())
        };
        let term = Terminal::with_options(
            CrosstermBackend::new(stdout()),
            TerminalOptions { viewport },
        )?;
        Ok(GraphBar {
            style,
            state: Mutex::new(State::new()),
            term: Mutex::new(term),
        })
    }

    fn render(&self, st: &mut State, force: bool) {
        let now = Instant::now();
        if !force && st.last_draw.is_some_and(|d| now.duration_since(d) < DRAW_INTERVAL) {
            return;
        }
        st.last_draw = Some(now);
        let style = self.style;
        if let Ok(mut term) = self.term.lock() {
            let _ = term.draw(|frame| {
                let area = frame.area();
                draw(frame.buffer_mut(), area, st, style);
            });
        }
    }

    /// Leaves the final frame on screen and gives the terminal back.
    fn finish(&self, st: &mut State) {
        let style = self.style;
        let summary = st.summary(", ");

        if let Ok(mut term) = self.term.lock() {
            if style.fullscreen() {
                let _ = execute!(term.backend_mut(), LeaveAlternateScreen);
                let _ = term.show_cursor();
                println!("{summary}");
            } else {
                // Commit the finished frame to the scrollback, then
                // drop the live viewport so it is not left behind
                // twice.
                let _ = term.insert_before(style.height(), |buf| {
                    let area = buf.area;
                    draw(buf, area, st, style);
                });
                let _ = term.clear();
                // `clear` puts the cursor back where the last draw left
                // it, at the end of the viewport's bottom line; move it to
                // the start of the line just below the committed frame.
                let top = term.get_frame().area().y;
                let _ = term.set_cursor_position(Position::new(0, top));
                let _ = term.show_cursor();
            }
        }
    }
}

impl View for GraphBar {
    fn apply(&self, t: Duration, ev: &Event) {
        let Ok(mut st) = self.state.lock() else {
            return;
        };
        let was_finished = st.finished;
        st.apply(t, ev);
        if st.finished {
            if !was_finished {
                self.finish(&mut st);
            }
        } else {
            self.render(&mut st, false);
        }
    }

    /// Applies a whole history before drawing, so the graph appears complete at once.
    fn replay(&self, events: &mut dyn Iterator<Item = (Duration, Event)>) {
        let Ok(mut st) = self.state.lock() else {
            return;
        };
        for (t, ev) in events {
            st.apply(t, &ev);
        }
        if st.finished {
            self.finish(&mut st);
        } else {
            self.render(&mut st, true);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    /// A copy of 100 MB at 10 MB per 50 ms with a slow stretch in the middle, as `progress`
    /// events every 50 ms after a scan.
    fn stream() -> Vec<(Duration, Event)> {
        let total = 100 << 20;
        let mut evs = vec![(ms(5), Event::ScanDone { files: 2, bytes: total })];
        evs.push((ms(6), Event::FileStart { path: "/a/one".into(), size: total / 2 }));
        let mut bytes = 0;
        let mut t = 0;
        while bytes < total {
            t += 50;
            let step = if (40 << 20..60 << 20).contains(&bytes) { 1 << 20 } else { 10 << 20 };
            bytes = (bytes + step).min(total);
            // As the daemon writes them: `file_end` when it happens, the next `progress`
            // counting it.
            if bytes == total / 2 {
                evs.push((ms(t), Event::FileEnd { path: "/a/one".into(), size: total / 2, elapsed: ms(t) }));
                evs.push((ms(t), Event::FileStart { path: "/a/two".into(), size: total / 2 }));
            }
            if bytes == total {
                evs.push((ms(t), Event::FileEnd { path: "/a/two".into(), size: total / 2, elapsed: ms(t) }));
            }
            let files_done = u64::from(bytes >= total / 2) + u64::from(bytes >= total);
            evs.push((ms(t), Event::Progress { bytes, total, files_done }));
        }
        evs.push((ms(t + 10), Event::End(Ending::Completed)));
        evs
    }

    fn run(evs: &[(Duration, Event)]) -> State {
        let mut st = State::new();
        for (t, ev) in evs {
            st.apply(*t, ev);
        }
        st
    }

    #[test]
    fn samples_at_event_time() {
        let st = run(&stream()[..3]);
        // First progress at 50 ms: 10 MB in 50 ms.
        assert_eq!(st.copied, 10 << 20);
        assert!((st.speed - 200.0 * 1048576.0).abs() < 1.0, "{}", st.speed);
        assert!(st.hist.iter().any(|v| *v > 0.0));
    }

    #[test]
    fn replay_in_parts_draws_the_same_graph_as_live() {
        let evs = stream();
        let whole = run(&evs);
        // Attach part way: history first, then live events, into one state.
        let mut split = State::new();
        let (history, live) = evs.split_at(evs.len() / 3);
        for (t, ev) in history.iter().chain(live) {
            split.apply(*t, ev);
        }
        assert_eq!(whole.hist, split.hist);
        assert_eq!(whole.peak, split.peak);
        // The slow stretch shows as a dip in the middle of the graph.
        let mid = whole.hist[BUCKETS / 2];
        assert!(mid > 0.0 && (mid as f64) < whole.peak / 2.0, "{mid} vs {}", whole.peak);
    }

    #[test]
    fn graph_does_not_depend_on_wall_time() {
        let evs = stream();
        let a = run(&evs);
        std::thread::sleep(ms(60));
        let b = run(&evs);
        assert_eq!(a.hist, b.hist);
        assert_eq!(a.now, b.now);
    }

    #[test]
    fn joining_mid_stream_needs_no_earlier_progress() {
        let evs = stream();
        let last_progress = evs.iter().rposition(|(_, e)| matches!(e, Event::Progress { .. })).unwrap();
        let st = run(&evs[last_progress..last_progress + 1]);
        assert_eq!(st.copied, 100 << 20);
        assert_eq!(st.files_done, 2);
        assert_eq!(st.progress(), 1.0);
    }

    #[test]
    fn end_reports_the_average_over_the_job_time() {
        let evs = stream();
        let st = run(&evs);
        assert!(st.finished);
        assert_eq!(st.files_done, 2);
        assert_eq!(st.recent, vec!["/a/one".to_string(), "/a/two".to_string()]);
        let secs = evs.last().unwrap().0.as_secs_f64();
        assert!((st.speed - (100u64 << 20) as f64 / secs).abs() < 1.0);
        assert_eq!(st.shown_eta, Some(0.0));
    }

    #[test]
    fn an_unfinished_end_keeps_the_bytes_copied() {
        for ending in [Ending::Detached, Ending::Failed, Ending::Cancelled, Ending::Interrupted, Ending::Ended] {
            let mut st = State::new();
            st.apply(ms(5), &Event::ScanDone { files: 10, bytes: 1000 });
            st.apply(ms(100), &Event::Progress { bytes: 100, total: 1000, files_done: 1 });
            st.apply(ms(200), &Event::End(ending));
            assert!(st.finished);
            assert_eq!(st.copied, 100);
            assert_eq!(st.progress(), 0.1);
            assert_eq!(st.speed, 500.0);
            assert_eq!(
                st.summary(", "),
                format!("{} 100 B of 1000 B, 1 of 10 files, 0.2s, 500 B/s average", ending.stopped_at())
            );
        }
    }

    #[test]
    fn a_completed_end_shows_every_byte_copied() {
        let st = run(&stream());
        assert_eq!(st.copied, st.total_bytes);
        assert_eq!(st.summary(", ").split(", ").next().unwrap(), "Copied 100.0 MB in 2 files");
    }

    #[test]
    fn totals_follow_progress_until_the_scan_is_done() {
        let mut st = State::new();
        st.apply(ms(50), &Event::Progress { bytes: 1, total: 10, files_done: 0 });
        assert_eq!(st.total_bytes, 10);
        st.apply(ms(60), &Event::ScanDone { files: 3, bytes: 30 });
        st.apply(ms(100), &Event::Progress { bytes: 2, total: 20, files_done: 0 });
        assert_eq!(st.total_bytes, 30);
        assert_eq!(st.total_files, 3);
    }

    #[test]
    fn draws_a_replayed_state_in_every_style() {
        let mut st = run(&stream());
        for style in [GraphStyle::A, GraphStyle::B, GraphStyle::C, GraphStyle::D, GraphStyle::Full] {
            let area = Rect::new(0, 0, 80, 24);
            let mut buf = Buffer::empty(area);
            draw(&mut buf, area, &mut st, style);
        }
    }
}
