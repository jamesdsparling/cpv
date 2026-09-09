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

use std::io::{Stdout, stdout};
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use clap::ValueEnum;
use ratatui::backend::CrosstermBackend;
use ratatui::buffer::Buffer;
use ratatui::crossterm::execute;
use ratatui::crossterm::terminal::{EnterAlternateScreen, LeaveAlternateScreen};
use ratatui::layout::Rect;
use ratatui::style::Color;
use ratatui::{Terminal, TerminalOptions, Viewport};

use libxcp::errors::Result;

use crate::progress::ProgressBar;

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
const SAMPLE_INTERVAL: Duration = Duration::from_millis(50);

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
    started: Instant,
    total_bytes: u64,
    total_files: u64,
    scan_done: bool,
    copied: u64,
    files_done: u64,
    current: Option<String>,
    recent: Vec<String>,

    last_sample: Instant,
    last_copied: u64,
    last_bucket: usize,
    speed: f64,
    peak: f64,
    hist: Vec<f32>,

    shown_eta: Option<f64>,
    last_draw: Instant,
    finished: bool,
}

impl State {
    fn new() -> Self {
        let now = Instant::now();
        State {
            started: now,
            total_bytes: 0,
            total_files: 0,
            scan_done: false,
            copied: 0,
            files_done: 0,
            current: None,
            recent: Vec::new(),
            last_sample: now,
            last_copied: 0,
            last_bucket: 0,
            speed: 0.0,
            peak: 0.0,
            hist: vec![0.0; BUCKETS],
            shown_eta: None,
            last_draw: now - DRAW_INTERVAL,
            finished: false,
        }
    }

    fn progress(&self) -> f64 {
        if self.total_bytes == 0 {
            0.0
        } else {
            (self.copied as f64 / self.total_bytes as f64).clamp(0.0, 1.0)
        }
    }

    /// Fold the byte counter into a smoothed rate, and record it
    /// against the current progress position.
    fn sample(&mut self, now: Instant) {
        let dt = now.duration_since(self.last_sample).as_secs_f64();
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

    let done_line = if st.finished {
        let secs = st.started.elapsed().as_secs_f64();
        Some(format!(
            "Copied {} in {} files · {:.1}s · {} average",
            human_bytes(st.total_bytes as f64),
            st.total_files,
            secs,
            human_rate(st.speed)
        ))
    } else {
        None
    };

    let files_line = if st.scan_done {
        format!(
            "{} of {} files",
            st.files_done,
            st.total_files
        )
    } else {
        format!("scanning, {} files so far", st.total_files)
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

    fn render(&self, force: bool) {
        let Ok(mut st) = self.state.lock() else {
            return;
        };
        let now = Instant::now();
        st.sample(now);
        if !force && now.duration_since(st.last_draw) < DRAW_INTERVAL {
            return;
        }
        st.last_draw = now;
        let style = self.style;
        if let Ok(mut term) = self.term.lock() {
            let _ = term.draw(|frame| {
                let area = frame.area();
                draw(frame.buffer_mut(), area, &mut st, style);
            });
        }
    }
}

impl ProgressBar for GraphBar {
    fn scan_done(&self, files: u64, bytes: u64) {
        if let Ok(mut st) = self.state.lock() {
            st.scan_done = true;
            st.total_files = files;
            st.total_bytes = bytes;
        }
        self.render(false);
    }

    fn file_start(&self, path: &Path, _size: u64) {
        if let Ok(mut st) = self.state.lock() {
            st.current = Some(path.display().to_string());
        }
        self.render(false);
    }

    fn file_end(&self, path: &Path, _size: u64, _elapsed: Duration) {
        if let Ok(mut st) = self.state.lock() {
            st.files_done += 1;
            let name = path.display().to_string();
            st.recent.push(name);
            if st.recent.len() > 32 {
                st.recent.remove(0);
            }
        }
        self.render(false);
    }

    fn set_size(&self, size: u64) {
        if let Ok(mut st) = self.state.lock() {
            st.total_bytes = size;
        }
    }

    fn inc_size(&self, size: u64) {
        if let Ok(mut st) = self.state.lock() {
            st.total_bytes += size;
            st.total_files += 1;
        }
        self.render(false);
    }

    fn inc(&self, size: u64) {
        if let Ok(mut st) = self.state.lock() {
            st.copied += size;
        }
        self.render(false);
    }

    fn end(&self) {
        let Ok(mut st) = self.state.lock() else {
            return;
        };
        if st.finished {
            return;
        }
        st.finished = true;
        st.copied = st.total_bytes;
        let elapsed = st.started.elapsed().as_secs_f64();
        if elapsed > 0.0 {
            st.speed = st.total_bytes as f64 / elapsed;
        }
        st.shown_eta = Some(0.0);

        let style = self.style;
        let summary = format!(
            "Copied {} in {} files, {:.1}s, {} average",
            human_bytes(st.total_bytes as f64),
            st.total_files,
            elapsed,
            human_rate(st.speed)
        );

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
                    draw(buf, area, &mut st, style);
                });
                let _ = term.clear();
                let _ = term.show_cursor();
            }
        }
    }
}
