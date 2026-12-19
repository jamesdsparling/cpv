//! One job: its summary, its history writer, its live subscribers and its copy run.
//!
//! Every event goes through [`Job`]'s lock: it is numbered, timed, applied to the summary,
//! appended to the history and sent to the subscribers in one step, so a subscriber that
//! registers under the same lock (after flushing the history) sees each event exactly once,
//! from the file or from its channel.

use std::collections::{HashSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use cpv_proto::history::{HistoryReader, HistoryWriter};
use cpv_proto::{Conflict, Driver, Event, EventKind, JobId, JobSpec, JobState, JobSummary, Mode, Reflink};
use crossbeam_channel as cbc;
use libxcp::config::{Config, Conflict as XcpConflict, Verify};
use libxcp::control::{JobControl, is_cancelled_error};
use libxcp::drivers::{Drivers, load_driver};
use libxcp::errors::{Result as XcpResult, XcpError};
use libxcp::mover::move_with_control;
use libxcp::feedback::{ProgressCounts, ProgressTicker, SkipReason, StatusUpdate, StatusUpdater};
use log::{error, info, warn};

use crate::store::{Store, TARGET_FILE, Target, history_tail};
use crate::time;

/// libxcp block size for daemon jobs: the granularity of progress, pause and cancel.
pub const BLOCK_SIZE: u64 = 1024 * 1024;
/// The window the reported speed is averaged over.
const SPEED_WINDOW: Duration = Duration::from_secs(3);

pub struct Job {
    pub id: JobId,
    /// The device of the destination (or of its nearest existing ancestor): jobs to the same
    /// device run one at a time.
    pub dev: u64,
    dir: PathBuf,
    store: Store,
    inner: Mutex<Inner>,
}

struct Inner {
    summary: JobSummary,
    /// Open while the job's history can grow: queued, running or paused.
    writer: Option<HistoryWriter>,
    next_seq: u64,
    /// `t` of the run so far, for a run resumed after an interruption.
    t_base: u64,
    run_start: Option<Instant>,
    subscribers: Vec<Subscriber>,
    control: Option<JobControl>,
}

/// Events a subscriber may have queued before it is dropped as too slow. A client that keeps
/// up never gets near it (a `progress` every 50 ms and two events per file); one that stopped
/// reading would otherwise make the daemon hold every later event of the job in memory.
/// Small under test, where each event costs a state change written to `job.json`.
pub const SUBSCRIBER_QUEUE: usize = if cfg!(test) { 64 } else { 4096 };

/// The job's end of a subscription.
struct Subscriber {
    tx: cbc::Sender<Event>,
    /// Set when the subscriber is dropped because its queue was full.
    lagged: Arc<AtomicBool>,
}

/// Sends `ev` to every subscriber, dropping those whose queue is full or whose end is gone.
fn broadcast(id: &JobId, subscribers: &mut Vec<Subscriber>, ev: &Event) {
    subscribers.retain(|s| match s.tx.try_send(ev.clone()) {
        Ok(()) => true,
        Err(cbc::TrySendError::Full(_)) => {
            warn!("Job {id}: dropping a subscriber {SUBSCRIBER_QUEUE} events behind");
            s.lagged.store(true, Ordering::Release);
            false
        }
        Err(cbc::TrySendError::Disconnected(_)) => false,
    });
}

/// What [`Job::subscribe`] hands the connection: replay the history file up to `upto`
/// (everything when `None`), then follow `live` if there is one.
pub struct Subscription {
    pub dir: PathBuf,
    pub upto: Option<u64>,
    pub live: Option<Live>,
}

/// The live part of a subscription: events after `upto`, until the job ends or the
/// subscriber falls [`SUBSCRIBER_QUEUE`] events behind.
pub struct Live {
    pub rx: cbc::Receiver<Event>,
    lagged: Arc<AtomicBool>,
}

impl Live {
    /// Whether the job dropped this subscriber because its queue was full (rather than because
    /// the job ended). Meaningful once `rx` is disconnected.
    pub fn lagged(&self) -> bool {
        self.lagged.load(Ordering::Acquire)
    }
}

impl Job {
    /// Creates a new queued job: its directory, its first events and its `job.json`.
    pub fn create(store: &Store, id: JobId, spec: JobSpec, dev: u64) -> io::Result<Arc<Job>> {
        let dir = store.create_job_dir(&id)?;
        let created = time::rfc3339(time::now_secs());
        let summary = new_summary(id.clone(), spec.clone(), created.clone());
        let job = Job::new(store, summary, dev);
        {
            let mut inner = job.lock();
            inner.writer = Some(HistoryWriter::open(&dir)?);
            job.emit(&mut inner, EventKind::Job { id, spec, created });
            job.set_state_locked(&mut inner, JobState::Queued);
        }
        Ok(Arc::new(job))
    }

    /// A job loaded from its `job.json`, history closed.
    pub fn load(store: &Store, summary: JobSummary, dev: u64) -> Arc<Job> {
        Arc::new(Job::new(store, summary, dev))
    }

    fn new(store: &Store, summary: JobSummary, dev: u64) -> Job {
        Job {
            id: summary.id.clone(),
            dev,
            dir: store.job_dir(&summary.id),
            store: store.clone(),
            inner: Mutex::new(Inner {
                summary,
                writer: None,
                next_seq: 0,
                t_base: 0,
                run_start: None,
                subscribers: Vec::new(),
                control: None,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn summary(&self) -> JobSummary {
        self.lock().summary.clone()
    }

    pub fn state(&self) -> JobState {
        self.lock().summary.state
    }

    pub fn spec(&self) -> JobSpec {
        self.lock().summary.spec.clone()
    }

    /// Opens the history for appending again (a job loaded from disk), continuing its
    /// numbering and its clock.
    pub fn reopen(&self) -> io::Result<()> {
        let mut inner = self.lock();
        if inner.writer.is_none() {
            self.reopen_locked(&mut inner)?;
        }
        Ok(())
    }

    /// A job found running or paused at daemon start: the daemon stopped under it. Records
    /// `interrupted`. The history stays uncompressed, as it may be appended to on resume.
    pub fn mark_interrupted(&self) -> io::Result<()> {
        self.reopen()?;
        let mut inner = self.lock();
        inner.summary.speed = None;
        inner.summary.eta = None;
        self.set_state_locked(&mut inner, JobState::Interrupted);
        inner.writer = None;
        Ok(())
    }

    /// `resume` of an interrupted job: queue it again. Its run then handles the files the
    /// interrupted run started with `skip-identical` (see [`resume_paths`]).
    pub fn requeue_interrupted(&self) -> io::Result<()> {
        self.reopen()?;
        let mut inner = self.lock();
        inner.summary.ended = None;
        self.set_state_locked(&mut inner, JobState::Queued);
        Ok(())
    }

    /// Ends a job that never ran or whose run is over: records the final state, compresses the
    /// history and ends every subscription. Subscribers get the final `state` event only once
    /// the history is compressed and the summary written, so a client that stops at that event
    /// finds the job directory complete.
    pub fn finish(&self, state: JobState) {
        debug_assert!(state.is_ended() && state != JobState::Interrupted);
        let mut inner = self.lock();
        if inner.writer.is_none()
            && let Err(e) = self.reopen_locked(&mut inner)
        {
            warn!("Job {}: cannot reopen history: {e}", self.id);
        }
        inner.control = None;
        Self::stop_clock(&mut inner);
        inner.summary.speed = None;
        inner.summary.eta = None;
        let mut subscribers = std::mem::take(&mut inner.subscribers);
        let last = self.set_state_locked(&mut inner, state);
        if let Some(w) = inner.writer.take()
            && let Err(e) = w.finish()
        {
            error!("Job {}: cannot compress history: {e}", self.id);
        }
        broadcast(&self.id, &mut subscribers, &last);
    }

    fn reopen_locked(&self, inner: &mut Inner) -> io::Result<()> {
        let (next_seq, last_t) = history_tail(&self.dir)?;
        inner.writer = Some(HistoryWriter::open(&self.dir)?);
        inner.next_seq = next_seq;
        inner.t_base = last_t;
        inner.run_start = None;
        Ok(())
    }

    /// Pauses a running job.
    pub fn pause(&self) -> Result<(), String> {
        let mut inner = self.lock();
        match (inner.summary.state, inner.control.clone()) {
            (JobState::Running | JobState::Scanning, Some(c)) => {
                c.pause();
                inner.summary.speed = None;
                inner.summary.eta = None;
                self.set_state_locked(&mut inner, JobState::Paused);
                Ok(())
            }
            (state, _) => Err(format!("job {} is {}, not running", self.id, state_name(state))),
        }
    }

    /// Lets a paused job go on. (An interrupted job is resumed by the daemon, which queues it.)
    pub fn resume_paused(&self) -> Result<(), String> {
        let mut inner = self.lock();
        match (inner.summary.state, inner.control.clone()) {
            (JobState::Paused, Some(c)) => {
                c.resume();
                self.set_state_locked(&mut inner, JobState::Running);
                Ok(())
            }
            (state, _) => Err(format!("job {} is {}, not paused", self.id, state_name(state))),
        }
    }

    /// Cancels a running or paused job. Its run ends it as `cancelled`.
    pub fn cancel_run(&self) -> Result<(), String> {
        match self.lock().control.clone() {
            Some(c) => {
                c.cancel();
                Ok(())
            }
            None => Err(format!("job {} is not running", self.id)),
        }
    }

    /// Registers a subscriber. Events before the returned `upto` are in the history file
    /// (flushed here); later ones arrive on `live`.
    pub fn subscribe(&self) -> io::Result<Subscription> {
        let mut inner = self.lock();
        let Some(writer) = inner.writer.as_mut() else {
            return Ok(Subscription { dir: self.dir.clone(), upto: None, live: None });
        };
        writer.flush()?;
        let (tx, rx) = cbc::bounded(SUBSCRIBER_QUEUE);
        let lagged = Arc::new(AtomicBool::new(false));
        inner.subscribers.push(Subscriber { tx, lagged: lagged.clone() });
        let live = Live { rx, lagged };
        Ok(Subscription { dir: self.dir.clone(), upto: Some(inner.next_seq), live: Some(live) })
    }

    /// Freezes the job's clock at its current `t`, so later events never go back in time.
    fn stop_clock(inner: &mut Inner) {
        inner.t_base = Self::now_t(inner);
        inner.run_start = None;
    }

    fn now_t(inner: &Inner) -> u64 {
        inner.t_base + inner.run_start.map_or(0, |s| s.elapsed().as_millis() as u64)
    }

    /// Numbers, times, records and broadcasts one event.
    fn emit(&self, inner: &mut Inner, kind: EventKind) -> Event {
        apply(&mut inner.summary, &kind);
        let ev = Event::new(inner.next_seq, Self::now_t(inner), kind);
        inner.next_seq += 1;
        if let Some(w) = inner.writer.as_mut()
            && let Err(e) = w.append(&ev)
        {
            error!("Job {}: cannot write history: {e}", self.id);
        }
        broadcast(&self.id, &mut inner.subscribers, &ev);
        ev
    }

    /// Records a state change: the `state` event, the flushed history and `job.json`.
    fn set_state_locked(&self, inner: &mut Inner, state: JobState) -> Event {
        let now = time::rfc3339(time::now_secs());
        match state {
            JobState::Running | JobState::Scanning | JobState::Paused
                if inner.summary.started.is_none() =>
            {
                inner.summary.started = Some(now);
            }
            JobState::Running | JobState::Scanning | JobState::Paused => {}
            s if s.is_ended() => inner.summary.ended = Some(now),
            _ => {}
        }
        let ev = self.emit(inner, EventKind::State { state });
        if let Some(w) = inner.writer.as_mut()
            && let Err(e) = w.flush()
        {
            error!("Job {}: cannot write history: {e}", self.id);
        }
        if let Err(e) = self.store.write_summary(&inner.summary) {
            error!("Job {}: cannot write summary: {e}", self.id);
        }
        ev
    }

    pub(crate) fn begin_run(&self, control: JobControl, paused: bool) {
        let mut inner = self.lock();
        let s = &mut inner.summary;
        s.files_total = None;
        s.bytes_total = None;
        s.files_done = 0;
        s.bytes_done = 0;
        s.skipped = 0;
        s.errors = 0;
        Self::stop_clock(&mut inner);
        inner.run_start = Some(Instant::now());
        inner.control = Some(control);
        self.set_state_locked(&mut inner, if paused { JobState::Paused } else { JobState::Running });
    }

    fn record(&self, kind: EventKind) {
        let mut inner = self.lock();
        self.emit(&mut inner, kind);
    }

    fn record_progress(&self, bytes: u64, total: u64, files_done: u64, speed: Option<u64>) {
        let mut inner = self.lock();
        if inner.summary.state == JobState::Running {
            inner.summary.speed = speed;
            inner.summary.eta = match (speed, inner.summary.bytes_total) {
                (Some(s), Some(t)) if s > 0 => Some(t.saturating_sub(bytes).div_ceil(s)),
                _ => None,
            };
        }
        self.emit(&mut inner, EventKind::Progress { bytes, total, files_done });
    }
}

fn new_summary(id: JobId, spec: JobSpec, created: String) -> JobSummary {
    JobSummary {
        id,
        spec,
        state: JobState::Queued,
        files_total: None,
        bytes_total: None,
        files_done: 0,
        bytes_done: 0,
        skipped: 0,
        errors: 0,
        speed: None,
        eta: None,
        created,
        started: None,
        ended: None,
    }
}

/// Applies an event to the summary.
fn apply(s: &mut JobSummary, kind: &EventKind) {
    match kind {
        EventKind::State { state } => s.state = *state,
        EventKind::Progress { bytes, files_done, .. } => {
            s.bytes_done = *bytes;
            s.files_done = *files_done;
        }
        EventKind::ScanDone { files, bytes } => {
            s.files_total = Some(*files);
            s.bytes_total = Some(*bytes);
        }
        EventKind::Skipped { .. } => s.skipped += 1,
        EventKind::Error { .. } => s.errors += 1,
        EventKind::Job { .. }
        | EventKind::FileStart { .. }
        | EventKind::FileEnd { .. }
        | EventKind::Unknown => {}
    }
}

pub fn state_name(state: JobState) -> &'static str {
    match state {
        JobState::Queued => "queued",
        JobState::Scanning => "scanning",
        JobState::Running => "running",
        JobState::Paused => "paused",
        JobState::Completed => "completed",
        JobState::Failed => "failed",
        JobState::Cancelled => "cancelled",
        JobState::Interrupted => "interrupted",
    }
}

/// The libxcp configuration for a job's options.
pub fn xcp_config(opts: &cpv_proto::Options) -> Config {
    let mut config = Config {
        workers: 0,
        block_size: BLOCK_SIZE,
        fsync: opts.fsync,
        reflink: match opts.reflink {
            Reflink::Auto => libxcp::config::Reflink::Auto,
            Reflink::Always => libxcp::config::Reflink::Always,
            Reflink::Never => libxcp::config::Reflink::Never,
        },
        // Per-file errors are `error` events and the job goes on (design/daemon.md).
        keep_going: true,
        ..Config::default()
    };
    config.conflict = match opts.conflict {
        Conflict::Overwrite => XcpConflict::Overwrite,
        Conflict::Skip => XcpConflict::Skip,
        Conflict::SkipIdentical => XcpConflict::SkipIdentical,
        Conflict::Backup => XcpConflict::Backup,
        Conflict::Abort => XcpConflict::Abort,
    };
    config
}

/// For a job that was interrupted before: the source files its earlier runs started
/// (`file_start`), which a resumed run handles with `skip-identical` (finished ones skipped,
/// the partial one copied again) while every other path keeps the job's policy. `None` for a
/// first run.
fn resume_paths(dir: &Path) -> io::Result<Option<HashSet<PathBuf>>> {
    let mut interrupted = false;
    let mut paths = HashSet::new();
    for ev in HistoryReader::open(dir)? {
        match ev {
            Ok(ev) => match ev.kind {
                EventKind::State { state: JobState::Interrupted } => interrupted = true,
                EventKind::FileStart { path, .. } => {
                    paths.insert(path);
                }
                _ => {}
            },
            // As history_tail: count up to the last good line.
            Err(_) => break,
        }
    }
    Ok(interrupted.then_some(paths))
}

/// Fixes where the target goes (see [`Target`]) and returns libxcp's `no_target_directory`.
///
/// The first run records whether `dest` is a directory. A resumed run of a single source
/// whose `dest` was not a directory then sets `no_target_directory`, so the source still
/// becomes `dest` although the interrupted run created it.
///
/// A resumed run that finds no record (the daemon died before the first run wrote it, or the
/// job was started by an older daemon) decides from `dest` as it is now and records that, so
/// a later resume keeps the same layout and cannot nest the tree one level deeper.
fn fix_target(job: &Job, spec: &JobSpec, resumed: bool) -> Result<bool, String> {
    let recorded = if resumed {
        job.store.read_target(&job.id).map_err(|e| format!("cannot read {TARGET_FILE}: {e}"))?
    } else {
        None
    };
    let target = match recorded {
        Some(target) => target,
        None => {
            let target = Target { into_dest: spec.dest.is_dir() };
            job.store.write_target(&job.id, target).map_err(|e| format!("cannot write {TARGET_FILE}: {e}"))?;
            target
        }
    };
    Ok(resumed && spec.sources.len() == 1 && !target.into_dest)
}

fn xcp_driver(driver: Driver) -> Drivers {
    match driver {
        Driver::ParFile => Drivers::ParFile,
        Driver::ParBlock => Drivers::ParBlock,
    }
}

/// Forwards libxcp's updates, unbatched, to the job's recorder.
struct Forward(cbc::Sender<StatusUpdate>);

impl StatusUpdater for Forward {
    fn send(&self, update: StatusUpdate) -> XcpResult<()> {
        // The recorder outlives the copy; a send can only fail if it panicked.
        let _ = self.0.send(update);
        Ok(())
    }
}

/// Runs the job on its own threads: the copy, and the recorder that turns libxcp's updates
/// into events. `on_end` is called once the job has ended (its final state recorded).
///
/// The job is `running` (or `paused`) with its control set before this returns, so a cancel
/// that comes before the thread gets going stops it rather than finding the job still queued.
/// If the thread cannot be started the job is recorded as failed (`on_end` is not called)
/// and the error is returned.
pub fn run(
    job: Arc<Job>,
    start_paused: bool,
    on_end: impl FnOnce() + Send + 'static,
) -> io::Result<()> {
    let control = JobControl::new();
    if start_paused {
        control.pause();
    }
    job.begin_run(control.clone(), start_paused);
    let name = format!("job-{}", job.id);
    let thread_job = job.clone();
    let spawned = thread::Builder::new().name(name).spawn(move || {
        let job = thread_job;
        let state = run_job(&job, control);
        info!("Job {} ended {}", job.id, state_name(state));
        job.finish(state);
        on_end();
    });
    if let Err(e) = spawned {
        job.record(EventKind::Error { path: None, msg: format!("cannot start the job's thread: {e}") });
        job.finish(JobState::Failed);
        return Err(e);
    }
    Ok(())
}

// The job goes from `queued` straight to `running`: libxcp scans the tree while it copies
// (`ScanDone` arrives during the copy), so there is no separate scan phase to report as
// `scanning`. The state stays in the protocol for a driver that scans first.
fn run_job(job: &Arc<Job>, control: JobControl) -> JobState {
    let spec = job.spec();
    info!("Job {} started: {:?} -> {:?}", job.id, spec.sources, spec.dest);
    if control.is_cancelled() {
        return JobState::Cancelled;
    }

    let resume = resume_paths(&job.dir).map_err(|e| format!("cannot read history: {e}"));
    let loaded = (|| {
        let mut c = xcp_config(&spec.options);
        c.resume_paths = resume?.map(Arc::new);
        c.no_target_directory = fix_target(job, &spec, c.resume_paths.is_some())?;
        let c = Arc::new(c);
        let d = load_driver(xcp_driver(spec.options.driver), &c).map_err(|e| e.to_string())?;
        Ok::<_, String>((c, d))
    })();
    let (config, driver) = match loaded {
        Ok(cd) => cd,
        Err(msg) => {
            job.record(EventKind::Error { path: None, msg });
            return JobState::Failed;
        }
    };

    let mut sources = spec.sources.clone();
    if spec.mode == Mode::Move && config.resume_paths.is_some() {
        // A source the interrupted run renamed, or copied and deleted whole, is gone: it
        // has been moved already.
        sources.retain(|s| {
            let there = s.symlink_metadata().is_ok();
            if !there {
                info!("Job {}: {s:?} is gone, moved by the interrupted run", job.id);
            }
            there
        });
        if sources.is_empty() {
            return JobState::Completed;
        }
    }

    let (tx, rx) = cbc::unbounded();
    let copy = {
        let dest = spec.dest.clone();
        let stats: Arc<dyn StatusUpdater> = Arc::new(Forward(tx));
        let mode = spec.mode;
        let verify = match spec.options.verify {
            cpv_proto::job::Verify::Size => Verify::Size,
            cpv_proto::job::Verify::Contents => Verify::Contents,
        };
        thread::spawn(move || match mode {
            Mode::Copy => driver.copy_with_control(sources, &dest, stats, control),
            Mode::Move => move_with_control(&*driver, &config, sources, &dest, stats, control, verify),
        })
    };

    let mut rec = Recorder::new(job.clone());
    loop {
        match rx.recv_timeout(rec.until_tick()) {
            Ok(update) => rec.update(update),
            Err(cbc::RecvTimeoutError::Timeout) => {
                if copy.is_finished() {
                    rx.try_iter().for_each(|u| rec.update(u));
                    break;
                }
            }
            Err(cbc::RecvTimeoutError::Disconnected) => break,
        }
        rec.tick(false);
    }
    rec.tick(true);

    let result = copy.join().unwrap_or_else(|_| Err(anyhow::anyhow!("copy thread panicked")));
    let files_failed =
        matches!(result.as_ref().map_err(|e| e.downcast_ref::<XcpError>()), Err(Some(XcpError::FilesFailed(_))));
    match result {
        Ok(()) => JobState::Completed,
        Err(e) if is_cancelled_error(&e) => JobState::Cancelled,
        // Every other file was copied (and for a move, its source deleted); the failed ones
        // are `error` events and their sources stay.
        Err(_) if files_failed => JobState::Completed,
        Err(e) => {
            // libxcp reports an error that stops the copy as an `error` event before it
            // returns it; record the result only when no event said why the job failed.
            if rec.errors == 0 {
                job.record(EventKind::Error { path: None, msg: e.to_string() });
            }
            JobState::Failed
        }
    }
}

/// Records libxcp's updates as job events, with its raw byte counts batched by a
/// [ProgressTicker] into `progress` events.
struct Recorder {
    job: Arc<Job>,
    started: Instant,
    ticker: ProgressTicker,
    errors: u64,
    /// (time since `started`, bytes) of recent `progress` events, for the speed.
    samples: VecDeque<(Duration, u64)>,
}

impl Recorder {
    fn new(job: Arc<Job>) -> Recorder {
        Recorder {
            job,
            started: Instant::now(),
            ticker: ProgressTicker::new(),
            errors: 0,
            samples: VecDeque::new(),
        }
    }

    fn until_tick(&self) -> Duration {
        self.ticker.until_tick(self.started.elapsed())
    }

    fn update(&mut self, update: StatusUpdate) {
        self.ticker.apply(&update);
        match update {
            StatusUpdate::Copied(_) | StatusUpdate::Size(_) => {}
            StatusUpdate::ScanDone { files, bytes } => {
                self.job.record(EventKind::ScanDone { files, bytes })
            }
            StatusUpdate::FileStart { path, size } => {
                self.job.record(EventKind::FileStart { path, size })
            }
            StatusUpdate::FileEnd { path, size, elapsed } => {
                let elapsed_ms = elapsed.as_millis() as u64;
                self.job.record(EventKind::FileEnd { path, size, elapsed_ms });
            }
            StatusUpdate::Skipped { path, reason } => {
                let reason = match reason {
                    SkipReason::Exists => "exists",
                    SkipReason::Identical => "identical",
                };
                self.job.record(EventKind::Skipped { path, reason: reason.into() });
            }
            StatusUpdate::Error { path, err } => {
                self.errors += 1;
                let msg = match err {
                    XcpError::CopyError(msg) => msg,
                    err => err.to_string(),
                };
                self.job.record(EventKind::Error { path, msg });
            }
        }
    }

    /// Writes a `progress` event if the ticker says one is due.
    fn tick(&mut self, force: bool) {
        self.tick_at(self.started.elapsed(), force);
    }

    fn tick_at(&mut self, now: Duration, force: bool) {
        let Some(ProgressCounts { bytes, total, files_done }) = self.ticker.tick(now, force) else {
            return;
        };
        self.samples.push_back((now, bytes));
        while self.samples.len() > 2 && now - self.samples[0].0 > SPEED_WINDOW {
            self.samples.pop_front();
        }
        let speed = self.samples.front().and_then(|&(t0, b0)| {
            let dt = (now - t0).as_secs_f64();
            (dt > 0.0).then(|| ((bytes - b0) as f64 / dt) as u64)
        });
        self.job.record_progress(bytes, total, files_done, speed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn conflict_mapping() {
        let opts = |conflict| cpv_proto::Options { conflict, ..Default::default() };
        let c = xcp_config(&opts(Conflict::Overwrite));
        assert_eq!(c.conflict, XcpConflict::Overwrite);
        assert_eq!(c.block_size, BLOCK_SIZE);
        for (ours, theirs) in [
            (Conflict::Skip, XcpConflict::Skip),
            (Conflict::SkipIdentical, XcpConflict::SkipIdentical),
            (Conflict::Backup, XcpConflict::Backup),
            (Conflict::Abort, XcpConflict::Abort),
        ] {
            assert_eq!(xcp_config(&opts(ours)).conflict, theirs);
        }
    }

    fn test_spec() -> JobSpec {
        JobSpec {
            mode: Default::default(),
            sources: vec!["/a".into()],
            dest: "/b".into(),
            options: Default::default(),
            origin: None,
        }
    }

    /// A cancel that arrives before the job's thread has started stops the job: nothing is
    /// copied and it ends cancelled.
    #[test]
    fn cancel_right_after_run_copies_nothing() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Store::open(tmp.path().join("state")).unwrap();
        let src = tmp.path().join("src");
        std::fs::create_dir(&src).unwrap();
        std::fs::write(src.join("a.txt"), b"hello").unwrap();
        let dest = tmp.path().join("dest");
        std::fs::create_dir(&dest).unwrap();
        let spec = JobSpec { sources: vec![src], dest: dest.clone(), ..test_spec() };
        let job = Job::create(&store, JobId::new(20261208, 1), spec, 0).unwrap();

        let (tx, rx) = mpsc::channel();
        run(job.clone(), true, move || tx.send(()).unwrap()).unwrap();
        // No gap in which the job is still queued without a control to cancel.
        job.cancel_run().unwrap();
        rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(job.state(), JobState::Cancelled);
        assert_eq!(std::fs::read_dir(&dest).unwrap().count(), 0);
    }

    #[test]
    fn pause_resume_cancel_of_a_running_job() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Store::open(tmp.path()).unwrap();
        let job = Job::create(&store, JobId::new(20261208, 1), test_spec(), 0).unwrap();
        assert!(job.pause().unwrap_err().contains("queued"));
        assert!(job.cancel_run().is_err());

        let control = JobControl::new();
        job.begin_run(control.clone(), false);
        assert_eq!(job.state(), JobState::Running);
        job.pause().unwrap();
        assert!(control.is_paused());
        assert_eq!(job.state(), JobState::Paused);
        assert!(job.pause().is_err());
        job.resume_paused().unwrap();
        assert!(!control.is_paused());
        assert!(job.resume_paused().is_err());
        job.cancel_run().unwrap();
        assert!(control.is_cancelled());
        job.finish(JobState::Cancelled);
        assert!(job.cancel_run().is_err());

        let saved: JobSummary = serde_json::from_slice(
            &std::fs::read(store.job_dir(&job.id).join("job.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(saved.state, JobState::Cancelled);
        assert!(saved.started.is_some() && saved.ended.is_some());
        let states: Vec<JobState> = cpv_proto::history::HistoryReader::open(store.job_dir(&job.id))
            .unwrap()
            .filter_map(|e| match e.unwrap().kind {
                EventKind::State { state } => Some(state),
                _ => None,
            })
            .collect();
        use JobState::*;
        assert_eq!(states, [Queued, Running, Paused, Running, Cancelled]);
    }

    #[test]
    fn summary_follows_events() {
        let mut s = new_summary(JobId::new(20261208, 1), test_spec(), "x".into());
        apply(&mut s, &EventKind::State { state: JobState::Running });
        apply(&mut s, &EventKind::Progress { bytes: 10, total: 20, files_done: 1 });
        apply(&mut s, &EventKind::ScanDone { files: 2, bytes: 20 });
        apply(&mut s, &EventKind::Skipped { path: "/a/x".into(), reason: "exists".into() });
        apply(&mut s, &EventKind::Error { path: None, msg: "bad".into() });
        assert_eq!(s.state, JobState::Running);
        assert_eq!((s.bytes_done, s.files_done), (10, 1));
        assert_eq!((s.files_total, s.bytes_total), (Some(2), Some(20)));
        assert_eq!((s.skipped, s.errors), (1, 1));
    }

    /// The recorder writes `file_end` before the `progress` that counts it, and `progress`
    /// only when the ticker says one is due.
    #[test]
    fn recorder_writes_file_end_then_progress() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Store::open(tmp.path()).unwrap();
        let job = Job::create(&store, JobId::new(20261219, 1), test_spec(), 0).unwrap();
        job.begin_run(JobControl::new(), false);
        let sub = job.subscribe().unwrap().live.unwrap();
        sub.rx.try_iter().for_each(drop);
        let mut rec = Recorder::new(job.clone());
        let ms = Duration::from_millis;
        rec.update(StatusUpdate::Size(10));
        rec.update(StatusUpdate::Copied(10));
        rec.tick_at(ms(10), false);
        rec.update(StatusUpdate::FileEnd { path: "/a/x".into(), size: 10, elapsed: ms(5) });
        rec.tick_at(ms(60), false);
        rec.tick_at(ms(200), true);
        let kinds: Vec<_> = sub.rx.try_iter().map(|ev| ev.kind).collect();
        assert_eq!(kinds, [
            EventKind::FileEnd { path: "/a/x".into(), size: 10, elapsed_ms: 5 },
            EventKind::Progress { bytes: 10, total: 10, files_done: 1 },
        ]);
    }

    /// A subscriber that never reads is dropped once its queue fills; one that reads keeps
    /// getting every event, and the job carries on.
    #[test]
    fn stalled_subscriber_is_dropped() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Store::open(tmp.path()).unwrap();
        let job = Job::create(&store, JobId::new(20261218, 1), test_spec(), 0).unwrap();
        job.begin_run(JobControl::new(), false);
        let slow = job.subscribe().unwrap().live.unwrap();
        let fast = job.subscribe().unwrap().live.unwrap();
        let mut got = 0;
        for _ in 0..SUBSCRIBER_QUEUE {
            job.pause().unwrap();
            job.resume_paused().unwrap();
            got += fast.rx.try_iter().count();
        }
        assert_eq!(got, 2 * SUBSCRIBER_QUEUE);
        assert!(!fast.lagged());
        assert!(slow.lagged());
        assert_eq!(slow.rx.try_iter().count(), SUBSCRIBER_QUEUE);
        assert!(slow.rx.recv().is_err(), "dropped by the job");
        assert_eq!(job.lock().subscribers.len(), 1);
        assert_eq!(job.state(), JobState::Running);
    }

    /// A subscriber that sees the final `state` event finds the history compressed and the
    /// summary written: it may look at the job directory as soon as the event arrives.
    #[test]
    fn final_event_follows_compressed_history() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Store::open(tmp.path()).unwrap();
        for n in 1..=20 {
            let job = Job::create(&store, JobId::new(20261219, n), test_spec(), 0).unwrap();
            job.begin_run(JobControl::new(), false);
            let live = job.subscribe().unwrap().live.unwrap();
            let finisher = {
                let job = job.clone();
                thread::spawn(move || job.finish(JobState::Completed))
            };
            let dir = store.job_dir(&job.id);
            loop {
                let ev = live.rx.recv().expect("the final event");
                if ev.kind == (EventKind::State { state: JobState::Completed }) {
                    break;
                }
            }
            assert!(dir.join("events.jsonl.gz").exists(), "job {n}: history not compressed yet");
            assert!(!dir.join("events.jsonl").exists(), "job {n}: plain history still there");
            let saved: JobSummary =
                serde_json::from_slice(&std::fs::read(dir.join("job.json")).unwrap()).unwrap();
            assert_eq!(saved.state, JobState::Completed);
            finisher.join().unwrap();
        }
    }
}
