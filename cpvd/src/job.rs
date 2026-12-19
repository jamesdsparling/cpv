//! One job: its summary, its history writer and its live subscribers. Running it on libxcp
//! is [`crate::run`].
//!
//! Every event goes through [`Job`]'s lock: it is numbered, timed, applied to the summary,
//! appended to the history and sent to the subscribers in one step, so a subscriber that
//! registers under the same lock (after flushing the history) sees each event exactly once,
//! from the file or from its channel.

use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

use cpv_proto::history::HistoryWriter;
use cpv_proto::{Event, EventKind, JobId, JobSpec, JobState, JobSummary};
use crossbeam_channel as cbc;
use libxcp::control::JobControl;
use log::{error, warn};

use crate::store::{Store, history_tail};
use crate::time;

pub struct Job {
    pub id: JobId,
    /// The device of the destination (or of its nearest existing ancestor): jobs to the same
    /// device run one at a time.
    pub dev: u64,
    pub(crate) dir: PathBuf,
    pub(crate) store: Store,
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
            (state, _) => Err(format!("job {} is {}, not running", self.id, state)),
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
            (state, _) => Err(format!("job {} is {}, not paused", self.id, state)),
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

    pub(crate) fn record(&self, kind: EventKind) {
        let mut inner = self.lock();
        self.emit(&mut inner, kind);
    }

    pub(crate) fn record_progress(&self, bytes: u64, total: u64, files_done: u64, speed: Option<u64>) {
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

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::thread;

    pub(crate) fn test_spec() -> JobSpec {
        JobSpec {
            mode: Default::default(),
            sources: vec!["/a".into()],
            dest: "/b".into(),
            options: Default::default(),
            origin: None,
        }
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
