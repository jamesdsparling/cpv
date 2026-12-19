//! Running a [`Job`] on libxcp: its configuration, the copy thread and the recorder that
//! turns libxcp's updates into the job's events.

use std::collections::{HashSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use cpv_proto::history::HistoryReader;
use cpv_proto::{Conflict, Driver, EventKind, JobSpec, JobState, Mode, Reflink};
use crossbeam_channel as cbc;
use libxcp::config::{Config, Conflict as XcpConflict, Verify};
use libxcp::control::{JobControl, is_cancelled_error};
use libxcp::drivers::{Drivers, load_driver};
use libxcp::errors::{Result as XcpResult, XcpError};
use libxcp::feedback::{ProgressCounts, ProgressTicker, SkipReason, StatusUpdate, StatusUpdater};
use libxcp::mover::move_with_control;
use log::info;

use crate::job::Job;
use crate::store::{TARGET_FILE, Target};

/// libxcp block size for daemon jobs: the granularity of progress, pause and cancel.
pub const BLOCK_SIZE: u64 = 1024 * 1024;
/// The window the reported speed is averaged over.
const SPEED_WINDOW: Duration = Duration::from_secs(3);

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
        info!("Job {} ended {}", job.id, state);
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
    use crate::job::tests::test_spec;
    use crate::store::Store;
    use cpv_proto::JobId;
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
}
