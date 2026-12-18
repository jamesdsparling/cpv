//! The job manager: the jobs, the queue per destination device, and what each request does.
//!
//! Lifecycle (`design/daemon.md`, "Job lifecycle"):
//!
//! ```text
//! queued -> running -> completed | failed | cancelled
//!            |  ^
//!            v  |
//!           paused
//! running/paused at daemon stop or crash -> interrupted -> (resume) queued
//! ```
//!
//! One job runs at a time per destination device; the others wait in `queued`, in the order
//! they were started. A paused job keeps its device. Jobs to different devices run at once.
//!
//! Locks: the daemon's lock may be held while taking a job's lock, never the other way round.

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use cpv_proto::{JobId, JobSpec, JobState, JobSummary};
use log::{error, info, warn};

use crate::job::{self, Job, Subscription, state_name};
use crate::store::Store;
use crate::time;

#[derive(Clone, Debug)]
pub struct DaemonConfig {
    /// `~/.cache/cpv` by default.
    pub state_dir: PathBuf,
    /// Ended jobs older than this are removed with their history; `None` keeps them.
    pub max_age: Option<Duration>,
    /// Start every job paused (for tests: makes a running job wait for `resume`).
    pub start_paused: bool,
}

pub struct Daemon {
    cfg: DaemonConfig,
    store: Store,
    st: Mutex<State>,
}

#[derive(Default)]
struct State {
    jobs: BTreeMap<JobId, Arc<Job>>,
    /// Queued jobs in start order.
    queue: Vec<JobId>,
    /// The job holding each destination device.
    busy: HashMap<u64, JobId>,
    /// The newest id handed out, so ids of forgotten jobs are not reused while running.
    last_id: Option<JobId>,
}

impl Daemon {
    /// Loads the state directory: queued jobs are queued again, jobs that were running or
    /// paused become `interrupted`, ended jobs past the age limit are removed. Then starts
    /// what can run.
    pub fn open(cfg: DaemonConfig) -> io::Result<Arc<Daemon>> {
        let store = Store::open(&cfg.state_dir)?;
        let mut st = State::default();
        for summary in store.load_jobs()? {
            let id = summary.id.clone();
            let state = summary.state;
            let job = Job::load(&store, summary.clone(), device_of(&summary.spec.dest));
            match state {
                JobState::Running | JobState::Scanning | JobState::Paused => {
                    info!("Job {id} was {} when the daemon stopped: interrupted", state_name(state));
                    if let Err(e) = job.mark_interrupted() {
                        error!("Job {id}: cannot record the interruption: {e}");
                    }
                }
                JobState::Queued => {
                    if let Err(e) = job.reopen() {
                        error!("Job {id}: cannot open its history, not queued: {e}");
                        continue;
                    }
                }
                _ => {}
            }
            st.jobs.insert(id, job);
        }
        st.last_id = st.jobs.keys().next_back().cloned();

        let queued = |id: &JobId, st: &State| {
            st.jobs.get(id).is_some_and(|j| j.state() == JobState::Queued)
        };
        let mut queue: Vec<JobId> = Vec::new();
        for id in store.read_queue() {
            if queued(&id, &st) && !queue.contains(&id) {
                queue.push(id);
            }
        }
        for id in st.jobs.keys() {
            if queued(id, &st) && !queue.contains(id) {
                queue.push(id.clone());
            }
        }
        st.queue = queue;

        let daemon = Arc::new(Daemon { cfg, store, st: Mutex::new(st) });
        {
            let mut st = daemon.lock();
            daemon.prune(&mut st);
            daemon.schedule(&mut st);
        }
        Ok(daemon)
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.st.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn job(st: &State, id: &JobId) -> Result<Arc<Job>, String> {
        st.jobs.get(id).cloned().ok_or_else(|| format!("no job {id}"))
    }

    /// `start`: checks the request and queues the job.
    pub fn start(self: &Arc<Self>, spec: JobSpec) -> Result<JobId, String> {
        spec.validate()?;
        for src in &spec.sources {
            src.symlink_metadata()
                .map_err(|e| format!("cannot read source {}: {e}", src.display()))?;
        }
        let config = job::xcp_config(&spec.options)?;
        // A move is refused onto or into its source as a copy is.
        for src in &spec.sources {
            libxcp::check_source_target(src, &spec.dest, &config).map_err(|e| e.to_string())?;
        }
        // As the xcp CLI: libxcp would put the first source at `dest` and the rest inside it.
        if spec.sources.len() > 1 && !spec.dest.is_dir() {
            return Err("Multiple sources and destination is not a directory.".into());
        }
        let dev = device_of(&spec.dest);

        let mut st = self.lock();
        let today = time::yyyymmdd(time::now_secs());
        let mut n = st
            .jobs
            .keys()
            .chain(st.last_id.as_ref())
            .filter(|id| id.date() == format!("{today:08}"))
            .map(JobId::number)
            .max()
            .unwrap_or(0);
        let job = loop {
            n += 1;
            let id = JobId::new(today, n);
            match Job::create(&self.store, id, spec.clone(), dev) {
                Ok(job) => break job,
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(format!("cannot create the job: {e}")),
            }
        };
        let id = job.id.clone();
        info!("Job {id} queued: {:?} -> {:?}", spec.sources, spec.dest);
        st.last_id = Some(id.clone());
        st.jobs.insert(id.clone(), job);
        st.queue.push(id.clone());
        self.schedule(&mut st);
        self.save_queue(&st);
        Ok(id)
    }

    /// `list`: jobs that have not ended or were interrupted (they wait for a resume or a
    /// cancel), or all of them.
    pub fn list(&self, all: bool) -> Vec<JobSummary> {
        let st = self.lock();
        st.jobs
            .values()
            .map(|j| j.summary())
            .filter(|s| all || !s.state.is_ended() || s.state == JobState::Interrupted)
            .collect()
    }

    pub fn pause(&self, id: &JobId) -> Result<(), String> {
        let job = Self::job(&self.lock(), id)?;
        job.pause()
    }

    /// `resume`: a paused job goes on; an interrupted one is queued again.
    pub fn resume(self: &Arc<Self>, id: &JobId) -> Result<(), String> {
        let mut st = self.lock();
        let job = Self::job(&st, id)?;
        if job.state() == JobState::Interrupted {
            job.requeue_interrupted().map_err(|e| format!("cannot reopen job {id}: {e}"))?;
            info!("Job {id} queued again after an interruption");
            st.queue.push(id.clone());
            self.schedule(&mut st);
            self.save_queue(&st);
            Ok(())
        } else {
            job.resume_paused()
        }
    }

    /// `cancel`: a queued or interrupted job ends at once; a running or paused one stops at
    /// its next block and ends when its workers have cleaned up.
    pub fn cancel(self: &Arc<Self>, id: &JobId) -> Result<(), String> {
        let mut st = self.lock();
        let job = Self::job(&st, id)?;
        match job.state() {
            JobState::Queued => {
                st.queue.retain(|q| q != id);
                self.save_queue(&st);
                job.finish(JobState::Cancelled);
                Ok(())
            }
            JobState::Interrupted => {
                job.finish(JobState::Cancelled);
                Ok(())
            }
            JobState::Running | JobState::Scanning | JobState::Paused => job.cancel_run(),
            s => Err(format!("job {id} has already ended ({})", state_name(s))),
        }
    }

    /// `forget`: removes an ended job and its history.
    pub fn forget(&self, id: &JobId) -> Result<(), String> {
        let mut st = self.lock();
        let job = Self::job(&st, id)?;
        let state = job.state();
        if !state.is_ended() {
            return Err(format!("job {id} is {}; only ended jobs can be forgotten", state_name(state)));
        }
        st.jobs.remove(id);
        self.store.remove_job(id).map_err(|e| format!("cannot remove job {id}: {e}"))
    }

    pub fn subscribe(&self, id: &JobId) -> Result<Subscription, String> {
        let job = Self::job(&self.lock(), id)?;
        job.subscribe().map_err(|e| format!("cannot read the history of job {id}: {e}"))
    }

    /// Starts every queued job whose device is free, in queue order.
    fn schedule(self: &Arc<Self>, st: &mut State) {
        let mut i = 0;
        let mut changed = false;
        while i < st.queue.len() {
            let Some(job) = st.jobs.get(&st.queue[i]).cloned() else {
                st.queue.remove(i);
                changed = true;
                continue;
            };
            if st.busy.contains_key(&job.dev) {
                i += 1;
                continue;
            }
            st.queue.remove(i);
            changed = true;
            st.busy.insert(job.dev, job.id.clone());
            let (me, id, dev) = (Arc::clone(self), job.id.clone(), job.dev);
            let job_id = job.id.clone();
            if let Err(e) = job::run(job, self.cfg.start_paused, move || me.job_ended(&id, dev)) {
                // The job has been recorded as failed; free its device for the next one.
                error!("Job {job_id}: cannot start: {e}");
                st.busy.remove(&dev);
            }
        }
        if changed {
            self.save_queue(st);
        }
    }

    fn job_ended(self: &Arc<Self>, id: &JobId, dev: u64) {
        let mut st = self.lock();
        if st.busy.get(&dev) == Some(id) {
            st.busy.remove(&dev);
        }
        self.prune(&mut st);
        self.schedule(&mut st);
    }

    fn save_queue(&self, st: &State) {
        if let Err(e) = self.store.write_queue(&st.queue) {
            error!("Cannot write the queue: {e}");
        }
    }

    /// Removes completed, failed and cancelled jobs past the age limit. Interrupted jobs stay
    /// until resumed, cancelled or forgotten.
    fn prune(&self, st: &mut State) {
        let Some(max_age) = self.cfg.max_age else { return };
        let old: Vec<JobId> = st
            .jobs
            .values()
            .filter(|j| {
                matches!(j.state(), JobState::Completed | JobState::Failed | JobState::Cancelled)
                    && self.store.summary_age(&j.id).is_ok_and(|age| age > max_age)
            })
            .map(|j| j.id.clone())
            .collect();
        for id in old {
            info!("Removing job {id}: ended more than {} days ago", max_age.as_secs() / 86_400);
            st.jobs.remove(&id);
            if let Err(e) = self.store.remove_job(&id) {
                warn!("Cannot remove job {id}: {e}");
            }
        }
    }
}

/// The device a destination is on: that of the path, or of its nearest existing ancestor.
pub fn device_of(path: &Path) -> u64 {
    path.ancestors().find_map(|p| p.metadata().ok()).map_or(0, |m| m.dev())
}
