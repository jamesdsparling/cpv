//! The daemon's state on disk (`design/daemon.md`, "State on disk"):
//!
//! ```text
//! <state dir>/                      default ~/.cache/cpv
//!   jobs/<id>/events.jsonl[.gz]     history (cpv_proto::history)
//!   jobs/<id>/job.json              current summary, rewritten on each state change
//!   jobs/<id>/target.json           where the target goes, fixed when the first run starts
//!   queue.json                      ordered list of queued job ids
//! ```
//!
//! `job.json` and `queue.json` are replaced atomically (written to a temporary file, synced,
//! then renamed), so a crash leaves the old or the new version, never a torn one.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use cpv_proto::history::HistoryReader;
use cpv_proto::{JobId, JobSummary};
use log::warn;
use serde::{Deserialize, Serialize};
use serde::de::DeserializeOwned;

pub const JOB_FILE: &str = "job.json";
pub const QUEUE_FILE: &str = "queue.json";
pub const TARGET_FILE: &str = "target.json";

/// Where a job's target goes, as decided when its first run started; a resumed run keeps it.
///
/// libxcp decides at run time whether a source goes inside `dest` (when `dest` is a
/// directory) or becomes `dest`. A first run that copies a directory to a new name creates
/// `dest`, so without this a resumed run would put the source inside it, one level too deep.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Target {
    /// `dest` was a directory: each source goes inside it.
    pub into_dest: bool,
}

/// Paths under the state directory.
#[derive(Clone, Debug)]
pub struct Store {
    root: PathBuf,
}

impl Store {
    /// Opens (creating if needed) the state directory.
    pub fn open(root: impl Into<PathBuf>) -> io::Result<Store> {
        let store = Store { root: root.into() };
        fs::create_dir_all(store.jobs_dir())?;
        Ok(store)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn jobs_dir(&self) -> PathBuf {
        self.root.join("jobs")
    }

    pub fn job_dir(&self, id: &JobId) -> PathBuf {
        self.jobs_dir().join(id.as_str())
    }

    /// Creates the directory of a new job. Fails with `AlreadyExists` if the id is taken.
    pub fn create_job_dir(&self, id: &JobId) -> io::Result<PathBuf> {
        let dir = self.job_dir(id);
        fs::create_dir(&dir)?;
        Ok(dir)
    }

    pub fn write_summary(&self, summary: &JobSummary) -> io::Result<()> {
        write_json_atomic(&self.job_dir(&summary.id).join(JOB_FILE), summary)
    }

    pub fn write_target(&self, id: &JobId, target: Target) -> io::Result<()> {
        write_json_atomic(&self.job_dir(id).join(TARGET_FILE), &target)
    }

    /// The job's recorded target; `None` for a job that has not started yet, or one started
    /// by a daemon that did not record it.
    pub fn read_target(&self, id: &JobId) -> io::Result<Option<Target>> {
        match read_json(&self.job_dir(id).join(TARGET_FILE)) {
            Ok(t) => Ok(Some(t)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub fn write_queue(&self, queue: &[JobId]) -> io::Result<()> {
        write_json_atomic(&self.root.join(QUEUE_FILE), &queue)
    }

    /// The saved queue order; empty if there is none or it cannot be read.
    pub fn read_queue(&self) -> Vec<JobId> {
        match read_json(&self.root.join(QUEUE_FILE)) {
            Ok(q) => q,
            Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(e) => {
                warn!("Ignoring unreadable {QUEUE_FILE}: {e}");
                Vec::new()
            }
        }
    }

    /// Every job with a readable `job.json`, in id order. Directories that are not job ids or
    /// have no readable summary are skipped with a warning.
    pub fn load_jobs(&self) -> io::Result<Vec<JobSummary>> {
        let mut jobs = Vec::new();
        for entry in fs::read_dir(self.jobs_dir())? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(id) = name.to_str().and_then(|n| n.parse::<JobId>().ok()) else {
                warn!("Ignoring {:?} in {:?}: not a job id", name, self.jobs_dir());
                continue;
            };
            match read_json::<JobSummary>(&entry.path().join(JOB_FILE)) {
                Ok(s) if s.id == id => jobs.push(s),
                Ok(s) => warn!("Ignoring job {id}: its {JOB_FILE} names job {}", s.id),
                Err(e) => warn!("Ignoring job {id}: cannot read {JOB_FILE}: {e}"),
            }
        }
        jobs.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(jobs)
    }

    /// How long ago the job's summary was last written (for an ended job: when it ended).
    pub fn summary_age(&self, id: &JobId) -> io::Result<Duration> {
        let mtime = fs::metadata(self.job_dir(id).join(JOB_FILE))?.modified()?;
        Ok(SystemTime::now().duration_since(mtime).unwrap_or_default())
    }

    pub fn remove_job(&self, id: &JobId) -> io::Result<()> {
        fs::remove_dir_all(self.job_dir(id))
    }
}

/// The sequence number the next event of a job takes and the time of its last event, read
/// from its history. A history that ends in a bad line counts up to the last good one.
pub fn history_tail(dir: &Path) -> io::Result<(u64, u64)> {
    let mut next_seq = 0;
    let mut last_t = 0;
    for ev in HistoryReader::open(dir)? {
        match ev {
            Ok(ev) => {
                next_seq = next_seq.max(ev.seq + 1);
                last_t = last_t.max(ev.t);
            }
            Err(e) => {
                warn!("History in {dir:?} has a bad line: {e}");
                break;
            }
        }
    }
    Ok((next_seq, last_t))
}

fn read_json<T: DeserializeOwned>(path: &Path) -> io::Result<T> {
    let bytes = fs::read(path)?;
    serde_json::from_slice(&bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
}

/// Writes `value` as JSON to `path` through a temporary file and a rename.
pub fn write_json_atomic<T: Serialize + ?Sized>(path: &Path, value: &T) -> io::Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let tmp = PathBuf::from(tmp);
    let mut file = File::create(&tmp)?;
    serde_json::to_writer_pretty(&mut file, value).map_err(io::Error::other)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    drop(file);
    fs::rename(&tmp, path)
}
