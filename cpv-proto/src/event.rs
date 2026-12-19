//! Job events: the `subscribe` stream and, one per line, the on-disk history.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::job::{JobId, JobSpec, JobState};
use crate::{VERSION, Versioned, wire_path};

/// One event of a job, numbered by `seq` and timed by `t`, the milliseconds since the job
/// started, so a replay draws the graph exactly as it was drawn live.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub v: u32,
    pub seq: u64,
    pub t: u64,
    #[serde(flatten)]
    pub kind: EventKind,
}

impl Event {
    pub fn new(seq: u64, t: u64, kind: EventKind) -> Self {
        Event { v: VERSION, seq, t, kind }
    }
}

impl Versioned for Event {
    fn version(&self) -> u32 {
        self.v
    }
}

/// What happened, tagged by `ev`.
///
/// New kinds may be added within version 1; an older reader decodes them as
/// [`EventKind::Unknown`] and should skip them.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "ev", rename_all = "snake_case")]
pub enum EventKind {
    /// The first event of every job: what it does and when it was created (RFC 3339 UTC).
    Job {
        id: JobId,
        #[serde(flatten)]
        spec: JobSpec,
        created: String,
    },
    State { state: JobState },
    FileStart {
        #[serde(with = "wire_path")]
        path: PathBuf,
        size: u64,
    },
    /// Cumulative bytes copied and bytes known so far, written every 50 ms while bytes move.
    /// Cumulative, so a client joining mid-stream needs no earlier `progress`.
    Progress { bytes: u64, total: u64, files_done: u64 },
    ScanDone { files: u64, bytes: u64 },
    FileEnd {
        #[serde(with = "wire_path")]
        path: PathBuf,
        size: u64,
        elapsed_ms: u64,
    },
    /// A file left alone by the conflict policy (`reason`: for example `exists`, `identical`).
    Skipped {
        #[serde(with = "wire_path")]
        path: PathBuf,
        reason: String,
    },
    /// An error. `path` is the source file it concerns, absent for one not tied to a file
    /// (the tree walk, the job's start). The job goes on after a file's error and ends
    /// `completed`, with `errors` in its summary, unless the error stopped it: then it ends
    /// `failed`.
    Error {
        #[serde(default, skip_serializing_if = "Option::is_none", with = "wire_path::option")]
        path: Option<PathBuf>,
        msg: String,
    },
    /// An event kind this version does not know.
    #[serde(other)]
    Unknown,
}
