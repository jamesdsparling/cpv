//! Requests (client to daemon) and replies (daemon to client).

use serde::{Deserialize, Serialize};

use crate::job::{JobId, JobSpec, JobSummary};
use crate::{Event, ProtoError, VERSION, Versioned};

/// A client request. `req` is chosen by the client and echoed in the [`Reply`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Request {
    pub v: u32,
    pub req: u64,
    #[serde(flatten)]
    pub op: Op,
}

impl Request {
    pub fn new(req: u64, op: Op) -> Self {
        Request { v: VERSION, req, op }
    }
}

impl Versioned for Request {
    fn version(&self) -> u32 {
        self.v
    }
}

/// What a request asks for, tagged by `op`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Op {
    /// Queue a job; the reply carries its id.
    Start(JobSpec),
    /// Summaries of jobs: running and queued ones, or all with history when `all`.
    List {
        #[serde(default)]
        all: bool,
    },
    /// Stream the job's events from `from_seq` (0 = all history), then live until the job ends
    /// or the client disconnects.
    Subscribe {
        job: JobId,
        #[serde(default)]
        from_seq: u64,
    },
    Pause { job: JobId },
    Resume { job: JobId },
    Cancel { job: JobId },
    /// Drop a finished job's history.
    Forget { job: JobId },
}

/// The daemon's answer to one request.
///
/// `{"v":1,"req":1,"ok":true,"job":"20261208-0007"}` or
/// `{"v":1,"req":1,"ok":false,"error":"..."}`. A `list` reply carries `jobs`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Reply {
    pub v: u32,
    /// The request's id; `None` when the request was too malformed to have one.
    pub req: Option<u64>,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<JobId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jobs: Option<Vec<JobSummary>>,
}

impl Reply {
    /// Success with nothing to return (`pause`, `resume`, `cancel`, `forget`, `subscribe`).
    pub fn ok(req: u64) -> Self {
        Reply { v: VERSION, req: Some(req), ok: true, error: None, job: None, jobs: None }
    }

    /// Success of `start`, with the new job's id.
    pub fn started(req: u64, job: JobId) -> Self {
        Reply { job: Some(job), ..Reply::ok(req) }
    }

    /// Success of `list`.
    pub fn jobs(req: u64, jobs: Vec<JobSummary>) -> Self {
        Reply { jobs: Some(jobs), ..Reply::ok(req) }
    }

    /// Failure. `req` is `None` only when the request line had no readable id.
    pub fn err(req: Option<u64>, error: impl Into<String>) -> Self {
        Reply { v: VERSION, req, ok: false, error: Some(error.into()), job: None, jobs: None }
    }

    /// `Err` with the daemon's message for a failure reply, the reply itself otherwise.
    pub fn into_result(self) -> Result<Reply, String> {
        if self.ok {
            Ok(self)
        } else {
            Err(self.error.unwrap_or_else(|| "request failed".into()))
        }
    }
}

impl Versioned for Reply {
    fn version(&self) -> u32 {
        self.v
    }
}

/// A line a client reads from the daemon: a reply, or (after `subscribe`) an event.
#[derive(Clone, Debug, PartialEq)]
pub enum Incoming {
    Reply(Reply),
    Event(Event),
}

impl Incoming {
    /// Decodes a line from the daemon; lines with an `ev` field are events.
    pub fn decode(line: &str) -> Result<Incoming, ProtoError> {
        #[derive(Deserialize)]
        struct Probe {
            #[serde(default)]
            ev: Option<serde::de::IgnoredAny>,
        }
        let is_event = serde_json::from_str::<Probe>(line).map(|p| p.ev.is_some()).unwrap_or(false);
        if is_event {
            crate::decode(line).map(Incoming::Event)
        } else {
            crate::decode(line).map(Incoming::Reply)
        }
    }
}
