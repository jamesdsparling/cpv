//! Job identity, options, states and the per-job summary (`list` replies and `job.json`).

use std::fmt;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use serde::{Deserialize, Serialize};

/// A job id, `YYYYMMDD-NNNN` (at least four digits after the dash): readable and sortable.
///
/// Only ids of that shape decode, so an id from a client is safe to use as a directory name.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct JobId(String);

impl JobId {
    /// The id of the `n`th job on the day `yyyymmdd` (for example `20261208`).
    pub fn new(yyyymmdd: u32, n: u32) -> Self {
        JobId(format!("{yyyymmdd:08}-{n:04}"))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The date part, `YYYYMMDD`.
    pub fn date(&self) -> &str {
        &self.0[..8]
    }

    /// The sequence number within the day.
    pub fn number(&self) -> u32 {
        self.0[9..].parse().expect("validated on construction")
    }
}

/// The id is not of the form `YYYYMMDD-NNNN`.
#[derive(Debug, PartialEq, thiserror::Error)]
#[error("invalid job id {0:?}: expected YYYYMMDD-NNNN")]
pub struct InvalidJobId(pub String);

impl FromStr for JobId {
    type Err = InvalidJobId;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let b = s.as_bytes();
        let digits = |r: &[u8]| !r.is_empty() && r.iter().all(u8::is_ascii_digit);
        let ok = b.len() >= 13
            && b.len() <= 18
            && digits(&b[..8])
            && b[8] == b'-'
            && digits(&b[9..]);
        if ok {
            Ok(JobId(s.to_owned()))
        } else {
            Err(InvalidJobId(s.to_owned()))
        }
    }
}

impl TryFrom<String> for JobId {
    type Error = InvalidJobId;

    fn try_from(s: String) -> Result<Self, Self::Error> {
        s.parse()
    }
}

impl From<JobId> for String {
    fn from(id: JobId) -> String {
        id.0
    }
}

impl fmt::Display for JobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Copy, or move (copy then delete the sources, or rename on the same device).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    #[default]
    Copy,
    Move,
}

/// What to do when a destination file already exists.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Conflict {
    /// Leave the existing file and log a `skipped` event (the default; non-destructive).
    #[default]
    Skip,
    /// Skip only when size and mtime match the source; otherwise overwrite. Used when resuming
    /// an interrupted job.
    SkipIdentical,
    Overwrite,
    /// Rename the existing file out of the way first.
    Backup,
    /// Stop the job at the first existing file.
    Abort,
}

/// Whether to reflink, as `xcp --reflink`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Reflink {
    #[default]
    Auto,
    Always,
    Never,
}

/// The libxcp copy driver, as `xcp --driver`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Driver {
    #[default]
    ParFile,
    ParBlock,
}

/// How a move checks each copied file before deleting its source (move jobs only).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Verify {
    /// The copy has the source's type and size (the same link text for a symlink).
    #[default]
    Size,
    /// As `size`, and both files are read again and compared byte for byte.
    Contents,
}

impl Verify {
    fn is_default(&self) -> bool {
        *self == Verify::default()
    }
}

/// Copy options of a job. Missing fields take their defaults.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Options {
    pub conflict: Conflict,
    pub reflink: Reflink,
    pub fsync: bool,
    pub driver: Driver,
    /// Left out when it is the default, so copy jobs read as before.
    #[serde(skip_serializing_if = "Verify::is_default")]
    pub verify: Verify,
}

/// What a job does: the body of a `start` request, repeated in the job's first event and in
/// its summary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobSpec {
    #[serde(default)]
    pub mode: Mode,
    #[serde(with = "crate::wire_path::vec")]
    pub sources: Vec<PathBuf>,
    #[serde(with = "crate::wire_path")]
    pub dest: PathBuf,
    #[serde(default)]
    pub options: Options,
    /// Who started the job, for display (`"nautilus"`, `"cli"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
}

impl JobSpec {
    /// Checks what the daemon must refuse: no sources, a relative path (the daemon's working
    /// directory is not the client's, so clients send absolute, canonicalised paths), or a
    /// `verify` other than the default on a copy job (only a move verifies).
    pub fn validate(&self) -> Result<(), String> {
        if self.sources.is_empty() {
            return Err("no sources given".into());
        }
        let relative = |p: &Path| !p.is_absolute();
        if let Some(p) = self.sources.iter().map(PathBuf::as_path).find(|p| relative(p)) {
            return Err(format!("source path is not absolute: {}", p.display()));
        }
        if relative(&self.dest) {
            return Err(format!("destination path is not absolute: {}", self.dest.display()));
        }
        if self.mode == Mode::Copy && !self.options.verify.is_default() {
            return Err("verify applies to move jobs only".into());
        }
        Ok(())
    }
}

/// Where a job is in its lifecycle.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JobState {
    Queued,
    Scanning,
    Running,
    Paused,
    Completed,
    Failed,
    Cancelled,
    /// Was running or paused when the daemon stopped or crashed.
    Interrupted,
}

impl JobState {
    /// The job will not change state again without a `resume` (only `interrupted` can be
    /// resumed).
    pub fn is_ended(self) -> bool {
        matches!(
            self,
            JobState::Completed | JobState::Failed | JobState::Cancelled | JobState::Interrupted
        )
    }

    /// The state's name on the wire (its serde name), also the one shown to people.
    pub fn as_str(self) -> &'static str {
        match self {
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
}

impl fmt::Display for JobState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.as_str())
    }
}

/// One job as `list` reports it and as `job.json` stores it.
///
/// Totals are `None` until the scan has found them; speed and ETA are `None` when the job is
/// not moving bytes. Times are RFC 3339 UTC strings (`2026-12-08T14:03:11Z`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JobSummary {
    pub id: JobId,
    #[serde(flatten)]
    pub spec: JobSpec,
    pub state: JobState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files_total: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes_total: Option<u64>,
    #[serde(default)]
    pub files_done: u64,
    #[serde(default)]
    pub bytes_done: u64,
    #[serde(default)]
    pub skipped: u64,
    #[serde(default)]
    pub errors: u64,
    /// Bytes per second.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speed: Option<u64>,
    /// Seconds left.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta: Option<u64>,
    pub created: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn job_state_names_match_serde() {
        use JobState::*;
        for state in [Queued, Scanning, Running, Paused, Completed, Failed, Cancelled, Interrupted] {
            assert_eq!(serde_json::to_string(&state).unwrap(), format!("\"{}\"", state.as_str()));
            assert_eq!(state.to_string(), state.as_str());
            assert_eq!(format!("{state:<12}|"), format!("{:<12}|", state.as_str()));
        }
    }

    #[test]
    fn job_id_format_and_parts() {
        let id = JobId::new(20261208, 7);
        assert_eq!(id.as_str(), "20261208-0007");
        assert_eq!(id.date(), "20261208");
        assert_eq!(id.number(), 7);
        assert_eq!(JobId::new(20261208, 12345).as_str(), "20261208-12345");
        assert!(JobId::new(20261208, 9) < JobId::new(20261208, 10));
    }

    #[test]
    fn job_id_rejects_other_shapes() {
        for bad in ["", "20261208", "20261208-", "20261208-007", "2026120-0007", "20261208_0007",
                    "../../etc", "20261208-0007/..", "20261208-00a7", "20261208-12345678901"] {
            assert!(bad.parse::<JobId>().is_err(), "{bad:?} accepted");
            assert!(serde_json::from_str::<JobId>(&format!("{bad:?}")).is_err());
        }
    }

    #[test]
    fn spec_validate() {
        let spec = |s: &str, d: &str| JobSpec {
            mode: Mode::Copy,
            sources: vec![s.into()],
            dest: d.into(),
            options: Options::default(),
            origin: None,
        };
        assert!(spec("/a", "/b").validate().is_ok());
        assert!(spec("a", "/b").validate().unwrap_err().contains("source"));
        assert!(spec("/a", "b").validate().unwrap_err().contains("destination"));
        let mut empty = spec("/a", "/b");
        empty.sources.clear();
        assert!(empty.validate().is_err());
        let mut verified = spec("/a", "/b");
        verified.options.verify = Verify::Contents;
        assert!(verified.validate().unwrap_err().contains("verify"));
        verified.mode = Mode::Move;
        assert!(verified.validate().is_ok());
    }

    #[test]
    fn options_default_when_missing() {
        let o: Options = serde_json::from_str(r#"{"conflict":"skip-identical"}"#).unwrap();
        assert_eq!(o, Options { conflict: Conflict::SkipIdentical, ..Options::default() });
        assert_eq!(Options::default().conflict, Conflict::Skip);
    }
}
