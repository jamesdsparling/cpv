//! Job events: the `subscribe` stream and, one per line, the on-disk history.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::job::{JobId, JobSpec, JobState};
use crate::{VERSION, Versioned};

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
    /// A per-file error (the job goes on), or with no path one that stopped the job.
    Error {
        #[serde(default, skip_serializing_if = "Option::is_none", with = "wire_path::option")]
        path: Option<PathBuf>,
        msg: String,
    },
    /// An event kind this version does not know.
    #[serde(other)]
    Unknown,
}

/// A path on the wire: a JSON string when it is valid UTF-8, else `{"bytes":[...]}` holding its
/// raw bytes, so a file name in another encoding (Latin-1 in an old music library) survives the
/// round trip. Readers accept both forms.
pub mod wire_path {
    use std::ffi::OsString;
    use std::path::{Path, PathBuf};

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Serialize, Deserialize)]
    #[serde(untagged)]
    enum Repr<'a> {
        Str(std::borrow::Cow<'a, str>),
        Bytes { bytes: Vec<u8> },
    }

    pub fn serialize<S: Serializer>(path: &Path, s: S) -> Result<S::Ok, S::Error> {
        match path.to_str() {
            Some(text) => s.serialize_str(text),
            None => Repr::Bytes { bytes: to_bytes(path) }.serialize(s),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<PathBuf, D::Error> {
        Ok(match Repr::deserialize(d)? {
            Repr::Str(text) => PathBuf::from(text.into_owned()),
            Repr::Bytes { bytes } => PathBuf::from(from_bytes(bytes)),
        })
    }

    #[cfg(unix)]
    fn to_bytes(path: &Path) -> Vec<u8> {
        use std::os::unix::ffi::OsStrExt;
        path.as_os_str().as_bytes().to_vec()
    }

    #[cfg(not(unix))]
    fn to_bytes(path: &Path) -> Vec<u8> {
        path.to_string_lossy().into_owned().into_bytes()
    }

    #[cfg(unix)]
    fn from_bytes(bytes: Vec<u8>) -> OsString {
        use std::os::unix::ffi::OsStringExt;
        OsString::from_vec(bytes)
    }

    #[cfg(not(unix))]
    fn from_bytes(bytes: Vec<u8>) -> OsString {
        OsString::from(String::from_utf8_lossy(&bytes).into_owned())
    }

    /// The same for an optional path.
    pub mod option {
        use std::path::{Path, PathBuf};

        use serde::{Deserialize, Deserializer, Serializer};

        pub fn serialize<S: Serializer>(path: &Option<PathBuf>, s: S) -> Result<S::Ok, S::Error> {
            match path {
                Some(p) => s.serialize_some(&Wrap(p)),
                None => s.serialize_none(),
            }
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<PathBuf>, D::Error> {
            Ok(Option::<Owned>::deserialize(d)?.map(|o| o.0))
        }

        struct Wrap<'a>(&'a Path);

        impl serde::Serialize for Wrap<'_> {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                super::serialize(self.0, s)
            }
        }

        struct Owned(PathBuf);

        impl<'de> Deserialize<'de> for Owned {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                super::deserialize(d).map(Owned)
            }
        }
    }
}
