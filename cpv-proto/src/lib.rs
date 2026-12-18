//! Wire protocol and job history format shared by `cpvd` and its clients.
//!
//! Every message is one line of JSON carrying `"v": 1` ([`VERSION`]). Clients send a
//! [`Request`]; the daemon answers each with a [`Reply`] echoing the request's `req` id, and a
//! `subscribe` request is followed by a stream of [`Event`]s. The same events, one per line, are
//! the on-disk history of a job ([`history`]).
//!
//! Compatibility rules (see `design/daemon.md`, "Wire protocol"):
//!
//! - A line whose `v` is higher than [`VERSION`] is refused with [`ProtoError::Version`], so the
//!   reader can say so and stop.
//! - Unknown fields are ignored, and unknown event kinds decode to [`EventKind::Unknown`], which
//!   clients skip. Renaming or removing a field bumps the version.
//!
//! Paths are carried as JSON strings when they are valid UTF-8, else as `{"bytes":[...]}` with
//! their raw bytes ([`wire_path`]).

pub mod event;
pub mod history;
pub mod job;
pub mod wire;

pub use event::{Event, EventKind};
pub use job::{Conflict, Driver, JobId, JobSpec, JobState, JobSummary, Mode, Options, Reflink};
pub use wire::{Incoming, Op, Reply, Request};

use serde::Deserialize;
use serde::de::DeserializeOwned;

/// The protocol version this crate speaks and writes.
pub const VERSION: u32 = 1;

/// Errors from decoding or encoding a protocol line or reading a history file.
#[derive(Debug, thiserror::Error)]
pub enum ProtoError {
    /// The line was written by a newer protocol version than this crate understands.
    #[error("protocol version {found} is newer than the supported version {VERSION}")]
    Version { found: u32 },
    /// The line is not valid JSON for the expected message, or has no `v` field.
    #[error("malformed message: {0}")]
    Json(#[from] serde_json::Error),
    /// Reading or writing a history file failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// The fields every message starts with. Used to check the version before (or after failing)
/// a full decode, and to find the `req` id of a request that could not be decoded.
#[derive(Deserialize)]
struct Envelope {
    v: u32,
    #[serde(default)]
    req: Option<u64>,
}

/// A message type that carries the protocol version in a `v` field.
pub trait Versioned {
    fn version(&self) -> u32;
}

/// Decodes one line (with or without its trailing newline) into a message, refusing newer
/// protocol versions.
pub fn decode<T: DeserializeOwned + Versioned>(line: &str) -> Result<T, ProtoError> {
    decode_slice(line.as_bytes())
}

/// [`decode`] for raw bytes, such as a line read from a file. Invalid UTF-8 is a
/// [`ProtoError::Json`] error.
pub fn decode_slice<T: DeserializeOwned + Versioned>(line: &[u8]) -> Result<T, ProtoError> {
    match serde_json::from_slice::<T>(line) {
        Ok(msg) if msg.version() > VERSION => Err(ProtoError::Version { found: msg.version() }),
        Ok(msg) => Ok(msg),
        Err(e) => match serde_json::from_slice::<Envelope>(line) {
            // A newer version may have changed the shape; report the version, not the shape.
            Ok(env) if env.v > VERSION => Err(ProtoError::Version { found: env.v }),
            _ => Err(ProtoError::Json(e)),
        },
    }
}

/// Encodes a message as one line of JSON, without the trailing newline.
pub fn encode<T: serde::Serialize>(msg: &T) -> Result<String, ProtoError> {
    Ok(serde_json::to_string(msg)?)
}

/// The `req` id of a request line, if it has one, even when the request itself cannot be
/// decoded (an unknown `op`, a bad field). Lets the daemon address its error reply.
pub fn peek_req(line: &str) -> Option<u64> {
    serde_json::from_str::<Envelope>(line).ok().and_then(|e| e.req)
}

/// Serde helpers for paths on the wire: a JSON string when the path is valid UTF-8, else
/// `{"bytes":[...]}` holding its raw bytes, so a file name in another encoding (Latin-1 in an old
/// music library) survives the round trip. Readers accept both forms. Use with
/// `#[serde(with = "wire_path")]`, or the [`option`](wire_path::option) and
/// [`vec`](wire_path::vec) variants.
pub mod wire_path {
    use std::borrow::Cow;
    use std::ffi::OsString;
    use std::path::{Path, PathBuf};

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Repr {
        Str(String),
        Bytes { bytes: Vec<u8> },
    }

    #[derive(Serialize)]
    struct Bytes<'a> {
        bytes: &'a [u8],
    }

    pub fn serialize<S: Serializer>(path: &Path, s: S) -> Result<S::Ok, S::Error> {
        match path.to_str() {
            Some(text) => s.serialize_str(text),
            None => Bytes { bytes: &to_bytes(path) }.serialize(s),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<PathBuf, D::Error> {
        Ok(match Repr::deserialize(d)? {
            Repr::Str(text) => PathBuf::from(text),
            Repr::Bytes { bytes } => PathBuf::from(from_bytes(bytes)),
        })
    }

    #[cfg(unix)]
    fn to_bytes(path: &Path) -> Cow<'_, [u8]> {
        use std::os::unix::ffi::OsStrExt;
        Cow::Borrowed(path.as_os_str().as_bytes())
    }

    #[cfg(not(unix))]
    fn to_bytes(path: &Path) -> Cow<'_, [u8]> {
        Cow::Owned(path.to_string_lossy().into_owned().into_bytes())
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

    /// A path that (de)serialises in the wire form, for the container variants.
    struct Wire<P>(P);

    impl<P: AsRef<Path>> Serialize for Wire<P> {
        fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            serialize(self.0.as_ref(), s)
        }
    }

    impl<'de> Deserialize<'de> for Wire<PathBuf> {
        fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
            deserialize(d).map(Wire)
        }
    }

    /// The wire form for an optional path.
    pub mod option {
        use std::path::PathBuf;

        use serde::{Deserialize, Deserializer, Serialize, Serializer};

        use super::Wire;

        pub fn serialize<S: Serializer>(path: &Option<PathBuf>, s: S) -> Result<S::Ok, S::Error> {
            path.as_ref().map(Wire).serialize(s)
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<PathBuf>, D::Error> {
            Ok(Option::<Wire<PathBuf>>::deserialize(d)?.map(|w| w.0))
        }
    }

    /// The wire form for a list of paths.
    pub mod vec {
        use std::path::PathBuf;

        use serde::{Deserialize, Deserializer, Serializer};

        use super::Wire;

        pub fn serialize<S: Serializer>(paths: &[PathBuf], s: S) -> Result<S::Ok, S::Error> {
            s.collect_seq(paths.iter().map(Wire))
        }

        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<PathBuf>, D::Error> {
            Ok(Vec::<Wire<PathBuf>>::deserialize(d)?.into_iter().map(|w| w.0).collect())
        }
    }
}
