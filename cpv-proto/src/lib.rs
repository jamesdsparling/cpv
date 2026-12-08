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
//! Paths are carried as JSON strings, so a path that is not valid UTF-8 cannot be sent.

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
