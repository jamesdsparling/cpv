//! `cpvd`, the cpv copy daemon (`design/daemon.md`, section 2).
//!
//! The daemon owns copy jobs so they outlive the program that started them. Clients (`cpv`,
//! the Nautilus extension) talk to it over a unix socket in the protocol of [`cpv_proto`]:
//! they start jobs, list them, pause, resume, cancel and forget them, and subscribe to a job's
//! events (its whole history, then live) to draw its progress.
//!
//! - [`server`]: the socket and the connections.
//! - [`daemon`]: the job manager and the queue per destination device.
//! - [`job`]: one job's summary, history and subscribers.
//! - [`run`]: running a job on libxcp.
//! - [`store`]: the state directory (`~/.cache/cpv`).

pub mod daemon;
pub mod job;
pub mod run;
pub mod server;
pub mod store;
pub mod time;

pub use daemon::{Daemon, DaemonConfig};
