//! The unix socket: one thread per connection, one JSON line per request and reply.
//!
//! Only clients of the daemon's own uid are served (`SO_PEERCRED`); the socket itself is mode
//! 0600 in a 0700 directory. A `subscribe` streams the job's events on its connection until the
//! job ends (or the client goes away); the connection then takes requests again. A subscriber
//! that falls too far behind is dropped with an error reply naming the `from_seq` to subscribe
//! again with, and a client that stops reading altogether is disconnected after
//! [`WRITE_TIMEOUT`], so a stalled client never makes the daemon hold the job's events.

use std::fs::{self, DirBuilder};
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::os::fd::FromRawFd;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use cpv_proto::history::HistoryReader;
use cpv_proto::{Event, Op, ProtoError, Reply, Request};
use crossbeam_channel::RecvTimeoutError;
use log::{debug, error, info, warn};
use rustix::net::RecvFlags;

use crate::daemon::Daemon;

/// How long a write to a client may block before the connection is given up.
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// How often a subscription with no events (a paused job) checks that its client is still there.
const PEER_CHECK: Duration = Duration::from_secs(1);

/// First file descriptor passed by systemd socket activation.
const SD_LISTEN_FDS_START: i32 = 3;

/// The listening socket systemd passed (socket activation), if any.
pub fn activated_listener() -> Option<UnixListener> {
    let pid: u32 = std::env::var("LISTEN_PID").ok()?.parse().ok()?;
    let fds: u32 = std::env::var("LISTEN_FDS").ok()?.parse().ok()?;
    if pid != rustix::process::getpid().as_raw_nonzero().get() as u32 || fds < 1 {
        return None;
    }
    if fds > 1 {
        warn!("Socket activation passed {fds} sockets; using the first");
    }
    // SAFETY: systemd hands fd 3 to this process as a listening socket (checked by LISTEN_PID).
    Some(unsafe { UnixListener::from_raw_fd(SD_LISTEN_FDS_START) })
}

/// Binds the socket at `path`: its directory is created 0700 and the socket made 0600. A stale
/// socket file is replaced; a live one (another daemon answering) is an error.
pub fn bind(path: &Path) -> io::Result<UnixListener> {
    if let Some(dir) = path.parent() {
        DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
    }
    if path.exists() {
        if UnixStream::connect(path).is_ok() {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                format!("another daemon is listening on {}", path.display()),
            ));
        }
        fs::remove_file(path)?;
    }
    let listener = UnixListener::bind(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}

/// Accepts connections for ever.
pub fn serve(daemon: Arc<Daemon>, listener: UnixListener) {
    for conn in listener.incoming() {
        match conn {
            Ok(stream) => {
                let daemon = daemon.clone();
                let spawned = thread::Builder::new()
                    .name("conn".into())
                    .spawn(move || handle_conn(&daemon, stream));
                if let Err(e) = spawned {
                    error!("Cannot start a connection thread: {e}");
                }
            }
            Err(e) => warn!("Accept failed: {e}"),
        }
    }
}

fn same_user(stream: &UnixStream) -> bool {
    match rustix::net::sockopt::socket_peercred(stream) {
        Ok(cred) => cred.uid == rustix::process::getuid(),
        Err(e) => {
            warn!("Cannot read the peer's credentials: {e}");
            false
        }
    }
}

fn handle_conn(daemon: &Arc<Daemon>, stream: UnixStream) {
    if !same_user(&stream) {
        warn!("Refusing a connection from another user");
        return;
    }
    if let Err(e) = stream.set_write_timeout(Some(WRITE_TIMEOUT)) {
        warn!("Cannot set the connection's write timeout: {e}");
        return;
    }
    let (reader, probe) = match (stream.try_clone(), stream.try_clone()) {
        (Ok(r), Ok(p)) => (BufReader::new(r), p),
        (Err(e), _) | (_, Err(e)) => {
            warn!("Cannot clone the connection: {e}");
            return;
        }
    };
    let mut out = BufWriter::new(stream);
    if let Err(e) = conn_loop(daemon, reader, &mut out, &probe) {
        debug!("Connection ended: {e}");
    }
}

/// Handles a connection's requests one at a time, in order: a request sent after `subscribe` is
/// read only once that stream ended. The protocol promises this (design/daemon.md, wire protocol).
fn conn_loop(
    daemon: &Arc<Daemon>,
    reader: impl BufRead,
    out: &mut impl Write,
    probe: &UnixStream,
) -> io::Result<()> {
    for line in reader.lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let req = match cpv_proto::decode::<Request>(&line) {
            Ok(req) => req,
            Err(e) => {
                let msg = match e {
                    ProtoError::Version { .. } => e.to_string(),
                    _ => format!("bad request: {e}"),
                };
                send(out, &Reply::err(cpv_proto::peek_req(&line), msg))?;
                continue;
            }
        };
        let r = req.req;
        let reply = match req.op {
            Op::Start(spec) => daemon.start(spec).map(|id| Reply::started(r, id)),
            Op::List { all } => Ok(Reply::jobs(r, daemon.list(all))),
            Op::Pause { job } => daemon.pause(&job).map(|()| Reply::ok(r)),
            Op::Resume { job } => daemon.resume(&job).map(|()| Reply::ok(r)),
            Op::Cancel { job } => daemon.cancel(&job).map(|()| Reply::ok(r)),
            Op::Forget { job } => daemon.forget(&job).map(|()| Reply::ok(r)),
            Op::Subscribe { job, from_seq } => {
                match daemon.subscribe(&job) {
                    Ok(sub) => {
                        send(out, &Reply::ok(r))?;
                        stream_events(sub, r, from_seq, out, probe)?;
                        continue;
                    }
                    Err(e) => Err(e),
                }
            }
        };
        match &reply {
            Ok(_) => info!("Request {r}: ok"),
            Err(e) => info!("Request {r}: {e}"),
        }
        send(out, &reply.unwrap_or_else(|e| Reply::err(Some(r), e)))?;
    }
    Ok(())
}

/// Replays the history from `from_seq`, then forwards live events until the job ends. A
/// subscriber the job dropped as too slow gets an error reply for request `r` naming the
/// `from_seq` to subscribe again with; a client found gone ends the connection.
fn stream_events(
    sub: crate::job::Subscription,
    r: u64,
    from_seq: u64,
    out: &mut impl Write,
    probe: &UnixStream,
) -> io::Result<()> {
    let upto = sub.upto.unwrap_or(u64::MAX);
    for ev in HistoryReader::open(&sub.dir)? {
        match ev {
            Ok(ev) if ev.seq >= upto => break,
            Ok(ev) if ev.seq >= from_seq => send_event(out, &ev)?,
            Ok(_) => {}
            Err(e) => {
                warn!("Stopping the replay of {:?} at a bad line: {e}", sub.dir);
                break;
            }
        }
    }
    out.flush()?;
    let Some(live) = sub.live else { return Ok(()) };
    let mut next = from_seq.max(upto);
    loop {
        match live.rx.recv_timeout(PEER_CHECK) {
            Ok(ev) => {
                if ev.seq >= from_seq {
                    send_event(out, &ev)?;
                    out.flush()?;
                }
                next = next.max(ev.seq + 1);
            }
            Err(RecvTimeoutError::Timeout) => {
                if peer_gone(probe) {
                    return Err(io::Error::new(io::ErrorKind::BrokenPipe, "client went away"));
                }
            }
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
    if live.lagged() {
        info!("Request {r}: subscriber too slow, dropped before event {next}");
        let msg = format!("subscriber too slow: subscribe again with from_seq {next}");
        send(out, &Reply::err(Some(r), msg))?;
    }
    Ok(())
}

/// Whether the client closed its end: a peek that finds end of file (or a reset) rather than
/// data or nothing yet. Requests the client already sent stay queued for [`conn_loop`].
fn peer_gone(stream: &UnixStream) -> bool {
    let mut buf = [0u8; 1];
    match rustix::net::recv(stream, &mut buf[..], RecvFlags::PEEK | RecvFlags::DONTWAIT) {
        Ok((0, _)) => true,
        Ok(_) => false,
        Err(e) => e != rustix::io::Errno::AGAIN && e != rustix::io::Errno::INTR,
    }
}

fn send_event(out: &mut impl Write, ev: &Event) -> io::Result<()> {
    let line = cpv_proto::encode(ev).map_err(io::Error::other)?;
    out.write_all(line.as_bytes())?;
    out.write_all(b"\n")
}

fn send(out: &mut impl Write, reply: &Reply) -> io::Result<()> {
    let line = cpv_proto::encode(reply).map_err(io::Error::other)?;
    out.write_all(line.as_bytes())?;
    out.write_all(b"\n")?;
    out.flush()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::{Job, SUBSCRIBER_QUEUE};
    use crate::store::Store;
    use cpv_proto::{Incoming, JobId, JobSpec};
    use libxcp::control::JobControl;

    /// A subscriber the job dropped as too slow gets the events queued before the drop, then an
    /// error reply naming the `from_seq` to subscribe again with.
    #[test]
    fn too_slow_subscriber_gets_an_error_reply() {
        let tmp = tempfile::TempDir::new().unwrap();
        let store = Store::open(tmp.path()).unwrap();
        let spec = JobSpec {
            mode: Default::default(),
            sources: vec!["/a".into()],
            dest: "/b".into(),
            options: Default::default(),
            origin: None,
        };
        let job = Job::create(&store, JobId::new(20261218, 1), spec, 0).unwrap();
        job.begin_run(JobControl::new(), false);
        let sub = job.subscribe().unwrap();
        let upto = sub.upto.unwrap();
        for _ in 0..SUBSCRIBER_QUEUE {
            job.pause().unwrap();
            job.resume_paused().unwrap();
        }
        let (probe, _client) = UnixStream::pair().unwrap();
        let mut out = Vec::new();
        stream_events(sub, 7, upto, &mut out, &probe).unwrap();
        let lines: Vec<Incoming> =
            String::from_utf8(out).unwrap().lines().map(|l| Incoming::decode(l).unwrap()).collect();
        assert_eq!(lines.len(), SUBSCRIBER_QUEUE + 1);
        let next = upto + SUBSCRIBER_QUEUE as u64;
        match lines.last().unwrap() {
            Incoming::Reply(r) => {
                assert_eq!((r.req, r.ok), (Some(7), false));
                assert!(r.error.as_ref().unwrap().ends_with(&format!("from_seq {next}")), "{r:?}");
            }
            Incoming::Event(e) => panic!("expected the error reply, got {e:?}"),
        }
    }

    #[test]
    fn peer_gone_sees_a_closed_client() {
        let (probe, client) = UnixStream::pair().unwrap();
        assert!(!peer_gone(&probe));
        (&client).write_all(b"{}\n").unwrap();
        assert!(!peer_gone(&probe), "unread requests are not a hangup");
        let (probe, client) = UnixStream::pair().unwrap();
        drop(client);
        assert!(peer_gone(&probe));
    }
}
