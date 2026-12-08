//! The unix socket: one thread per connection, one JSON line per request and reply.
//!
//! Only clients of the daemon's own uid are served (`SO_PEERCRED`); the socket itself is mode
//! 0600 in a 0700 directory. A `subscribe` streams the job's events on its connection until the
//! job ends (or the client goes away); the connection then takes requests again.

use std::fs::{self, DirBuilder};
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::os::fd::FromRawFd;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::Arc;
use std::thread;

use cpv_proto::history::HistoryReader;
use cpv_proto::{Event, Op, ProtoError, Reply, Request};
use log::{debug, error, info, warn};

use crate::daemon::Daemon;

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
    let reader = match stream.try_clone() {
        Ok(s) => BufReader::new(s),
        Err(e) => {
            warn!("Cannot clone the connection: {e}");
            return;
        }
    };
    let mut out = BufWriter::new(stream);
    if let Err(e) = conn_loop(daemon, reader, &mut out) {
        debug!("Connection ended: {e}");
    }
}

fn conn_loop(
    daemon: &Arc<Daemon>,
    reader: impl BufRead,
    out: &mut impl Write,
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
                        stream_events(sub, from_seq, out)?;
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

/// Replays the history from `from_seq`, then forwards live events until the job ends.
fn stream_events(
    sub: crate::job::Subscription,
    from_seq: u64,
    out: &mut impl Write,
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
    if let Some(live) = sub.live {
        for ev in live {
            if ev.seq >= from_seq {
                send_event(out, &ev)?;
                out.flush()?;
            }
        }
    }
    Ok(())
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
