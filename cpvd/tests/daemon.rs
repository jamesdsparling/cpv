//! End-to-end tests: run the `cpvd` binary on a temporary state directory and socket and talk
//! to it in the wire protocol.

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use cpv_proto::history::HistoryReader;
use cpv_proto::{
    Conflict, Driver, Event, EventKind, Incoming, JobId, JobSpec, JobState, JobSummary, Mode, Op, Options, Reflink,
    Reply, Request,
};
use tempfile::TempDir;

const TIMEOUT: Duration = Duration::from_secs(20);

struct Daemon {
    child: Child,
    sock: PathBuf,
}

impl Daemon {
    fn spawn(tmp: &Path, extra: &[&str]) -> Daemon {
        let sock = tmp.join("run/cpvd.sock");
        let child = Command::new(env!("CARGO_BIN_EXE_cpvd"))
            .arg("--state-dir")
            .arg(tmp.join("state"))
            .arg("--socket")
            .arg(&sock)
            .args(extra)
            .stdin(Stdio::null())
            .spawn()
            .expect("start cpvd");
        let d = Daemon { child, sock };
        let start = Instant::now();
        while UnixStream::connect(&d.sock).is_err() {
            assert!(start.elapsed() < TIMEOUT, "cpvd did not come up");
            sleep(Duration::from_millis(20));
        }
        d
    }

    fn client(&self) -> Client {
        let s = UnixStream::connect(&self.sock).unwrap();
        s.set_read_timeout(Some(TIMEOUT)).unwrap();
        Client { r: BufReader::new(s.try_clone().unwrap()), w: s, req: 0 }
    }

    /// Kills the daemon as a crash would.
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Client {
    r: BufReader<UnixStream>,
    w: UnixStream,
    req: u64,
}

impl Client {
    fn send_line(&mut self, line: &str) -> Reply {
        self.w.write_all(line.as_bytes()).unwrap();
        self.w.write_all(b"\n").unwrap();
        match self.read() {
            Incoming::Reply(r) => r,
            Incoming::Event(e) => panic!("expected a reply, got {e:?}"),
        }
    }

    fn read(&mut self) -> Incoming {
        let mut line = String::new();
        assert!(self.r.read_line(&mut line).unwrap() > 0, "daemon closed the connection");
        Incoming::decode(&line).unwrap()
    }

    fn call(&mut self, op: Op) -> Reply {
        self.req += 1;
        let req = self.req;
        let reply = self.send_line(&cpv_proto::encode(&Request::new(req, op)).unwrap());
        assert_eq!(reply.req, Some(req));
        reply
    }

    fn ok(&mut self, op: Op) -> Reply {
        let what = format!("{op:?}");
        self.call(op).into_result().unwrap_or_else(|e| panic!("{what}: {e}"))
    }

    fn err(&mut self, op: Op) -> String {
        let r = self.call(op);
        assert!(!r.ok, "expected an error, got {r:?}");
        r.error.unwrap()
    }

    fn start(&mut self, spec: JobSpec) -> JobId {
        self.ok(Op::Start(spec)).job.unwrap()
    }

    fn list(&mut self, all: bool) -> Vec<JobSummary> {
        self.ok(Op::List { all }).jobs.unwrap()
    }

    fn summary(&mut self, id: &JobId) -> JobSummary {
        self.list(true).into_iter().find(|s| &s.id == id).expect("job listed")
    }

    fn wait_state(&mut self, id: &JobId, state: JobState) -> JobSummary {
        let start = Instant::now();
        loop {
            let s = self.summary(id);
            if s.state == state {
                return s;
            }
            assert!(start.elapsed() < TIMEOUT, "job {id} stuck in {:?}, wanted {state:?}", s.state);
            sleep(Duration::from_millis(20));
        }
    }

    /// Subscribes and reads events until the job's stream reaches an ended state.
    fn subscribe(&mut self, id: &JobId, from_seq: u64) -> Vec<Event> {
        // `interrupted` ends the stream only if the job was not resumed since.
        let interrupted = self.summary(id).state == JobState::Interrupted;
        self.ok(Op::Subscribe { job: id.clone(), from_seq });
        let mut events = Vec::new();
        loop {
            match self.read() {
                Incoming::Event(ev) => {
                    let end = matches!(ev.kind, EventKind::State { state }
                        if state.is_ended() && (interrupted || state != JobState::Interrupted));
                    events.push(ev);
                    if end {
                        return events;
                    }
                }
                Incoming::Reply(r) => panic!("unexpected reply {r:?}"),
            }
        }
    }
}

fn spec(sources: &[&Path], dest: &Path) -> JobSpec {
    JobSpec {
        mode: Mode::Copy,
        sources: sources.iter().map(|p| p.to_path_buf()).collect(),
        dest: dest.to_path_buf(),
        options: Options { conflict: Conflict::Overwrite, ..Options::default() },
        origin: Some("test".into()),
    }
}

/// A source tree of a few files, one of them a few blocks long.
fn source_tree(tmp: &Path, name: &str) -> PathBuf {
    let src = tmp.join(name);
    fs::create_dir_all(src.join("sub")).unwrap();
    fs::write(src.join("a.txt"), b"hello").unwrap();
    fs::write(src.join("sub/b.txt"), b"world").unwrap();
    let big: Vec<u8> = (0..3 * 1024 * 1024 + 17).map(|i| (i % 251) as u8).collect();
    fs::write(src.join("big.bin"), big).unwrap();
    src
}

fn job_dir(tmp: &Path, id: &JobId) -> PathBuf {
    tmp.join("state/jobs").join(id.as_str())
}

fn states(events: &[Event]) -> Vec<JobState> {
    events
        .iter()
        .filter_map(|e| match e.kind {
            EventKind::State { state } => Some(state),
            _ => None,
        })
        .collect()
}

#[test]
fn copy_job_completes_with_history_and_summary() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let dest = tmp.path().join("dest");
    fs::create_dir(&dest).unwrap();
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();

    let id = c.start(spec(&[&src], &dest));
    let events = c.subscribe(&id, 0);

    // Numbered from 0 without gaps, time never going back, `job` first.
    for (i, ev) in events.iter().enumerate() {
        assert_eq!(ev.seq, i as u64);
    }
    assert!(events.windows(2).all(|w| w[0].t <= w[1].t));
    match &events[0].kind {
        EventKind::Job { id: jid, spec: s, .. } => {
            assert_eq!(jid, &id);
            assert_eq!(s.sources, vec![src.clone()]);
        }
        k => panic!("first event is {k:?}"),
    }
    assert_eq!(states(&events), [JobState::Queued, JobState::Running, JobState::Completed]);
    let ends = events.iter().filter(|e| matches!(e.kind, EventKind::FileEnd { .. })).count();
    assert_eq!(ends, 3);
    let total = 5 + 5 + 3 * 1024 * 1024 + 17;
    assert!(events.iter().any(|e| e.kind == EventKind::ScanDone { files: 3, bytes: total }));
    let last_progress = events.iter().rev().find_map(|e| match e.kind {
        EventKind::Progress { bytes, total, files_done } => Some((bytes, total, files_done)),
        _ => None,
    });
    assert_eq!(last_progress, Some((total, total, 3)));

    // The copy itself.
    assert_eq!(fs::read(dest.join("src/a.txt")).unwrap(), b"hello");
    assert_eq!(fs::read(dest.join("src/sub/b.txt")).unwrap(), b"world");
    assert_eq!(fs::read(dest.join("src/big.bin")).unwrap(), fs::read(src.join("big.bin")).unwrap());

    // The history is compressed once the job ended and reads back the same.
    let dir = job_dir(tmp.path(), &id);
    assert!(dir.join("events.jsonl.gz").exists());
    assert!(!dir.join("events.jsonl").exists());
    let replay: Vec<Event> = HistoryReader::open(&dir).unwrap().map(Result::unwrap).collect();
    assert_eq!(replay, events);

    // The summary, in the reply and on disk.
    let s = c.summary(&id);
    assert_eq!(s.state, JobState::Completed);
    assert_eq!((s.files_total, s.bytes_total), (Some(3), Some(total)));
    assert_eq!((s.files_done, s.bytes_done, s.errors), (3, total, 0));
    assert!(s.started.is_some() && s.ended.is_some());
    let on_disk: JobSummary =
        serde_json::from_slice(&fs::read(dir.join("job.json")).unwrap()).unwrap();
    assert_eq!(on_disk, s);

    // Ended jobs are listed only with `all`; forget removes them.
    assert!(c.list(false).is_empty());
    c.ok(Op::Forget { job: id.clone() });
    assert!(!dir.exists());
    assert!(c.list(true).is_empty());
    assert!(c.err(Op::Forget { job: id }).contains("no job"));
}

#[test]
fn subscribe_from_seq_replays_the_rest() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();
    let id = c.start(spec(&[&src], &tmp.path().join("dest")));
    let all = c.subscribe(&id, 0);
    let rest = c.subscribe(&id, 3);
    assert_eq!(rest, all[3..]);
    // The connection takes requests again after a stream.
    assert_eq!(c.list(true).len(), 1);
}

#[test]
fn a_request_pipelined_after_subscribe_is_answered_after_the_stream() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();
    let id = c.start(spec(&[&src], &tmp.path().join("dest")));
    c.wait_state(&id, JobState::Completed);
    let history: Vec<Event> = HistoryReader::open(&job_dir(tmp.path(), &id)).unwrap().map(Result::unwrap).collect();

    // Both requests in one write, before reading anything: `cpv attach` relies on this order.
    let sub = cpv_proto::encode(&Request::new(1, Op::Subscribe { job: id.clone(), from_seq: 0 })).unwrap();
    let list = cpv_proto::encode(&Request::new(2, Op::List { all: true })).unwrap();
    c.w.write_all(format!("{sub}\n{list}\n").as_bytes()).unwrap();

    match c.read() {
        Incoming::Reply(r) => assert!(r.ok && r.req == Some(1), "subscribe reply {r:?}"),
        Incoming::Event(e) => panic!("event before the subscribe reply: {e:?}"),
    }
    let mut events = Vec::new();
    let reply = loop {
        match c.read() {
            Incoming::Event(ev) => events.push(ev),
            Incoming::Reply(r) => break r,
        }
    };
    assert_eq!(events, history, "the whole stream comes before the list reply");
    assert_eq!(reply.req, Some(2));
    assert_eq!(reply.jobs.unwrap().len(), 1);
}

#[test]
fn bad_requests_are_refused() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let dest = tmp.path().join("dest");
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();

    assert!(c.err(Op::Start(spec(&[Path::new("src")], &dest))).contains("not absolute"));
    assert!(c.err(Op::Start(spec(&[&src], Path::new("dest")))).contains("not absolute"));
    assert!(c.err(Op::Start(spec(&[&tmp.path().join("missing")], &dest))).contains("cannot read source"));
    let mut verified = spec(&[&src], &dest);
    verified.options.verify = cpv_proto::job::Verify::Contents;
    assert!(c.err(Op::Start(verified)).contains("move jobs only"));

    let unknown = JobId::new(20000101, 1);
    for op in [
        Op::Pause { job: unknown.clone() },
        Op::Resume { job: unknown.clone() },
        Op::Cancel { job: unknown.clone() },
        Op::Subscribe { job: unknown.clone(), from_seq: 0 },
    ] {
        assert!(c.err(op).contains("no job"));
    }

    // Malformed lines get an error reply addressed to their `req` when it can be read.
    let r = c.send_line(r#"{"v":1,"req":42,"op":"frobnicate"}"#);
    assert_eq!((r.ok, r.req), (false, Some(42)));
    let r = c.send_line("not json");
    assert_eq!((r.ok, r.req), (false, None));
    let r = c.send_line(r#"{"v":2,"req":7,"op":"list"}"#);
    assert_eq!((r.ok, r.req), (false, Some(7)));
    assert!(r.error.unwrap().contains("version"));

    // Nothing was queued.
    assert!(c.list(true).is_empty());
}

#[test]
fn copy_onto_or_into_its_source_is_refused() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();

    // Into its own parent: every target is the file itself (overwrite would zero it).
    let e = c.err(Op::Start(spec(&[&src], tmp.path())));
    assert!(e.contains("onto itself"), "{e}");
    // The same through `.` and `..`, and through a symlink to the parent.
    let e = c.err(Op::Start(spec(&[&src], &src.join("sub/../."))));
    assert!(e.contains("itself"), "{e}");
    std::os::unix::fs::symlink(tmp.path(), tmp.path().join("link")).unwrap();
    let e = c.err(Op::Start(spec(&[&tmp.path().join("link/src")], tmp.path())));
    assert!(e.contains("onto itself"), "{e}");
    let e = c.err(Op::Start(spec(&[&src.join("a.txt")], &tmp.path().join("link/src/a.txt"))));
    assert!(e.contains("onto itself"), "{e}");
    // Into a directory inside it, existing or not.
    let e = c.err(Op::Start(spec(&[&src], &src.join("sub"))));
    assert!(e.contains("into itself"), "{e}");
    let e = c.err(Op::Start(spec(&[&src], &tmp.path().join("link/src/new/deeper"))));
    assert!(e.contains("into itself"), "{e}");

    // Nothing was queued and the source is intact.
    assert!(c.list(true).is_empty());
    assert_eq!(fs::read(src.join("a.txt")).unwrap(), b"hello");
    assert_eq!(fs::read(src.join("sub/b.txt")).unwrap(), b"world");

    // A sibling destination is still accepted.
    let id = c.start(spec(&[&src], &tmp.path().join("srccopy")));
    c.wait_state(&id, JobState::Completed);
}

#[test]
fn socket_is_private_and_single() {
    let tmp = TempDir::new().unwrap();
    let d = Daemon::spawn(tmp.path(), &[]);
    let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&d.sock), 0o600);
    assert_eq!(mode(d.sock.parent().unwrap()), 0o700);

    // A second daemon on a live socket refuses to start.
    let out = Command::new(env!("CARGO_BIN_EXE_cpvd"))
        .arg("--state-dir")
        .arg(tmp.path().join("state2"))
        .arg("--socket")
        .arg(&d.sock)
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("another daemon"));

    // A stale socket file left by a crash is replaced.
    d.kill();
    let d = Daemon::spawn(tmp.path(), &[]);
    assert!(d.client().list(true).is_empty());
}

#[test]
fn same_device_jobs_queue_pause_resume_cancel() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let dest = tmp.path().join("dest");
    let d = Daemon::spawn(tmp.path(), &["--start-paused"]);
    let mut c = d.client();

    let a = c.start(spec(&[&src], &dest.join("a")));
    let b = c.start(spec(&[&src], &dest.join("b")));
    let q = c.start(spec(&[&src], &dest.join("q")));
    assert_eq!(a.number() + 1, b.number());

    // A runs (held paused); B and Q wait for the device.
    c.wait_state(&a, JobState::Paused);
    assert_eq!(c.summary(&b).state, JobState::Queued);
    assert_eq!(c.list(false).len(), 3);
    let queue: Vec<JobId> =
        serde_json::from_slice(&fs::read(tmp.path().join("state/queue.json")).unwrap()).unwrap();
    assert_eq!(queue, [b.clone(), q.clone()]);
    assert!(c.err(Op::Pause { job: b.clone() }).contains("queued"));
    assert!(c.err(Op::Forget { job: a.clone() }).contains("only ended"));

    // A queued job can be cancelled at once.
    c.ok(Op::Cancel { job: q.clone() });
    assert_eq!(c.summary(&q).state, JobState::Cancelled);
    assert!(job_dir(tmp.path(), &q).join("events.jsonl.gz").exists());

    // Resuming A lets it finish; then B gets the device.
    c.ok(Op::Resume { job: a.clone() });
    c.wait_state(&a, JobState::Completed);
    assert_eq!(fs::read(dest.join("a/a.txt")).unwrap(), b"hello");
    c.wait_state(&b, JobState::Paused);

    // Pause a running job, then cancel it. The small copy may finish first, whether or not
    // the pause got in (the job state machine itself is unit-tested in `job.rs`).
    c.ok(Op::Resume { job: b.clone() });
    let _ = c.call(Op::Pause { job: b.clone() });
    let _ = c.call(Op::Cancel { job: b.clone() });
    let s = c.wait_ended(&b);
    assert!(matches!(s.state, JobState::Cancelled | JobState::Completed), "{:?}", s.state);
    assert!(c.err(Op::Cancel { job: a.clone() }).contains("already ended"));

    let events = c.subscribe(&a, 0);
    assert_eq!(
        states(&events),
        [JobState::Queued, JobState::Paused, JobState::Running, JobState::Completed]
    );
}

#[test]
fn cancel_of_a_paused_job_ends_it_cancelled() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let dest = tmp.path().join("dest");
    let d = Daemon::spawn(tmp.path(), &["--start-paused"]);
    let mut c = d.client();
    let a = c.start(spec(&[&src], &dest));
    c.wait_state(&a, JobState::Paused);
    c.ok(Op::Cancel { job: a.clone() });
    let events = c.subscribe(&a, 0);
    assert_eq!(states(&events), [JobState::Queued, JobState::Paused, JobState::Cancelled]);
    assert!(!events.iter().any(|e| matches!(e.kind, EventKind::FileEnd { .. })));
}

#[test]
fn crash_interrupts_running_jobs_and_keeps_the_queue() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let dest = tmp.path().join("dest");
    let d = Daemon::spawn(tmp.path(), &["--start-paused"]);
    let mut c = d.client();
    let a = c.start(spec(&[&src], &dest.join("a")));
    let b = c.start(spec(&[&src], &dest.join("b")));
    c.wait_state(&a, JobState::Paused);
    drop(c);
    d.kill();

    // After the restart A is interrupted and B, still queued, runs.
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();
    assert_eq!(c.summary(&a).state, JobState::Interrupted);
    c.wait_state(&b, JobState::Completed);
    assert_eq!(fs::read(dest.join("b/a.txt")).unwrap(), b"hello");
    let listed: Vec<JobId> = c.list(false).into_iter().map(|s| s.id).collect();
    assert_eq!(listed, std::slice::from_ref(&a), "interrupted jobs are listed by default; ended ones are not");

    // A's history says how far it got and stays uncompressed for a resume.
    let events = c.subscribe(&a, 0);
    assert_eq!(states(&events), [JobState::Queued, JobState::Paused, JobState::Interrupted]);
    assert!(job_dir(tmp.path(), &a).join("events.jsonl").exists());

    // An interrupted job can be cancelled (or resumed, below).
    assert!(c.err(Op::Pause { job: a.clone() }).contains("interrupted"));
    let ids_before = c.list(true).len();
    let next = c.start(spec(&[&src], &dest.join("c")));
    assert!(next.number() > b.number(), "ids are not reused after a restart");
    c.wait_state(&next, JobState::Completed);
    assert_eq!(c.list(true).len(), ids_before + 1);
}

#[test]
fn resume_of_an_interrupted_job_keeps_its_policy_but_redoes_its_partial_file() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let dest = tmp.path().join("dest");
    // A file the interrupted run had finished: same size and mtime as its source.
    fs::create_dir_all(dest.join("src/sub")).unwrap();
    fs::copy(src.join("a.txt"), dest.join("src/a.txt")).unwrap();
    let mtime = fs::metadata(src.join("a.txt")).unwrap().modified().unwrap();
    fs::File::options().write(true).open(dest.join("src/a.txt")).unwrap().set_modified(mtime).unwrap();
    // A differing file that was there before the job: `skip` keeps it.
    fs::write(dest.join("src/sub/b.txt"), b"older!").unwrap();
    let d = Daemon::spawn(tmp.path(), &["--start-paused"]);
    let mut c = d.client();
    let mut sp = spec(&[&src], &dest);
    sp.options.conflict = Conflict::Skip;
    let a = c.start(sp);
    c.wait_state(&a, JobState::Paused);
    drop(c);
    d.kill();

    // The interrupted run had started big.bin and left it partial: add its `file_start`.
    let history = history_events(tmp.path(), &a);
    let (n, last_t) = (history.len(), history.last().unwrap()["t"].as_u64().unwrap());
    let big = src.join("big.bin");
    let line = serde_json::json!({"v": 1, "seq": n, "t": last_t, "ev": "file_start", "path": big, "size": 17});
    let mut f = fs::File::options().append(true).open(job_dir(tmp.path(), &a).join("events.jsonl")).unwrap();
    writeln!(f, "{line}").unwrap();
    fs::write(dest.join("src/big.bin"), b"partial").unwrap();

    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();
    c.wait_state(&a, JobState::Interrupted);
    c.ok(Op::Resume { job: a.clone() });
    let s = c.wait_state(&a, JobState::Completed);
    assert_eq!(s.spec.options.conflict, Conflict::Skip);
    assert_eq!(fs::read(dest.join("src/sub/b.txt")).unwrap(), b"older!");
    assert_eq!(fs::read(dest.join("src/big.bin")).unwrap(), fs::read(&big).unwrap());

    // One history across both runs: numbering continues, time never goes back.
    let events = c.subscribe(&a, 0);
    assert_eq!(
        states(&events),
        [
            JobState::Queued,
            JobState::Paused,
            JobState::Interrupted,
            JobState::Queued,
            JobState::Running,
            JobState::Completed
        ]
    );
    for (i, ev) in events.iter().enumerate() {
        assert_eq!(ev.seq, i as u64);
    }
    assert!(events.windows(2).all(|w| w[0].t <= w[1].t));
    let skipped: Vec<_> = events
        .iter()
        .filter_map(|e| match &e.kind {
            EventKind::Skipped { path, reason } => Some((path.clone(), reason.as_str())),
            _ => None,
        })
        .collect();
    assert_eq!(skipped.len(), 2, "{skipped:?}");
    assert!(skipped.iter().any(|(p, r)| p.ends_with("a.txt") && *r == "identical"), "{skipped:?}");
    assert!(skipped.iter().any(|(p, r)| p.ends_with("sub/b.txt") && *r == "exists"), "{skipped:?}");
    assert!(job_dir(tmp.path(), &a).join("events.jsonl.gz").exists());
}

impl Client {
    fn wait_ended(&mut self, id: &JobId) -> JobSummary {
        let start = Instant::now();
        loop {
            let s = self.summary(id);
            if s.state.is_ended() {
                return s;
            }
            assert!(start.elapsed() < TIMEOUT, "job {id} did not end");
            sleep(Duration::from_millis(20));
        }
    }
}

#[test]
fn jobs_to_different_devices_run_at_once() {
    use std::os::unix::fs::MetadataExt;
    let tmp = TempDir::new().unwrap();
    // Needs a second filesystem; /dev/shm is a tmpfs on Linux.
    let Ok(other) = tempfile::tempdir_in("/dev/shm") else {
        eprintln!("skipped: no /dev/shm");
        return;
    };
    if fs::metadata(other.path()).unwrap().dev() == fs::metadata(tmp.path()).unwrap().dev() {
        eprintln!("skipped: /dev/shm is on the same device as the temp dir");
        return;
    }
    let src = source_tree(tmp.path(), "src");
    let d = Daemon::spawn(tmp.path(), &["--start-paused"]);
    let mut c = d.client();
    let a = c.start(spec(&[&src], &tmp.path().join("dest")));
    let b = c.start(spec(&[&src], &other.path().join("dest")));
    // Both hold their own device; neither waits for the other.
    c.wait_state(&a, JobState::Paused);
    c.wait_state(&b, JobState::Paused);
    for id in [&a, &b] {
        c.ok(Op::Cancel { job: id.clone() });
        assert_eq!(c.wait_ended(id).state, JobState::Cancelled);
    }
}

#[test]
fn skip_policies_keep_existing_files_and_record_skipped() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let dest = tmp.path().join("dest");
    fs::create_dir(&dest).unwrap();
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();
    let first = c.start(spec(&[&src], &dest));
    c.wait_state(&first, JobState::Completed);
    fs::write(dest.join("src/a.txt"), b"keep!").unwrap();

    let skipped = |c: &mut Client, conflict| {
        let mut s = spec(&[&src], &dest);
        s.options.conflict = conflict;
        let id = c.start(s);
        c.wait_state(&id, JobState::Completed);
        let mut v: Vec<(PathBuf, String)> = c
            .subscribe(&id, 0)
            .into_iter()
            .filter_map(|e| match e.kind {
                EventKind::Skipped { path, reason } => Some((path, reason)),
                _ => None,
            })
            .collect();
        v.sort();
        v
    };

    // skip: every existing file is left alone, changed or not.
    let v = skipped(&mut c, Conflict::Skip);
    assert_eq!(v.len(), 3, "{v:?}");
    assert!(v.iter().all(|(_, r)| r == "exists"), "{v:?}");
    assert_eq!(fs::read(dest.join("src/a.txt")).unwrap(), b"keep!");

    // skip-identical: the changed file is copied again (same size, newer mtime).
    let v = skipped(&mut c, Conflict::SkipIdentical);
    assert_eq!(v.len(), 2, "{v:?}");
    assert!(v.iter().all(|(_, r)| r == "identical"), "{v:?}");
    assert!(v.iter().all(|(p, _)| !p.ends_with("a.txt")), "{v:?}");
    assert_eq!(fs::read(dest.join("src/a.txt")).unwrap(), b"hello");
}

/// A reflinked file (where the filesystem can) and a sparse one count their whole size as
/// copied: progress climbs to the total and never past it.
#[test]
fn reflinked_and_sparse_files_count_as_copied() {
    let tmp = TempDir::new().unwrap();
    let dest = tmp.path().join("dest");
    fs::create_dir(&dest).unwrap();
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();

    // Dense, reflinked by `auto` where the filesystem supports it.
    let dense = tmp.path().join("dense.bin");
    let data: Vec<u8> = (0..2 * 1024 * 1024 + 5).map(|i| (i % 253) as u8).collect();
    fs::write(&dense, &data).unwrap();
    // Sparse: data at both ends, a 16 MiB hole between; copied with reflink off.
    let sparse = tmp.path().join("sparse.bin");
    let sparse_len = 16 * 1024 * 1024 + 8192;
    {
        use std::io::{Seek, SeekFrom};
        let mut f = fs::File::create(&sparse).unwrap();
        f.write_all(&[7u8; 4096]).unwrap();
        f.seek(SeekFrom::Start(sparse_len - 4096)).unwrap();
        f.write_all(&[9u8; 4096]).unwrap();
    }

    for (file, reflink, size) in [
        (&dense, Reflink::Auto, data.len() as u64),
        (&sparse, Reflink::Never, sparse_len),
    ] {
        let mut s = spec(&[file], &dest);
        s.options.reflink = reflink;
        let id = c.start(s);
        let events = c.subscribe(&id, 0);
        assert_eq!(states(&events).last(), Some(&JobState::Completed), "{file:?}");
        let progress: Vec<(u64, u64)> = events
            .iter()
            .filter_map(|e| match e.kind {
                EventKind::Progress { bytes, total, .. } => Some((bytes, total)),
                _ => None,
            })
            .collect();
        assert!(progress.windows(2).all(|w| w[0].0 <= w[1].0), "{file:?}: {progress:?}");
        assert!(progress.iter().all(|&(b, t)| b <= t), "{file:?}: {progress:?}");
        assert_eq!(progress.last(), Some(&(size, size)), "{file:?}");
        let sum = c.summary(&id);
        assert_eq!((sum.bytes_done, sum.bytes_total), (size, Some(size)), "{file:?}");
        let name = file.file_name().unwrap();
        assert_eq!(fs::read(dest.join(name)).unwrap(), fs::read(file).unwrap(), "{file:?}");
    }
}

/// The events in a job's uncompressed history, as JSON.
fn history_events(tmp: &Path, id: &JobId) -> Vec<serde_json::Value> {
    fs::read_to_string(job_dir(tmp, id).join("events.jsonl"))
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn move_spec(sources: &[&Path], dest: &Path) -> JobSpec {
    JobSpec { mode: Mode::Move, ..spec(sources, dest) }
}

/// A second filesystem for the temp dir `tmp` (a tmpfs under /dev/shm), or `None` when there
/// is none.
fn other_device(tmp: &Path) -> Option<TempDir> {
    use std::os::unix::fs::MetadataExt;
    let other = tempfile::tempdir_in("/dev/shm").ok()?;
    let dev = |p: &Path| fs::metadata(p).unwrap().dev();
    (dev(other.path()) != dev(tmp)).then_some(other)
}

fn assert_tree_moved(src: &Path, target: &Path) {
    assert!(!src.exists(), "{src:?} is still there");
    assert_eq!(fs::read(target.join("a.txt")).unwrap(), b"hello");
    assert_eq!(fs::read(target.join("sub/b.txt")).unwrap(), b"world");
    assert_eq!(fs::metadata(target.join("big.bin")).unwrap().len(), 3 * 1024 * 1024 + 17);
}

const TREE_BYTES: u64 = 5 + 5 + 3 * 1024 * 1024 + 17;

#[test]
fn move_on_the_same_device_renames() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let dest = tmp.path().join("dest");
    fs::create_dir(&dest).unwrap();
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();

    let id = c.start(move_spec(&[&src], &dest));
    let events = c.subscribe(&id, 0);
    assert_eq!(states(&events), [JobState::Queued, JobState::Running, JobState::Completed]);
    assert_tree_moved(&src, &dest.join("src"));
    // The renamed tree is reported as one file holding all its bytes.
    let ends: Vec<_> = events
        .iter()
        .filter_map(|e| match &e.kind {
            EventKind::FileEnd { path, size, .. } => Some((path.clone(), *size)),
            _ => None,
        })
        .collect();
    assert_eq!(ends, [(src.clone(), TREE_BYTES)]);
    assert!(events.iter().any(|e| e.kind == EventKind::ScanDone { files: 3, bytes: TREE_BYTES }));
    let s = c.summary(&id);
    assert_eq!(s.spec.mode, Mode::Move);
    assert_eq!((s.bytes_done, s.bytes_total, s.errors), (TREE_BYTES, Some(TREE_BYTES), 0));
}

#[test]
fn move_across_devices_copies_then_deletes_the_sources() {
    let tmp = TempDir::new().unwrap();
    let Some(other) = other_device(tmp.path()) else {
        eprintln!("skipped: no second filesystem in /dev/shm");
        return;
    };
    let src = source_tree(tmp.path(), "src");
    let file = tmp.path().join("single.txt");
    fs::write(&file, b"single").unwrap();
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();

    let mut sp = move_spec(&[&src, &file], other.path());
    sp.options.verify = cpv_proto::job::Verify::Contents;
    let id = c.start(sp);
    let events = c.subscribe(&id, 0);
    assert_eq!(states(&events).last(), Some(&JobState::Completed));
    assert_tree_moved(&src, &other.path().join("src"));
    assert!(!file.exists());
    assert_eq!(fs::read(other.path().join("single.txt")).unwrap(), b"single");
    // Copied file by file.
    let ends = events.iter().filter(|e| matches!(e.kind, EventKind::FileEnd { .. })).count();
    assert_eq!(ends, 4);
    let s = c.summary(&id);
    assert_eq!(s.bytes_done, TREE_BYTES + 6);
    assert_eq!(s.spec.options.verify, cpv_proto::job::Verify::Contents);
}

#[test]
fn move_keeps_the_sources_of_files_the_conflict_policy_kept() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let dest = tmp.path().join("dest");
    // The target exists, so the tree cannot be renamed and is copied file by file.
    fs::create_dir_all(dest.join("src/sub")).unwrap();
    fs::write(dest.join("src/sub/b.txt"), b"older!").unwrap();
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();

    let mut sp = move_spec(&[&src], &dest);
    sp.options.conflict = Conflict::Skip;
    let id = c.start(sp);
    let events = c.subscribe(&id, 0);
    assert_eq!(states(&events).last(), Some(&JobState::Completed));
    assert!(events.iter().any(|e| matches!(&e.kind,
        EventKind::Skipped { path, reason } if path.ends_with("sub/b.txt") && reason == "exists")));
    // The skipped file and its directory stay; the rest has moved.
    assert_eq!(fs::read(dest.join("src/sub/b.txt")).unwrap(), b"older!");
    assert_eq!(fs::read(src.join("sub/b.txt")).unwrap(), b"world");
    assert!(!src.join("a.txt").exists() && !src.join("big.bin").exists());
    assert_eq!(fs::read(dest.join("src/a.txt")).unwrap(), b"hello");
}

#[test]
fn move_onto_or_into_its_source_is_refused() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();
    let e = c.err(Op::Start(move_spec(&[&src], tmp.path())));
    assert!(e.contains("onto itself"), "{e}");
    let e = c.err(Op::Start(move_spec(&[&src], &src.join("sub"))));
    assert!(e.contains("into itself"), "{e}");
    assert!(c.list(true).is_empty());
    assert_eq!(fs::read(src.join("a.txt")).unwrap(), b"hello");
}

#[test]
fn cancelled_move_leaves_the_sources() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let dest = tmp.path().join("dest");
    let d = Daemon::spawn(tmp.path(), &["--start-paused"]);
    let mut c = d.client();
    let id = c.start(move_spec(&[&src], &dest));
    c.wait_state(&id, JobState::Paused);
    c.ok(Op::Cancel { job: id.clone() });
    assert_eq!(c.wait_ended(&id).state, JobState::Cancelled);
    assert_eq!(fs::read(src.join("a.txt")).unwrap(), b"hello");
    assert_eq!(fs::read(src.join("sub/b.txt")).unwrap(), b"world");
    assert!(!dest.exists());
}

#[test]
fn resumed_move_skips_sources_the_interrupted_run_moved() {
    let tmp = TempDir::new().unwrap();
    let a = source_tree(tmp.path(), "a");
    let b = source_tree(tmp.path(), "b");
    let dest = tmp.path().join("dest");
    fs::create_dir(&dest).unwrap();
    let d = Daemon::spawn(tmp.path(), &["--start-paused"]);
    let mut c = d.client();
    let id = c.start(move_spec(&[&a, &b], &dest));
    c.wait_state(&id, JobState::Paused);
    drop(c);
    d.kill();
    // The interrupted run had renamed `a` before it stopped.
    fs::rename(&a, dest.join("a")).unwrap();

    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();
    c.wait_state(&id, JobState::Interrupted);
    c.ok(Op::Resume { job: id.clone() });
    let s = c.wait_state(&id, JobState::Completed);
    assert_eq!(s.errors, 0);
    assert_tree_moved(&a, &dest.join("a"));
    assert_tree_moved(&b, &dest.join("b"));

    // When every source is gone the resumed job has nothing left to do.
    let c2 = source_tree(tmp.path(), "c");
    drop(c);
    d.kill();
    let d = Daemon::spawn(tmp.path(), &["--start-paused"]);
    let mut c = d.client();
    let id = c.start(move_spec(&[&c2], &dest));
    c.wait_state(&id, JobState::Paused);
    drop(c);
    d.kill();
    fs::rename(&c2, dest.join("c")).unwrap();
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();
    c.wait_state(&id, JobState::Interrupted);
    c.ok(Op::Resume { job: id.clone() });
    c.wait_state(&id, JobState::Completed);
    assert_tree_moved(&c2, &dest.join("c"));
}

/// Starts a job of `sp` paused, then kills the daemon once the run has recorded where its
/// target goes, as a crash mid-run would. Returns the job id and the restarted daemon.
fn interrupt_once_started(tmp: &Path, sp: JobSpec) -> (JobId, Daemon) {
    let d = Daemon::spawn(tmp, &["--start-paused"]);
    let mut c = d.client();
    let id = c.start(sp);
    c.wait_state(&id, JobState::Paused);
    let target = job_dir(tmp, &id).join("target.json");
    let start = Instant::now();
    while !target.exists() {
        assert!(start.elapsed() < TIMEOUT, "{target:?} not written");
        sleep(Duration::from_millis(10));
    }
    drop(c);
    d.kill();
    (id, Daemon::spawn(tmp, &[]))
}

#[test]
fn resumed_copy_or_move_to_a_new_name_is_not_nested() {
    for mode in [Mode::Copy, Mode::Move] {
        let tmp = TempDir::new().unwrap();
        let src = source_tree(tmp.path(), "src");
        let new = tmp.path().join("new");
        let (id, d) = interrupt_once_started(tmp.path(), JobSpec { mode, ..spec(&[&src], &new) });
        // The interrupted run had created `new` and copied a.txt into it.
        fs::create_dir_all(&new).unwrap();
        fs::copy(src.join("a.txt"), new.join("a.txt")).unwrap();

        let mut c = d.client();
        c.wait_state(&id, JobState::Interrupted);
        c.ok(Op::Resume { job: id.clone() });
        let s = c.wait_state(&id, JobState::Completed);
        assert_eq!(s.errors, 0, "{mode:?}");
        assert!(!new.join("src").exists(), "{mode:?}: resumed run nested the tree in {new:?}");
        assert_eq!(fs::read(new.join("sub/b.txt")).unwrap(), b"world", "{mode:?}");
        assert_eq!(fs::metadata(new.join("big.bin")).unwrap().len(), 3 * 1024 * 1024 + 17, "{mode:?}");
        if mode == Mode::Move {
            assert_tree_moved(&src, &new);
        }
    }

    // Into an existing directory the source still goes inside it on resume.
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let dest = tmp.path().join("dest");
    fs::create_dir(&dest).unwrap();
    let (id, d) = interrupt_once_started(tmp.path(), spec(&[&src], &dest));
    let mut c = d.client();
    c.wait_state(&id, JobState::Interrupted);
    c.ok(Op::Resume { job: id.clone() });
    c.wait_state(&id, JobState::Completed);
    assert_eq!(fs::read(dest.join("src/sub/b.txt")).unwrap(), b"world");
}

#[test]
fn move_with_a_failed_file_moves_the_rest_and_keeps_the_failed_source() {
    let tmp = TempDir::new().unwrap();
    let Some(other) = other_device(tmp.path()) else {
        eprintln!("skipped: no second filesystem in /dev/shm");
        return;
    };
    let src = source_tree(tmp.path(), "src");
    let unreadable = src.join("sub/b.txt");
    fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o000)).unwrap();
    if fs::File::open(&unreadable).is_ok() {
        eprintln!("skipped: running as root");
        return;
    }
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();
    let id = c.start(move_spec(&[&src], other.path()));
    let events = c.subscribe(&id, 0);
    fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o644)).unwrap();
    assert_eq!(states(&events).last(), Some(&JobState::Completed));
    let errors = error_events(&events);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0].0.as_deref(), Some(unreadable.as_path()));
    assert!(errors[0].1.contains("Permission denied"), "{errors:?}");
    let s = c.wait_state(&id, JobState::Completed);
    assert_eq!((s.files_done, s.errors), (2, 1));
    // The failed source and its directories stay; the moved ones are gone.
    assert_eq!(fs::read(&unreadable).unwrap(), b"world");
    assert!(!src.join("a.txt").exists());
    assert!(!src.join("big.bin").exists());
    let moved = other.path().join("src");
    assert_eq!(fs::read(moved.join("a.txt")).unwrap(), b"hello");
    assert_eq!(fs::metadata(moved.join("big.bin")).unwrap().len(), 3 * 1024 * 1024 + 17);
    assert!(!moved.join("sub/b.txt").exists());
}

#[test]
fn multiple_sources_to_a_dest_that_is_not_a_directory_are_refused() {
    let tmp = TempDir::new().unwrap();
    let a = source_tree(tmp.path(), "a");
    let b = source_tree(tmp.path(), "b");
    let file = tmp.path().join("file");
    fs::write(&file, b"keep").unwrap();
    let missing = tmp.path().join("missing");
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();

    for mode in [Mode::Copy, Mode::Move] {
        for dest in [&missing, &file] {
            let e = c.err(Op::Start(JobSpec { mode, ..spec(&[&a, &b], dest) }));
            assert!(e.contains("Multiple sources and destination is not a directory"), "{mode:?} {dest:?}: {e}");
        }
    }

    // Nothing was queued or written, and the sources are intact.
    assert!(c.list(true).is_empty());
    assert!(!missing.exists());
    assert_eq!(fs::read(&file).unwrap(), b"keep");
    assert_eq!(fs::read(a.join("a.txt")).unwrap(), b"hello");
    assert_eq!(fs::read(b.join("sub/b.txt")).unwrap(), b"world");

    // Into an existing directory several sources are still accepted.
    let dest = tmp.path().join("dest");
    fs::create_dir(&dest).unwrap();
    let id = c.start(spec(&[&a, &b], &dest));
    c.wait_state(&id, JobState::Completed);
    assert_eq!(fs::read(dest.join("a/a.txt")).unwrap(), b"hello");
    assert_eq!(fs::read(dest.join("b/sub/b.txt")).unwrap(), b"world");
}

#[test]
fn resume_without_a_target_record_writes_one_so_a_second_resume_is_not_nested() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let new = tmp.path().join("new");
    let (id, d) = interrupt_once_started(tmp.path(), spec(&[&src], &new));
    // The daemon died before the first run recorded the target (or an older daemon ran it).
    let target = job_dir(tmp.path(), &id).join("target.json");
    fs::remove_file(&target).unwrap();
    d.kill();

    // The first resume records the target as `dest` is now, then is interrupted too.
    let d = Daemon::spawn(tmp.path(), &["--start-paused"]);
    let mut c = d.client();
    c.wait_state(&id, JobState::Interrupted);
    c.ok(Op::Resume { job: id.clone() });
    c.wait_state(&id, JobState::Paused);
    let start = Instant::now();
    while !target.exists() {
        assert!(start.elapsed() < TIMEOUT, "{target:?} not written on resume");
        sleep(Duration::from_millis(10));
    }
    let t: serde_json::Value = serde_json::from_slice(&fs::read(&target).unwrap()).unwrap();
    assert_eq!(t["into_dest"], false);
    drop(c);
    d.kill();
    // That run had created `new` and copied a.txt into it.
    fs::create_dir_all(&new).unwrap();
    fs::copy(src.join("a.txt"), new.join("a.txt")).unwrap();

    // The second resume keeps the layout: `src` becomes `new`, not `new/src`.
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();
    c.wait_state(&id, JobState::Interrupted);
    c.ok(Op::Resume { job: id.clone() });
    let s = c.wait_state(&id, JobState::Completed);
    assert_eq!(s.errors, 0);
    assert!(!new.join("src").exists(), "second resume nested the tree in {new:?}");
    assert_eq!(fs::read(new.join("sub/b.txt")).unwrap(), b"world");
    assert_eq!(fs::metadata(new.join("big.bin")).unwrap().len(), 3 * 1024 * 1024 + 17);
}

fn error_events(events: &[Event]) -> Vec<(Option<PathBuf>, String)> {
    events
        .iter()
        .filter_map(|e| match &e.kind {
            EventKind::Error { path, msg } => Some((path.clone(), msg.clone())),
            _ => None,
        })
        .collect()
}

#[test]
fn unreadable_file_is_an_error_and_the_copy_goes_on() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let unreadable = src.join("sub/b.txt");
    fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o000)).unwrap();
    if fs::File::open(&unreadable).is_ok() {
        eprintln!("skipped: running as root");
        return;
    }
    let dest = tmp.path().join("dest");
    fs::create_dir(&dest).unwrap();
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();
    for driver in [Driver::ParFile, Driver::ParBlock] {
        let mut sp = spec(&[&src], &dest);
        sp.options.driver = driver;
        let id = c.start(sp);
        let events = c.subscribe(&id, 0);
        assert_eq!(states(&events).last(), Some(&JobState::Completed), "{driver:?}");
        let errors = error_events(&events);
        assert_eq!(errors.len(), 1, "{driver:?}: {errors:?}");
        assert_eq!(errors[0].0.as_deref(), Some(unreadable.as_path()), "{driver:?}");
        assert!(errors[0].1.contains("Permission denied"), "{driver:?}: {errors:?}");
        let s = c.wait_state(&id, JobState::Completed);
        assert_eq!((s.files_done, s.errors), (2, 1), "{driver:?}");
        assert_eq!(fs::read(dest.join("src/a.txt")).unwrap(), b"hello", "{driver:?}");
        assert!(dest.join("src/big.bin").exists(), "{driver:?}");
        fs::remove_dir_all(dest.join("src")).unwrap();
    }
    fs::set_permissions(&unreadable, fs::Permissions::from_mode(0o644)).unwrap();
}

#[test]
fn an_error_that_stops_the_copy_fails_the_job() {
    let tmp = TempDir::new().unwrap();
    let src = source_tree(tmp.path(), "src");
    let dest = tmp.path().join("dest");
    fs::create_dir(&dest).unwrap();
    fs::write(dest.join("a.txt"), b"kept").unwrap();
    let d = Daemon::spawn(tmp.path(), &[]);
    let mut c = d.client();
    let mut sp = spec(&[&src.join("a.txt"), &src.join("big.bin")], &dest);
    sp.options.conflict = Conflict::Abort;
    let id = c.start(sp);
    let events = c.subscribe(&id, 0);
    assert_eq!(states(&events).last(), Some(&JobState::Failed));
    let errors = error_events(&events);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(errors[0].0.as_deref(), Some(src.join("a.txt").as_path()));
    assert_eq!(fs::read(dest.join("a.txt")).unwrap(), b"kept");
}
