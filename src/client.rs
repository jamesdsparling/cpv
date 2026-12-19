//! The daemon client: `cpv start/jobs/attach/pause/resume/cancel/forget` (`design/daemon.md`,
//! "Shape"). Every subcommand is one connection to `cpvd`'s unix socket speaking `cpv-proto`.
//!
//! `attach` subscribes to the job's events (its history, then live) and feeds them to the same
//! views as the in-process copy. The daemon sends no marker where a subscription's stream ends
//! (the connection just takes requests again), so the client sends a `list` request right after
//! the `subscribe`: the daemon reads it only once the stream has ended, so its reply marks the end
//! and carries the job's final state.

use std::io::{BufRead, BufReader, IsTerminal, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::Duration;

use anyhow::{Context, anyhow, bail};
use cpv_proto::{
    Conflict, Driver, EventKind, Incoming, JobId, JobSpec, JobState, JobSummary, Mode, Op,
    Options, Reflink, Reply, Request,
};
use cpv_proto::job::Verify;
use crossbeam_channel::{Receiver, Sender, unbounded};
use indicatif::{HumanBytes, HumanDuration};
use libxcp::errors::Result;

use crate::options::{Command, ConflictArg, ConnArgs, DriverArg, Opts, ReflinkArg, StartArgs, VerifyArg};
use crate::progress::{self, Ending, Event, View};

/// Runs a daemon subcommand.
pub fn run(cmd: &Command, opts: &Opts) -> Result<()> {
    match cmd {
        Command::Start(args) => start(args, opts),
        Command::Jobs { all, json, conn } => jobs(&mut Conn::open(conn)?, *all, *json),
        Command::Attach { id, conn } => {
            let mut c = Conn::open(conn)?;
            let id = match id {
                Some(id) => parse_id(id)?,
                None => newest_running(&mut c)?,
            };
            attach(c, &id, opts)
        }
        Command::Pause(a) => simple(&a.conn, &a.id, |job| Op::Pause { job }),
        Command::Resume(a) => simple(&a.conn, &a.id, |job| Op::Resume { job }),
        Command::Cancel(a) => simple(&a.conn, &a.id, |job| Op::Cancel { job }),
        Command::Forget(a) => simple(&a.conn, &a.id, |job| Op::Forget { job }),
    }
}

fn parse_id(id: &str) -> Result<JobId> {
    Ok(id.parse::<JobId>()?)
}

/// `$XDG_RUNTIME_DIR/cpv/cpvd.sock`, where `cpvd.socket` listens.
fn default_socket() -> Result<PathBuf> {
    let run = std::env::var_os("XDG_RUNTIME_DIR")
        .filter(|d| !d.is_empty())
        .ok_or_else(|| anyhow!("no --socket given and XDG_RUNTIME_DIR is not set"))?;
    Ok(PathBuf::from(run).join("cpv/cpvd.sock"))
}

/// One connection to the daemon.
pub struct Conn {
    reader: BufReader<UnixStream>,
    writer: UnixStream,
    next_req: u64,
}

impl Conn {
    fn open(args: &ConnArgs) -> Result<Conn> {
        let path = match &args.socket {
            Some(p) => p.clone(),
            None => default_socket()?,
        };
        Conn::connect(&path)
    }

    pub fn connect(path: &Path) -> Result<Conn> {
        let writer = UnixStream::connect(path).with_context(|| {
            format!("cannot connect to cpvd at {} (is cpvd.socket running?)", path.display())
        })?;
        let reader = BufReader::new(writer.try_clone()?);
        Ok(Conn { reader, writer, next_req: 1 })
    }

    /// Sends a request and returns its `req` id.
    fn send(&mut self, op: Op) -> Result<u64> {
        send_request(&mut self.writer, &mut self.next_req, op)
    }

    /// The next line from the daemon; `None` when it closed the connection.
    fn read(&mut self) -> Result<Option<Incoming>> {
        read_incoming(&mut self.reader)
    }

    /// Sends a request and waits for its reply; a failure reply is an error.
    pub fn call(&mut self, op: Op) -> Result<Reply> {
        let req = self.send(op)?;
        loop {
            match self.read()? {
                Some(Incoming::Reply(r)) if r.req == Some(req) => {
                    return r.into_result().map_err(|e| anyhow!(e));
                }
                // A reply without an id answers a line the daemon could not read at all.
                Some(Incoming::Reply(r)) if r.req.is_none() => {
                    bail!("cpvd: {}", r.error.unwrap_or_else(|| "request refused".into()));
                }
                Some(_) => {}
                None => bail!("cpvd closed the connection"),
            }
        }
    }
}

fn send_request(w: &mut impl Write, next_req: &mut u64, op: Op) -> Result<u64> {
    let req = *next_req;
    *next_req += 1;
    let mut line = cpv_proto::encode(&Request::new(req, op))?;
    line.push('\n');
    w.write_all(line.as_bytes())?;
    w.flush()?;
    Ok(req)
}

fn read_incoming(r: &mut impl BufRead) -> Result<Option<Incoming>> {
    let mut line = String::new();
    loop {
        line.clear();
        if r.read_line(&mut line)? == 0 {
            return Ok(None);
        }
        if !line.trim().is_empty() {
            return Ok(Some(Incoming::decode(line.trim_end())?));
        }
    }
}

fn simple(conn: &ConnArgs, id: &str, op: impl FnOnce(JobId) -> Op) -> Result<()> {
    let id = parse_id(id)?;
    Conn::open(conn)?.call(op(id))?;
    Ok(())
}

// ========== start ==========

fn start(args: &StartArgs, opts: &Opts) -> Result<()> {
    let spec = start_spec(args)?;
    let mut conn = Conn::open(&args.conn)?;
    let id = conn
        .call(Op::Start(spec))?
        .job
        .ok_or_else(|| anyhow!("cpvd did not return the new job's id"))?;
    if args.json {
        println!("{}", serde_json::json!({ "job": id }));
    } else if args.wait {
        eprintln!("Job {id}");
    } else {
        println!("{id}");
    }
    if args.wait { attach(conn, &id, opts) } else { Ok(()) }
}

/// The `start` request for the arguments, with every path made absolute (the daemon's working
/// directory is not ours).
fn start_spec(args: &StartArgs) -> Result<JobSpec> {
    let (dest, sources) = args.paths.split_last().ok_or_else(|| anyhow!("no destination given"))?;
    let sources = sources
        .iter()
        .map(|s| {
            s.symlink_metadata()
                .with_context(|| format!("cannot read source {}", s.display()))?;
            absolute(s)
        })
        .collect::<Result<Vec<_>>>()?;
    let options = Options {
        conflict: match args.conflict {
            ConflictArg::Skip => Conflict::Skip,
            ConflictArg::SkipIdentical => Conflict::SkipIdentical,
            ConflictArg::Overwrite => Conflict::Overwrite,
            ConflictArg::Backup => Conflict::Backup,
            ConflictArg::Abort => Conflict::Abort,
        },
        reflink: match args.reflink {
            ReflinkArg::Auto => Reflink::Auto,
            ReflinkArg::Always => Reflink::Always,
            ReflinkArg::Never => Reflink::Never,
        },
        fsync: args.fsync,
        driver: match args.driver {
            DriverArg::Parfile => Driver::ParFile,
            DriverArg::Parblock => Driver::ParBlock,
        },
        verify: match args.verify {
            VerifyArg::Size => Verify::Size,
            VerifyArg::Contents => Verify::Contents,
        },
    };
    Ok(JobSpec {
        mode: if args.move_ { Mode::Move } else { Mode::Copy },
        sources,
        dest: absolute(dest)?,
        options,
        origin: Some(args.origin.clone()),
    })
}

/// `path` made absolute with its parent canonicalised. The last component is kept as given, so
/// a symlink source stays the link (not its target) and the destination need not exist yet.
fn absolute(path: &Path) -> Result<PathBuf> {
    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        // "/", "." or "..": nothing to keep, canonicalise the whole path.
        return Ok(path.canonicalize().with_context(|| format!("cannot resolve {}", path.display()))?);
    };
    let parent = if parent.as_os_str().is_empty() { Path::new(".") } else { parent };
    let parent = parent
        .canonicalize()
        .with_context(|| format!("cannot resolve {}", parent.display()))?;
    Ok(parent.join(name))
}

// ========== jobs ==========

fn jobs(conn: &mut Conn, all: bool, json: bool) -> Result<()> {
    let jobs = conn.call(Op::List { all })?.jobs.unwrap_or_default();
    if json {
        println!("{}", serde_json::to_string(&jobs)?);
        return Ok(());
    }
    if jobs.is_empty() {
        if all {
            println!("No jobs.");
        } else {
            println!("No running, queued or interrupted jobs (--all lists ended ones too).");
        }
        return Ok(());
    }
    println!("{:<14} {:<11} {:>5} {:>12} {:>8}  {}", "ID", "STATE", "DONE", "SPEED", "ETA", "JOB");
    for j in &jobs {
        println!("{}", job_line(j));
    }
    Ok(())
}

fn job_line(j: &JobSummary) -> String {
    let done = match j.bytes_total {
        Some(t) if t > 0 => format!("{}%", (j.bytes_done.min(t) * 100) / t),
        Some(_) if j.state == JobState::Completed => "100%".into(),
        _ => "-".into(),
    };
    let speed = j.speed.map(|s| format!("{}/s", HumanBytes(s))).unwrap_or_else(|| "-".into());
    let eta = j.eta.map(|s| HumanDuration(Duration::from_secs(s)).to_string()).unwrap_or_else(|| "-".into());
    let sources = match j.spec.sources.as_slice() {
        [one] => one.to_string_lossy().into_owned(),
        [first, rest @ ..] => format!("{} (+{})", first.to_string_lossy(), rest.len()),
        [] => String::new(),
    };
    let mut line = format!(
        "{:<14} {:<11} {:>5} {:>12} {:>8}  {} {} -> {}",
        j.id.as_str(),
        state_name(j.state),
        done,
        speed,
        eta,
        if j.spec.mode == Mode::Move { "move" } else { "copy" },
        sources,
        j.spec.dest.to_string_lossy(),
    );
    if j.errors > 0 {
        line.push_str(&format!(" ({} errors)", j.errors));
    }
    line
}

fn state_name(s: JobState) -> &'static str {
    match s {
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

/// The newest job that is running (or scanning, paused or queued), for `attach` without an id.
fn newest_running(conn: &mut Conn) -> Result<JobId> {
    let jobs = conn.call(Op::List { all: false })?.jobs.unwrap_or_default();
    pick_newest_running(&jobs).ok_or_else(|| anyhow!("no running job; give a job id (see `jobs --all`)"))
}

fn pick_newest_running(jobs: &[JobSummary]) -> Option<JobId> {
    let live = |s: JobState| !s.is_ended();
    let rank = |s: JobState| matches!(s, JobState::Running | JobState::Scanning | JobState::Paused);
    // Prefer a job that is moving (or paused mid-run) over one still waiting in the queue.
    jobs.iter()
        .filter(|j| live(j.state))
        .max_by(|a, b| (rank(a.state), &a.id).cmp(&(rank(b.state), &b.id)))
        .map(|j| j.id.clone())
}

// ========== attach ==========

/// What the follow loop receives: a line from the daemon, the connection's end, or a key.
enum Msg {
    Line(Incoming),
    Lost(String),
    Detach,
}

/// How following a job ended.
#[derive(Debug, PartialEq)]
enum Outcome {
    /// The job's stream ended; its summary at that point, if the daemon still lists it.
    Ended(Option<JobSummary>),
    Detached,
}

impl Outcome {
    /// How the view's last frame shows this ending.
    fn ending(&self) -> Ending {
        match self {
            Outcome::Detached => Ending::Detached,
            Outcome::Ended(None) => Ending::Ended,
            Outcome::Ended(Some(s)) => match s.state {
                JobState::Completed => Ending::Completed,
                JobState::Failed => Ending::Failed,
                JobState::Cancelled => Ending::Cancelled,
                JobState::Interrupted => Ending::Interrupted,
                JobState::Queued | JobState::Scanning | JobState::Running | JobState::Paused => Ending::Ended,
            },
        }
    }
}

fn attach(conn: Conn, id: &JobId, opts: &Opts) -> Result<()> {
    let view = progress::create_view(opts, 0)?;
    let Conn { mut reader, mut writer, next_req } = conn;
    let (tx, rx) = unbounded();
    let reader_tx = tx.clone();
    thread::spawn(move || {
        loop {
            match read_incoming(&mut reader) {
                Ok(Some(line)) => {
                    if reader_tx.send(Msg::Line(line)).is_err() {
                        return;
                    }
                }
                Ok(None) => {
                    let _ = reader_tx.send(Msg::Lost("cpvd closed the connection".into()));
                    return;
                }
                Err(e) => {
                    let _ = reader_tx.send(Msg::Lost(format!("reading from cpvd: {e}")));
                    return;
                }
            }
        }
    });

    let keys = (std::io::stdin().is_terminal() && std::io::stdout().is_terminal())
        .then(|| KeyWatch::start(tx))
        .transpose()?;
    let mut f = Follower::new(id.clone(), next_req, opts.classic && !opts.no_progress);
    let outcome = f.run(&mut writer, &rx, view.as_ref(), || drop(keys));
    let outcome = outcome?;
    match outcome {
        Outcome::Detached => {
            eprintln!("Detached from job {id}; it keeps running (`attach {id}` to watch it again).");
            Ok(())
        }
        Outcome::Ended(summary) => {
            let Some(s) = summary else {
                eprintln!("Job {id} has ended.");
                return Ok(());
            };
            let mut msg = format!("Job {id} {}", state_name(s.state));
            if s.skipped > 0 {
                msg.push_str(&format!(", {} skipped", s.skipped));
            }
            if s.errors > 0 {
                msg.push_str(&format!(", {} errors", s.errors));
            }
            match s.state {
                JobState::Completed => {
                    eprintln!("{msg}.");
                    Ok(())
                }
                JobState::Interrupted => bail!("{msg}; `resume {id}` continues it."),
                _ => bail!("{msg}."),
            }
        }
    }
}

/// The subscription state of `attach`, apart from the socket and the terminal so it can be
/// driven by tests.
struct Follower {
    job: JobId,
    next_req: u64,
    /// The `subscribe` request whose stream is being read.
    sub_req: u64,
    /// The `list` request sent after it, whose reply marks the stream's end.
    end_req: u64,
    /// The newest event seen, to subscribe again after it and to skip repeats.
    last_seq: Option<u64>,
    last_t: Duration,
    /// Show only the latest totals of each batch: for the classic bar, whose speed is
    /// wall-clock, so a replayed history would only distort it, and which shows no files.
    latest_only: bool,
}

impl Follower {
    fn new(job: JobId, next_req: u64, latest_only: bool) -> Self {
        Follower {
            job,
            next_req,
            sub_req: 0,
            end_req: 0,
            last_seq: None,
            last_t: Duration::ZERO,
            latest_only,
        }
    }

    /// Subscribes from after the newest event seen, then sends the end-marking `list`.
    fn subscribe(&mut self, w: &mut impl Write) -> Result<()> {
        let from_seq = self.last_seq.map_or(0, |s| s + 1);
        self.sub_req = send_request(w, &mut self.next_req, Op::Subscribe { job: self.job.clone(), from_seq })?;
        self.end_req = send_request(w, &mut self.next_req, Op::List { all: true })?;
        Ok(())
    }

    /// Follows the job until its stream ends or the user detaches. `before_end` runs before the
    /// view's final frame (to give the terminal back).
    fn run(
        &mut self,
        w: &mut impl Write,
        rx: &Receiver<Msg>,
        view: &dyn View,
        before_end: impl FnOnce(),
    ) -> Result<Outcome> {
        self.subscribe(w)?;
        let mut subscribed = false;
        let mut stalled_resubscribes = 0;
        loop {
            // Take everything already waiting as one batch: a history arrives at once and is
            // drawn in one go; live events come one or a few at a time.
            let first = rx.recv().map_err(|_| anyhow!("connection to cpvd lost"))?;
            let mut msgs = vec![first];
            msgs.extend(rx.try_iter());
            let mut batch = Vec::new();
            let mut end = None;
            for msg in msgs {
                match msg {
                    Msg::Line(Incoming::Event(ev)) => {
                        if self.last_seq.is_some_and(|s| ev.seq <= s) {
                            continue;
                        }
                        self.last_seq = Some(ev.seq);
                        stalled_resubscribes = 0;
                        let t = Duration::from_millis(ev.t);
                        self.last_t = self.last_t.max(t);
                        if let Some(e) = display_event(&ev.kind) {
                            batch.push((t, e));
                        }
                    }
                    Msg::Line(Incoming::Reply(r)) if r.req == Some(self.sub_req) => {
                        if r.ok {
                            subscribed = true;
                        } else if !subscribed {
                            bail!("cannot attach to job {}: {}", self.job, r.error.unwrap_or_default());
                        } else {
                            // Dropped by the daemon as too slow: pick up after the newest event.
                            stalled_resubscribes += 1;
                            if stalled_resubscribes > 3 {
                                bail!("cpvd keeps dropping the subscription: {}", r.error.unwrap_or_default());
                            }
                            self.subscribe(w)?;
                        }
                    }
                    Msg::Line(Incoming::Reply(r)) if r.req == Some(self.end_req) => {
                        let jobs = r.into_result().map_err(|e| anyhow!(e))?.jobs.unwrap_or_default();
                        end = Some(Outcome::Ended(jobs.into_iter().find(|j| j.id == self.job)));
                        break;
                    }
                    // Replies to requests superseded by a new subscription.
                    Msg::Line(Incoming::Reply(_)) => {}
                    Msg::Lost(e) => bail!("{e}"),
                    Msg::Detach => {
                        end = Some(Outcome::Detached);
                        break;
                    }
                }
            }
            if self.latest_only {
                batch = latest_totals(batch);
            }
            view.replay(&mut batch.into_iter());
            if let Some(end) = end {
                before_end();
                view.apply(self.last_t, &Event::End(end.ending()));
                return Ok(end);
            }
        }
    }
}

/// The display event for a job event; `None` for kinds the views do not show.
fn display_event(kind: &EventKind) -> Option<Event> {
    Some(match kind {
        EventKind::Progress { bytes, total, files_done } => {
            Event::Progress { bytes: *bytes, total: *total, files_done: *files_done }
        }
        EventKind::ScanDone { files, bytes } => Event::ScanDone { files: *files, bytes: *bytes },
        EventKind::FileStart { path, size } => Event::FileStart { path: path.clone(), size: *size },
        EventKind::FileEnd { path, size, elapsed_ms } => Event::FileEnd {
            path: path.clone(),
            size: *size,
            elapsed: Duration::from_millis(*elapsed_ms),
        },
        EventKind::Job { .. }
        | EventKind::State { .. }
        | EventKind::Skipped { .. }
        | EventKind::Error { .. }
        | EventKind::Unknown => return None,
    })
}

/// Of a batch of events, only the last `scan_done` and the last `progress`: the totals so far, without
/// replaying the run's pace.
fn latest_totals(batch: Vec<(Duration, Event)>) -> Vec<(Duration, Event)> {
    let scan = batch.iter().rposition(|(_, e)| matches!(e, Event::ScanDone { .. }));
    let prog = batch.iter().rposition(|(_, e)| matches!(e, Event::Progress { .. }));
    batch
        .into_iter()
        .enumerate()
        .filter(|(i, _)| Some(*i) == scan || Some(*i) == prog)
        .map(|(_, e)| e)
        .collect()
}

/// Watches the keyboard for `q` or Ctrl-C (detach) with the terminal in raw mode; dropping it
/// stops the watch and restores the terminal.
struct KeyWatch {
    stop: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

impl KeyWatch {
    fn start(tx: Sender<Msg>) -> Result<KeyWatch> {
        use ratatui::crossterm::event::{self, Event as TermEvent, KeyCode, KeyEventKind, KeyModifiers};

        ratatui::crossterm::terminal::enable_raw_mode()?;
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let thread = thread::spawn(move || {
            while !flag.load(Ordering::Relaxed) {
                // Poll with a timeout rather than block in read(), so the graph's cursor-position
                // query (which needs the same event reader) is never held up for long.
                match event::poll(Duration::from_millis(100)) {
                    Ok(true) => {}
                    Ok(false) => continue,
                    Err(_) => return,
                }
                let Ok(TermEvent::Key(k)) = event::read() else { continue };
                let ctrl_c = k.code == KeyCode::Char('c') && k.modifiers.contains(KeyModifiers::CONTROL);
                if k.kind == KeyEventKind::Press && (k.code == KeyCode::Char('q') || ctrl_c) {
                    let _ = tx.send(Msg::Detach);
                    return;
                }
            }
        });
        Ok(KeyWatch { stop, thread: Some(thread) })
    }
}

impl Drop for KeyWatch {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
        let _ = ratatui::crossterm::terminal::disable_raw_mode();
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::net::UnixListener;
    use std::sync::Mutex;
    use std::time::Instant;

    use cpv_proto::Event as ProtoEvent;
    use cpv_proto::history::HistoryReader;
    use cpvd::{Daemon, DaemonConfig};
    use tempfile::TempDir;

    use super::*;

    const TIMEOUT: Duration = Duration::from_secs(20);

    /// A cpvd running in this process on a socket in a temporary directory.
    struct TestDaemon {
        tmp: TempDir,
        sock: PathBuf,
    }

    impl TestDaemon {
        fn start(start_paused: bool) -> TestDaemon {
            let tmp = TempDir::new().unwrap();
            let sock = tmp.path().join("run/cpvd.sock");
            let listener: UnixListener = cpvd::server::bind(&sock).unwrap();
            let cfg = DaemonConfig { state_dir: tmp.path().join("state"), max_age: None, start_paused };
            let daemon = Daemon::open(cfg).unwrap();
            thread::spawn(move || cpvd::server::serve(daemon, listener));
            TestDaemon { tmp, sock }
        }

        fn conn(&self) -> Conn {
            Conn::connect(&self.sock).unwrap()
        }

        /// A source tree of two files and an absent destination.
        fn tree(&self) -> (PathBuf, PathBuf) {
            let src = self.tmp.path().join("src");
            fs::create_dir_all(&src).unwrap();
            fs::write(src.join("one"), vec![1u8; 300_000]).unwrap();
            fs::write(src.join("two"), vec![2u8; 200_000]).unwrap();
            (src, self.tmp.path().join("dest"))
        }

        fn start_job(&self, src: &Path, dest: &Path) -> JobId {
            let spec = JobSpec {
                mode: Mode::Copy,
                sources: vec![src.to_path_buf()],
                dest: dest.to_path_buf(),
                options: Options::default(),
                origin: Some("test".into()),
            };
            self.conn().call(Op::Start(spec)).unwrap().job.unwrap()
        }

        fn state(&self, id: &JobId) -> JobState {
            let jobs = self.conn().call(Op::List { all: true }).unwrap().jobs.unwrap();
            jobs.into_iter().find(|j| &j.id == id).unwrap().state
        }

        fn wait_for(&self, id: &JobId, want: JobState) {
            let start = Instant::now();
            while self.state(id) != want {
                assert!(start.elapsed() < TIMEOUT, "job {id} never became {want:?}");
                thread::sleep(Duration::from_millis(20));
            }
        }

        /// The job's history mapped to display events, as a replay should show it.
        fn history(&self, id: &JobId) -> Vec<(Duration, Event)> {
            let dir = self.tmp.path().join("state/jobs").join(id.as_str());
            HistoryReader::open(&dir)
                .unwrap()
                .map(Result::unwrap)
                .filter_map(|e: ProtoEvent| display_event(&e.kind).map(|d| (Duration::from_millis(e.t), d)))
                .collect()
        }
    }

    /// A view that records what it is shown.
    #[derive(Default)]
    struct Recording(Mutex<Vec<(Duration, Event)>>);

    impl View for Recording {
        fn apply(&self, t: Duration, ev: &Event) {
            self.0.lock().unwrap().push((t, ev.clone()));
        }
    }

    /// Follows `id` on a fresh connection the way `attach` does, without a terminal.
    fn follow(d: &TestDaemon, id: &JobId, collapse: bool) -> (Outcome, Vec<(Duration, Event)>) {
        let Conn { mut reader, mut writer, next_req } = d.conn();
        let (tx, rx) = unbounded();
        thread::spawn(move || {
            while let Ok(Some(line)) = read_incoming(&mut reader) {
                if tx.send(Msg::Line(line)).is_err() {
                    return;
                }
            }
            let _ = tx.send(Msg::Lost("closed".into()));
        });
        let view = Recording::default();
        let mut f = Follower::new(id.clone(), next_req, collapse);
        let outcome = f.run(&mut writer, &rx, &view, || {}).unwrap();
        (outcome, view.0.into_inner().unwrap())
    }

    fn ended_state(o: &Outcome) -> JobState {
        match o {
            Outcome::Ended(Some(s)) => s.state,
            other => panic!("not ended with a summary: {other:?}"),
        }
    }

    #[test]
    fn attach_to_ended_job_replays_history_and_returns() {
        let d = TestDaemon::start(false);
        let (src, dest) = d.tree();
        let id = d.start_job(&src, &dest);
        d.wait_for(&id, JobState::Completed);

        // Without an end marker this would wait for ever: the daemon keeps the connection.
        let (outcome, shown) = follow(&d, &id, false);
        assert_eq!(ended_state(&outcome), JobState::Completed);
        let mut want = d.history(&id);
        assert!(want.iter().any(|(_, e)| matches!(e, Event::FileEnd { .. })), "{want:?}");
        want.push((want.last().unwrap().0, Event::End(Ending::Completed)));
        // The end comes at the newest event's time, which may be a non-display event's.
        assert_eq!(shown.len(), want.len());
        assert_eq!(shown[..shown.len() - 1], want[..want.len() - 1]);
        assert_eq!(shown.last().unwrap().1, Event::End(Ending::Completed));
        assert_eq!(fs::read(dest.join("one")).unwrap().len(), 300_000);
    }

    #[test]
    fn attach_follows_a_live_job_to_its_end() {
        let d = TestDaemon::start(true);
        let (src, dest) = d.tree();
        let id = d.start_job(&src, &dest);
        d.wait_for(&id, JobState::Paused);

        let resumer = {
            let sock = d.sock.clone();
            let id = id.clone();
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(200));
                Conn::connect(&sock).unwrap().call(Op::Resume { job: id }).unwrap();
            })
        };
        let (outcome, shown) = follow(&d, &id, false);
        resumer.join().unwrap();
        assert_eq!(ended_state(&outcome), JobState::Completed);
        let want = d.history(&id);
        assert_eq!(shown[..shown.len() - 1], want[..]);
        assert_eq!(shown.last().unwrap().1, Event::End(Ending::Completed));
    }

    #[test]
    fn attach_to_cancelled_job_reports_it() {
        let d = TestDaemon::start(true);
        let (src, dest) = d.tree();
        let id = d.start_job(&src, &dest);
        d.wait_for(&id, JobState::Paused);
        d.conn().call(Op::Cancel { job: id.clone() }).unwrap();
        d.wait_for(&id, JobState::Cancelled);
        let (outcome, shown) = follow(&d, &id, false);
        assert_eq!(ended_state(&outcome), JobState::Cancelled);
        assert_eq!(shown.last().unwrap().1, Event::End(Ending::Cancelled));
    }

    #[test]
    fn classic_bar_gets_only_the_latest_totals() {
        let d = TestDaemon::start(false);
        let (src, dest) = d.tree();
        let id = d.start_job(&src, &dest);
        d.wait_for(&id, JobState::Completed);
        let (_, shown) = follow(&d, &id, true);
        assert!(shown.iter().all(|(_, e)| !matches!(e, Event::FileStart { .. } | Event::FileEnd { .. })));
        assert!(matches!(shown[shown.len() - 2].1, Event::Progress { bytes: 500_000, .. }), "{shown:?}");
    }

    #[test]
    fn attach_to_unknown_job_fails() {
        let d = TestDaemon::start(false);
        let Conn { mut reader, mut writer, next_req } = d.conn();
        let (tx, rx) = unbounded();
        thread::spawn(move || {
            while let Ok(Some(line)) = read_incoming(&mut reader) {
                let _ = tx.send(Msg::Line(line));
            }
        });
        let mut f = Follower::new(JobId::new(20000101, 1), next_req, false);
        let err = f.run(&mut writer, &rx, &Recording::default(), || {}).unwrap_err();
        assert!(err.to_string().contains("cannot attach"), "{err}");
    }

    /// A subscription the daemon drops as too slow (an error reply after its events) is taken
    /// up again after the newest event seen, and events repeated by the new stream are skipped.
    #[test]
    fn dropped_subscription_resumes_after_last_event() {
        let id = JobId::new(20261208, 7);
        let (tx, rx) = unbounded();
        let ev = |seq, t| {
            Msg::Line(Incoming::Event(ProtoEvent::new(seq, t, EventKind::Progress { bytes: seq, total: 9, files_done: 0 })))
        };
        let reply = |req, ok: bool| {
            Msg::Line(Incoming::Reply(if ok { Reply::ok(req) } else { Reply::err(Some(req), "subscriber too slow") }))
        };
        // First subscription: req 1 (subscribe) and 2 (end marker).
        tx.send(reply(1, true)).unwrap();
        tx.send(ev(0, 0)).unwrap();
        tx.send(ev(1, 50)).unwrap();
        tx.send(reply(1, false)).unwrap();
        // The old marker's reply comes before the new subscription's and must be ignored.
        tx.send(Msg::Line(Incoming::Reply(Reply::jobs(2, vec![])))).unwrap();
        tx.send(reply(3, true)).unwrap();
        tx.send(ev(1, 50)).unwrap();
        tx.send(ev(2, 100)).unwrap();
        tx.send(Msg::Line(Incoming::Reply(Reply::jobs(4, vec![])))).unwrap();

        let mut sent = Vec::new();
        let view = Recording::default();
        let outcome = Follower::new(id.clone(), 1, false).run(&mut sent, &rx, &view, || {}).unwrap();
        assert_eq!(outcome, Outcome::Ended(None));

        let reqs: Vec<Request> = String::from_utf8(sent)
            .unwrap()
            .lines()
            .map(|l| cpv_proto::decode(l).unwrap())
            .collect();
        assert_eq!(reqs[2].op, Op::Subscribe { job: id, from_seq: 2 });
        let bytes: Vec<u64> = view
            .0
            .into_inner()
            .unwrap()
            .iter()
            .filter_map(|(_, e)| match e {
                Event::Progress { bytes, .. } => Some(*bytes),
                _ => None,
            })
            .collect();
        assert_eq!(bytes, [0, 1, 2]);
    }

    #[test]
    fn detach_leaves_the_job_running() {
        let d = TestDaemon::start(true);
        let (src, dest) = d.tree();
        let id = d.start_job(&src, &dest);
        d.wait_for(&id, JobState::Paused);
        let Conn { mut reader, mut writer, next_req } = d.conn();
        let (tx, rx) = unbounded();
        let line_tx = tx.clone();
        thread::spawn(move || {
            while let Ok(Some(line)) = read_incoming(&mut reader) {
                let _ = line_tx.send(Msg::Line(line));
            }
        });
        tx.send(Msg::Detach).unwrap();
        let view = Recording::default();
        let outcome = Follower::new(id.clone(), next_req, false).run(&mut writer, &rx, &view, || {}).unwrap();
        assert_eq!(outcome, Outcome::Detached);
        assert_eq!(view.0.into_inner().unwrap().last().unwrap().1, Event::End(Ending::Detached));
        drop(writer);
        assert_eq!(d.state(&id), JobState::Paused);
    }

    #[test]
    fn simple_requests_reach_the_daemon() {
        let d = TestDaemon::start(true);
        let (src, dest) = d.tree();
        let id = d.start_job(&src, &dest);
        d.wait_for(&id, JobState::Paused);
        let err = d.conn().call(Op::Forget { job: id.clone() }).unwrap_err();
        assert!(err.to_string().contains("only ended jobs"), "{err}");
        d.conn().call(Op::Cancel { job: id.clone() }).unwrap();
        d.wait_for(&id, JobState::Cancelled);
        d.conn().call(Op::Forget { job: id.clone() }).unwrap();
        let jobs = d.conn().call(Op::List { all: true }).unwrap().jobs.unwrap();
        assert!(jobs.is_empty());
    }

    #[test]
    fn start_spec_makes_paths_absolute_and_defaults_to_skip() {
        use clap::Parser;
        let tmp = TempDir::new().unwrap();
        fs::write(tmp.path().join("a"), b"x").unwrap();
        std::os::unix::fs::symlink("a", tmp.path().join("link")).unwrap();
        let p = |n: &str| tmp.path().join("sub/..").join(n);
        let opts = Opts::try_parse_from([
            "xcp".as_ref(), "start".as_ref(), p("link").as_os_str(), p("new").as_os_str(),
        ])
        .unwrap();
        let Some(Command::Start(args)) = &opts.command else { panic!("{opts:?}") };
        fs::create_dir(tmp.path().join("sub")).unwrap();
        let spec = start_spec(args).unwrap();
        let root = tmp.path().canonicalize().unwrap();
        // The symlink stays a link; the destination need not exist.
        assert_eq!(spec.sources, [root.join("link")]);
        assert_eq!(spec.dest, root.join("new"));
        assert_eq!(spec.options.conflict, Conflict::Skip);
        assert_eq!(spec.origin.as_deref(), Some("cli"));
        spec.validate().unwrap();
        assert_eq!(spec.mode, Mode::Copy);
        let mv = Opts::try_parse_from([
            "xcp".as_ref(), "start".as_ref(), "--move".as_ref(), p("a").as_os_str(), p("new").as_os_str(),
        ])
        .unwrap();
        let Some(Command::Start(args)) = &mv.command else { panic!("{mv:?}") };
        let spec = start_spec(args).unwrap();
        assert_eq!((spec.mode, spec.options.verify), (Mode::Move, Verify::Size));
        let mv = Opts::try_parse_from([
            "xcp".as_ref(), "start".as_ref(), "--move".as_ref(), "--verify".as_ref(), "contents".as_ref(),
            p("a").as_os_str(), p("new").as_os_str(),
        ])
        .unwrap();
        let Some(Command::Start(args)) = &mv.command else { panic!("{mv:?}") };
        assert_eq!(start_spec(args).unwrap().options.verify, Verify::Contents);
        assert!(Opts::try_parse_from(["xcp", "start", "--verify", "contents", "a", "b"]).is_err());

        let missing = Opts::try_parse_from(["xcp", "start", "/nonexistent/x", "/tmp"]).unwrap();
        let Some(Command::Start(args)) = &missing.command else { panic!() };
        assert!(start_spec(args).is_err());
    }

    #[test]
    fn subcommands_and_plain_copy_parse() {
        use clap::Parser;
        let o = Opts::try_parse_from(["xcp", "attach", "--style", "c", "20261208-0007"]).unwrap();
        assert!(matches!(&o.command, Some(Command::Attach { id: Some(i), .. }) if i == "20261208-0007"));
        assert_eq!(o.style, crate::graph::GraphStyle::C);
        let o = Opts::try_parse_from(["xcp", "-r", "a", "b"]).unwrap();
        assert!(o.command.is_none());
        assert_eq!(o.paths, ["a", "b"]);
        assert!(Opts::try_parse_from(["xcp", "start", "--conflict", "ask", "a", "b"]).is_err());
        assert!(Opts::try_parse_from(["xcp", "start", "a"]).is_err());
    }

    #[test]
    fn newest_running_prefers_a_moving_job() {
        let job = |n, state| JobSummary {
            id: JobId::new(20261208, n),
            spec: JobSpec {
                mode: Mode::Copy,
                sources: vec!["/a".into()],
                dest: "/b".into(),
                options: Options::default(),
                origin: None,
            },
            state,
            files_total: None,
            bytes_total: Some(200),
            files_done: 0,
            bytes_done: 50,
            skipped: 0,
            errors: 0,
            speed: None,
            eta: None,
            created: "2026-12-08T00:00:00Z".into(),
            started: None,
            ended: None,
        };
        let jobs = [job(1, JobState::Running), job(2, JobState::Running), job(3, JobState::Queued), job(4, JobState::Interrupted)];
        assert_eq!(pick_newest_running(&jobs), Some(JobId::new(20261208, 2)));
        assert_eq!(pick_newest_running(&jobs[2..]), Some(JobId::new(20261208, 3)));
        assert_eq!(pick_newest_running(&jobs[3..]), None);
        assert!(job_line(&jobs[0]).contains(" 25% "), "{}", job_line(&jobs[0]));
    }
}
