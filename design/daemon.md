# Daemonised copies: existing transfer daemon or own `cpvd`

Status: proposal for #1, awaiting James's approval. No code has changed.

## Goal

Other programs start copies and moves. The first is the Nautilus extension in `~/doc/dev/nautilus-up`,
which only flags a new operation. The copies must keep running after the program that started them
exits. cpv lists the jobs, attaches to them and draws the progress bar and the speed-against-progress
graph (`src/graph.rs`), locally or over ssh. As with transmission, a daemon owns the jobs and clients
start, watch, pause and cancel them.

What the graph needs from a back end, judged against the `StatusUpdate` events cpv already consumes
(`libxcp/src/feedback.rs`, `src/main.rs:172-176`):

- bytes copied as a stream fine enough to sample at 50 ms (`SAMPLE_INTERVAL` in `src/graph.rs`);
- the final totals once the scan finishes (`ScanDone`);
- per-file start and end with sizes and elapsed time (`FileStart`, `FileEnd`), for the current-file
  line and the per-file speed;
- for `attach` to a job that is already running: the whole history from the start, so the graph is
  redrawn complete, not only from the moment of attaching.

## Constraints on this machine

- **Linger is off**: `loginctl show-user james -p Linger` gives `Linger=no` (checked 2026-12-08). A
  `systemd --user` service, which is what any option below runs as, is stopped at logout, and so are
  the copies it is running. For copies to survive logout James has to set
  `users.users.james.linger = true;` in `/etc/nixos` (a system change; James decided on 2026-12-08 to enable it). Without it,
  jobs still survive Nautilus or the terminal closing, but not logout.
- **Impermanence**: `/` and most of `$HOME` are wiped on boot. Daemon state and job history go under
  `~/.cache/cpv/` (persisted). The socket goes in `$XDG_RUNTIME_DIR` (tmpfs, which is right for a
  socket).
- **Nautilus shows no progress for its own copies** (checked in nautilus-up). Only jobs started
  through the daemon are visible to cpv.

## 1. Survey of existing tools

Versions and licences were measured with `nix eval nixpkgs#<pkg>.version` and `.meta.license` on
2026-12-08. rclone claims were checked against the rclone v1.76.0 source; paths are relative to
github.com/rclone/rclone at that tag.

| Tool | Runs detached / API | Progress granularity | Move semantics | Conflicts | Pause / resume / cancel | Survives daemon restart | reflink / copy_file_range / sparse | systemd --user | nixpkgs, licence, upkeep |
|---|---|---|---|---|---|---|---|---|---|
| **rclone rcd** | Yes. HTTP rc API with `_async=true` on `sync/copy`, `sync/move`, `operations/copyfile`, `operations/movefile` (`fs/rc/jobs/job.go:222-240`). | Polling only, no event push (no SSE or websocket in `fs/rc`, `lib/http`). `core/stats` per group: bytes, totalBytes, average speed, eta, and `transferring[]` per file (`fs/accounting/stats_groups.go:74-150`). `core/transferred`: last 100 finished files with `started_at`/`completed_at` (`fs/accounting/transfer.go:16-26`, `stats.go:29`). totalBytes grows while listing (`stats.go:334`) unless `--check-first`. | Same fs: `os.Rename` (`backend/local/local.go:1147`). Cross-fs: copy, verify size and hash, then delete (`fs/operations/operations.go:506-529`, `copy.go:290-300`). | Overwrite if size or mtime differ, skip identical; `--ignore-existing`, `--update`, `--backup-dir`, `--suffix`, `--immutable`, set per call with `_config` (`fs/rc/context.go:90-102`). No ask-per-conflict over rc (`--interactive` prompts on rclone's own tty). | `job/stop`, `job/stopgroup` cancel. **No pause**; only global `core/bwlimit` (`fs/accounting/token_bucket.go:245`). | **No.** Jobs live in memory, ids restart at 1 (`job.go:405-406`); finished jobs expire after 60 s (`fs/rc/rc.go:82-84`). | **No reflink** on Linux (clone only on macOS APFS, `backend/local/clone_darwin.go`). Plain `io.Copy` through accounting and hash wrappers (`local.go:1831`), single stream by default. **Holes not preserved**: dest is preallocated (`local.go:1808`). Metadata with `-M` (`backend/local/metadata.go`). | `--rc-addr` takes a unix socket and systemd socket activation (`lib/http/server.go:103-113, 411-414`). No official unit. | 1.76.0, MIT, active (minor release every 3-4 months, v1.76.0 on 2026-11-06). |
| **pueue** (`pueued`) | Yes. Generic task queue; the copy is a child command (README: https://github.com/Nukesor/pueue). | **None of its own**: captures task stdout/stderr to logs; progress must be parsed from the child's output. | That of the command it runs. | That of the command. | SIGSTOP/SIGCONT, kill (`pueue/src/process_helper/unix.rs`). | Queue yes (JSON state); **running tasks become `Done(Killed)`** after a restart (`pueue/src/daemon/internal_state/state.rs`). | That of the command. | Ships `utils/pueued.service`. | 4.0.4, MIT, active (v4.0.5 2026-11-18 upstream). |
| **KIO / KJob, kuiserver** | **No.** `KIO::CopyJob` runs in the calling app's process (https://invent.kde.org/frameworks/kio/-/blob/master/src/core/worker.cpp); `org.kde.JobViewServer` only displays jobs and cannot start them (`libnotificationmanager/dbus/org.kde.JobViewServer.xml`). | Bytes, files, dirs, per-file `copying`/`copyingDone`. | Rename first, then copy+delete (`src/core/copyjob.cpp`). | Rename/Skip dialogs. | Suspend, kill. | No. | FICLONE, copy_file_range, sendfile (`src/kioworkers/file/file_unix_copy.cpp`); sparse unverified. | n/a (no daemon). | kio 6.26.0, LGPL/BSD, active; pulls in KDE frameworks. |
| **GIO / GVFS, Nautilus** | **No.** `g_file_copy` runs in-process for local files and copies one file (no recursion); gvfsd is for remote schemes (unverified). Nautilus `org.gnome.Nautilus.FileOperations2` has `CopyURIs`/`MoveURIs` but no progress, list or cancel, and the job runs inside Nautilus (`data/dbus-interfaces2.xml`). | Per-file bytes callback on the caller's main context (https://docs.gtk.org/gio/method.File.copy_async.html). | Native rename, else copy+delete (`gio/gfile.c`). | OVERWRITE/BACKUP flags or fail. | Cancel via GCancellable; no pause. | No. | btrfs clone, copy_file_range, splice; no SEEK_HOLE handling found (`gio/gfile.c`). | n/a. | glib 2.88.3 / gvfs 1.60.3, LGPL, active. |
| **Ultracopier** | Partly: `ultracopier cp/mv` and the catchcopy socket hand jobs to a running tray GUI, but replies are only finished/canceled, no progress (`plugins/Listener/catchcopy-v0002/.../ServerCatchcopy.cpp`, https://github.com/alphaonex86/Ultracopier). | Inside the GUI only. | GUI. | GUI dialogs. | GUI (unverified). | No. | Unverified. | Needs a GUI session; no headless mode. | **Not in nixpkgs**; GPL-3.0; last commit 2026-11-05. |
| **rsync under a runner** (pueue or `systemd-run --user`) | Via the runner. `rsyncd` serves the rsync protocol; it is not a job runner (https://download.samba.org/pub/rsync/rsync.1). | `--info=progress2`: total bytes, rate, `xfr#`, `to-chk`; per-file names via `--out-format`. Parsed from text. | `--remove-source-files`: copy then delete per file; **never renames** on the same fs. | `--ignore-existing`, `--update`, `--backup`. | SIGSTOP/SIGCONT/kill via the runner. | Re-run resumes with `--partial`/`--append-verify`. | `--sparse` yes; no reflink or copy_file_range (unverified). | Via the runner. | 3.5.2, GPL-3.0+, active. |
| **systemd-run --user** (transient units as the runner) | Yes, each job a transient unit; survives the client closing (https://www.freedesktop.org/software/systemd/man/latest/systemd-run.html). | Whatever the job writes to the journal. | Of the command. | Of the command. | `systemctl --user freeze/thaw` (cgroup freezer), `stop`. | No: units are lost when the user manager restarts (logout without linger). | Of the command. | Native. | systemd. |
| **Others** | `progress` (Xfennec, 0.17, GPL-3.0) only watches running `cp`/`mv` through `/proc` fd offsets, no control. mc and Double Commander background jobs live in their own process (unverified). `fcp` (0.2.2) and uutils `cp` are one-shot copiers, no daemon. | | | | | | | | |

### Verdict on each as a back end cpv only fronts

- **rclone rcd** is the only real job daemon with live progress for local paths. It loses on the
  things cpv is for: no reflink or copy_file_range on Linux, sparse files come out fully allocated,
  no per-job pause, no persistence of jobs, and progress only by polling, with the per-file history
  capped at the last 100 files. `attach` could not redraw the full graph after the fact unless cpv
  ran its own poller and recorder, which is a daemon of its own.
- **pueue** and **systemd-run** are runners, not copiers: they would supply detachment and
  pause/cancel, but cpv would still be the copy engine and would have to stream progress through log
  text. A running pueue task is killed by a daemon restart anyway.
- **KIO, GIO/Nautilus, Ultracopier, progress, mc**: not usable; the copy runs in the client's process
  or there is no progress API.

## 2. Option "own daemon": `cpvd` on libxcp

### Shape

- `cpvd`: a long-running process, a `systemd --user` service started on demand by a socket unit
  (`cpvd.socket`, listening on `$XDG_RUNTIME_DIR/cpv/cpvd.sock`). Runs each job on its own threads
  with libxcp's drivers, so reflink, copy_file_range and sparse copies (`libfs/`) work as in `xcp`.
- `cpv` client subcommands, all of which talk to the socket:
  - `cpv start [--move] [--conflict skip|skip-identical|overwrite|backup|abort] SRC... DEST` (default
    `skip`): queue a job, print its
    id, return at once. `--wait` attaches instead.
  - `cpv jobs [--all] [--json]`: list jobs with state, percent, speed and ETA.
  - `cpv attach [ID]`: replay the job's history and then follow it live with the existing bar or
    graph styles (`--graph a|b|c`); detaching (`q` or Ctrl-C) leaves the job running. Without an ID,
    the newest running job.
  - `cpv pause ID`, `cpv resume ID`, `cpv cancel ID`, `cpv forget ID` (drop finished history).
  - Plain `cpv SRC DEST` stays the in-process copy it is now, so nothing breaks without the daemon.
- **Over ssh** nothing extra is needed: `ssh host cpv attach` runs the client on the host, which
  talks to that host's local socket. The daemon never listens on the network, so there is no auth
  to add; the socket is mode 0600 in a per-user runtime dir, and `SO_PEERCRED` is checked to be the
  same uid.

### Wire protocol

Newline-delimited JSON over the unix socket. Every message carries `"v": 1`; a client that sees a
higher major version says so and stops. JSON is chosen over D-Bus or a binary format because the
Nautilus extension (Python) and debugging (`socat`) can speak it with no library, and over D-Bus
because D-Bus would need a session bus, which an ssh login may not have.

Requests (client to daemon), each with a client-chosen `"req"` id echoed in the reply:

```json
{"v":1,"req":1,"op":"start","mode":"copy","sources":["/a/x","/a/y"],"dest":"/b",
 "options":{"conflict":"skip","reflink":"auto","fsync":false,"driver":"parfile"},
 "origin":"nautilus"}
{"v":1,"req":2,"op":"list","all":false}
{"v":1,"req":3,"op":"subscribe","job":"20261208-0007","from_seq":0}
{"v":1,"req":4,"op":"pause","job":"20261208-0007"}
{"v":1,"req":5,"op":"resume","job":"20261208-0007"}
{"v":1,"req":6,"op":"cancel","job":"20261208-0007"}
{"v":1,"req":7,"op":"forget","job":"20261208-0007"}
```

Replies: `{"v":1,"req":1,"ok":true,"job":"20261208-0007"}` or `{"v":1,"req":1,"ok":false,"error":"..."}`.
`list` returns a summary per job (id, mode, sources, dest, state, totals, bytes done, speed, eta,
created/started/ended times). `subscribe` streams the job's events from `from_seq` (0 = all history)
and then live, until the job ends or the client disconnects. A subscriber more than 4096 events
behind is dropped: its stream ends with an error reply for the subscribe's `req`
(`subscriber too slow: subscribe again with from_seq N`), and the connection takes requests again.
A client that stops reading for 30 s is disconnected.

A connection's requests are handled one at a time, in the order sent, and each is answered before the
next is read. A client may pipeline requests (send several before reading). A request sent after
`subscribe` is answered only after that stream ends: after its last event, or after the too-slow error
reply. A client can therefore find the end of a replay by sending e.g. `list` right after `subscribe`
(`cpv attach` does). To watch a stream while making other requests, use a second connection.

### Event format (also the on-disk history)

One event per line, each with a sequence number and a time in milliseconds since the job started,
so a replay draws the graph exactly as it was drawn live:

```json
{"v":1,"seq":0,"t":0,"ev":"job","id":"20261208-0007","mode":"copy","sources":["/a/x"],"dest":"/b","options":{...},"created":"2026-12-08T14:03:11Z"}
{"v":1,"seq":1,"t":2,"ev":"state","state":"running"}
{"v":1,"seq":2,"t":40,"ev":"file_start","path":"/a/x/big.iso","size":4700000000}
{"v":1,"seq":3,"t":50,"ev":"progress","bytes":52428800,"total":4700000000,"files_done":0}
{"v":1,"seq":4,"t":180,"ev":"scan_done","files":1234,"bytes":9800000000}
{"v":1,"seq":5,"t":9100,"ev":"file_end","path":"/a/x/big.iso","size":4700000000,"elapsed_ms":9060}
{"v":1,"seq":6,"t":9100,"ev":"skipped","path":"/a/x/old.txt","reason":"exists"}
{"v":1,"seq":7,"t":9200,"ev":"error","path":"/a/x/bad","msg":"Permission denied (os error 13)"}
{"v":1,"seq":8,"t":20400,"ev":"state","state":"completed"}
```

- `progress` replaces libxcp's raw `Copied(n)` and `Size(n)`: the daemon accumulates them and writes
  one `progress` record (cumulative bytes copied and bytes known so far) every 50 ms while bytes
  move, the same as the graph's `SAMPLE_INTERVAL` (`src/graph.rs`), so a replay samples exactly
  what a live view samples. That bounds the history at about 72,000 lines (roughly 5 MB before
  gzip) an hour however small the blocks are. `progress` carries cumulative values, so a client that
  joins mid-stream needs no earlier `progress` to be right.
- `file_start`/`file_end` are kept one per file. For trees of millions of tiny files this is the
  bulk of the history; the log is written through a buffered writer and gzipped when the job ends
  (`events.jsonl.gz`).
- New event kinds may be added within `v: 1`; clients ignore kinds they do not know. Renaming or
  removing a field bumps `v`.
- Paths (`sources`, `dest`, `path`, in requests, events and `list` summaries) are JSON strings when
  they are valid UTF-8. A file name in another encoding (`café.flac` in Latin-1, common in old music
  libraries) is carried losslessly as its raw bytes instead: `"path":{"bytes":[47,97,47,99,97,102,233]}`
  is `/a/caf\xe9`. Readers accept both forms; a client shows such a path lossily
  (`to_string_lossy`).
- Each history line is encoded whole before it is written, so an event that cannot be encoded
  never leaves a partial line behind.

### Job lifecycle

```
queued -> scanning/running -> completed
              |   ^       \-> failed      (error that stops the job)
              v   |        \-> cancelled  (cpv cancel)
             paused
running/paused at daemon stop or crash -> interrupted
```

- Jobs run one at a time per destination device by default, the rest wait in `queued` (copies to the
  same disk in parallel only make both slower); jobs to different devices run concurrently.
- Per-file errors are logged as `error` events with the file's path and the job goes on (libxcp
  keep-going mode); the job ends `completed` with an error count (`errors` in its summary), or
  `failed` if it could not go on at all (destination missing, disk full, an `abort` conflict). The
  error that stopped it is an `error` event too. A move whose copy had failed files deletes the
  sources of the files that copied, like `mv`, keeps the failed ones (and the directories holding
  them) and ends `completed` with one error per failed file.
- **Daemon restart**: queued jobs stay queued and start again. Jobs that were running or paused
  become `interrupted` (the history says how far they got). `cpv resume ID` on an interrupted job
  starts it again with its own conflict policy, except for the files its earlier runs started (their
  `file_start` events, written before the file is opened): those are handled with `skip-identical`
  (same size and mtime as the source), so finished files are not copied twice and the partial file
  is redone. A target identical to its source (a directory, the same symlink, a file of the same size
  and mtime) is not a conflict on resume either, as the interrupted run may have made it; so a resumed
  `abort` job does not stop at its own directories. Small gap: with `backup`, `file_start` comes just
  before the existing file is moved aside, so a crash between the two leaves that file to be
  overwritten on resume. Special files (FIFOs) get no `file_start` either, so a resumed `abort` job
  can stop at one the interrupted run made.
- **Cancel** stops the workers at the next block and removes the partially written current file(s);
  files already finished stay. For a move, sources are deleted only after the whole copy finished
  (all files copied or, as above, failed), so a cancelled move never loses data.

### State on disk

```
~/.cache/cpv/
  jobs/<id>/events.jsonl[.gz]   history (the event stream above)
  jobs/<id>/job.json            current summary, rewritten on each state change (atomic rename)
  queue.json                    ordered list of queued job ids
```

Job ids are `YYYYMMDD-NNNN`, readable and sortable. `forget` and an age limit (default 30 days,
configurable) remove old history. `~/.cache` is persisted on this machine; `$XDG_STATE_HOME`
(`~/.local/state`) would be more correct but is not on the persist list, so the path is
configurable and defaults to `~/.cache/cpv`.

### Changes libxcp needs

1. **Cancellation and pause**: a `JobControl` (an `Arc` with a cancelled flag and a pause gate,
   `Mutex<bool>` + `Condvar`) passed to the driver alongside the `StatusUpdater`. It is checked in
   `CopyHandle::copy_bytes` once per block (`libxcp/src/operations.rs`), in the `tree_walker` loop,
   and in the workers before each `Operation` (`drivers/parfile.rs`, `drivers/parblock.rs`).
   The change is **additive**: `CopyDriver` gains
   `copy_with_control(sources, dest, stats, control)`, and the existing `copy()` stays with the
   same signature as a provided method that calls it with a control that never fires. Its callers
   (`src/main.rs:160`, the doc example and test in `libxcp/src/lib.rs`) do not change.
   Cancel returns a new `XcpError::Cancelled`; the handle being written removes its partial
   destination instead of finalising it (`CopyHandle::drop` currently always finalises). Pause blocks
   at the same points, so a pause takes effect within one block (default block size). A reflink of
   a whole file is atomic and cannot be paused midway, which is fine. Plain `xcp` passes a control
   that never fires, so its behaviour does not change; Ctrl-C there could use it later.
2. **Move mode**: per top-level source, if source and destination parent are on the same device
   (`st_dev`), `rename(2)` and emit one `file_end` per renamed tree (bytes count as done at once).
   Otherwise copy the tree as now and, after the job finished without errors, delete the sources
   (files first, then directories bottom-up). In keep-going mode failed files do not stop the
   delete: their sources and the directories holding them stay, the rest is deleted. Verification before delete is an option (size always;
   checksum opt-in, it reads both sides again). A new `StatusUpdate::Renamed` is not needed if the
   rename reports `FileStart`/`FileEnd` like a copy.
3. **Conflict policy**: today `no_clobber` aborts the whole job at the first existing file
   (`tree_walker`, `operations.rs`) and `backup` renames the old file. Add a `Conflict` enum
   (`Overwrite`, `Skip`, `SkipIdentical`, `Backup`, `Abort`) to `Config`, with `no_clobber` mapping
   to `Abort` so `xcp` keeps its flags, and a `StatusUpdate::Skipped { path, reason }` event.
4. **Serialisable events**: `StatusUpdate` holds an `XcpError`, which is not serialisable. The
   daemon converts to its own wire type, so libxcp only needs the error to carry the path it
   happened on (`StatusUpdate::Error { path, err }`). No serde in libxcp.
5. **Re-entrancy**: several jobs in one process need libxcp to keep no mutable global state. The
   only global today is an immutable `OnceLock<Regex>` in `backup.rs`; config is per driver in an
   `Arc<Config>`. `backup.rs` does read `current_dir()` (line 41), which in a daemon is not the
   client's directory, so `cpv start` sends absolute, canonicalised paths and the daemon refuses
   relative ones.

### Alternatives inside this option

- **One process per job** (cpvd forks `cpv run-job ID`, which writes the history and a progress
  pipe): pause/cancel become SIGSTOP/SIGTERM and libxcp needs no control changes, and a crash only
  kills one job. But SIGSTOP freezes a copy without cleaning up the partial file, the daemon has to
  relay the stream anyway, and the history writer moves into the child. Kept as a fallback if the
  in-library control turns out to be invasive.
- **pueue or systemd-run as the runner with `cpv` as the engine**: gives detachment for free but
  progress has to go through log text and a running job does not survive the runner restarting
  either, so it saves little over the socket daemon.

## 3. Recommendation

**Build `cpvd` on libxcp** (section 2), in-library control, unix socket with JSON lines, history in
`~/.cache/cpv/jobs/`.

Why not rclone, the only serious existing daemon: fronting it would drop exactly what cpv adds over
other copiers (reflink, copy_file_range, sparse holes, `libfs/`), it cannot pause a job, its jobs and
history vanish on restart, and its 100-file transfer window and polling cannot give `attach` a full
graph without cpv recording the history itself, which is most of a daemon anyway. The other tools
either run the copy in the caller's process or have no progress at all.

Costs to be clear about: cpvd is new code to maintain (estimate: protocol crate ~300 lines, daemon
~1,500, client subcommands ~600, libxcp changes ~400), and it copies local paths only (rclone could
also reach remote storage; not a goal here).

### What the Nautilus extension calls

The extension runs, without waiting for it to finish:

```
cpv start --origin nautilus [--move] SRC... DEST
```

`cpv start` connects to `$XDG_RUNTIME_DIR/cpv/cpvd.sock`; socket activation starts `cpvd` if it is
not running. It prints the job id (or JSON with `--json`) and exits in milliseconds, so Nautilus is
never blocked and can show "queued as job 20261208-0007". The extension could equally write the
`start` request to the socket itself with Python's `socket` module; going through `cpv start` keeps
the protocol in one place. How the extension offers the action (context-menu items "Copy with cpv"
and "Move with cpv" to a chosen folder, or catching paste) is a nautilus-up issue, not a cpv one.

### Follow-up issues

Where two issues own a common path (`libxcp/`, `src/options.rs`, `Cargo.toml`, `Cargo.lock`), the
later one depends on the earlier, so they never run at the same time; the `depends` column below
already orders every such pair. Issues with disjoint paths and no dependency (A and D, then F
alongside E) can run in parallel. New crates are registered in the root `Cargo.toml` workspace
`members` by the issue that creates them, which therefore also owns `Cargo.toml` and `Cargo.lock`.

| # | Title | owns | depends |
|---|---|---|---|
| A | libxcp: job control (cancel and pause) checked per block, partial file removed on cancel; additive `copy_with_control`, `copy()` unchanged | `libxcp/` | - |
| B | libxcp: conflict policy enum and `Skipped` event; `--no-clobber` maps to `Abort` | `libxcp/`, `src/options.rs` | A |
| C | libxcp: move mode (same-device rename, else copy then delete sources after success, optional verify) | `libxcp/`, `libfs/` | B |
| D | Protocol crate `cpv-proto`: versioned requests, replies and events (serde), history reader/writer; adds it to workspace `members` | `cpv-proto/`, `Cargo.toml`, `Cargo.lock` | - |
| E | `cpvd`: socket server, job manager and queue per device, history and `job.json` in `~/.cache/cpv`, interrupted-job handling; adds it to workspace `members` | `cpvd/`, `Cargo.toml`, `Cargo.lock` | A, D |
| F | Graph and bar fed from an event stream (replayable), separate from the in-process copy | `src/graph.rs`, `src/progress.rs` | D |
| G | `cpv start/jobs/attach/pause/resume/cancel/forget` subcommands, `start` defaulting to `--conflict skip`; root package depends on `cpv-proto` | `src/main.rs`, `src/options.rs`, `src/client.rs`, `Cargo.toml`, `Cargo.lock` | B, D, E, F |
| H | Packaging: flake package for cpvd, `cpvd.service` + `cpvd.socket` user units, home-manager snippet | `flake.nix`, `contrib/systemd/` | E |
| I | Move support in cpvd and `cpv start --move` | `cpvd/`, `src/options.rs`, `src/client.rs` | C, E, G |
| - | (nautilus-up repo) "Copy/Move with cpv" actions calling `cpv start` | that repo | G, H |
| - | (James, `/etc/nixos`) set `users.users.james.linger = true` so jobs survive logout (decided) | - | H |

## Decisions (James, 2026-12-08)

1. Build our own `cpvd` on libxcp, not a front end to rclone rcd.
2. Enable linger (`users.users.james.linger = true`) so copies survive logout. James makes this
   change in `/etc/nixos` himself.
3. Transport: a unix socket with JSON lines, not D-Bus.
4. Default conflict policy for jobs started from Nautilus (and `cpv start` without `--conflict`):
   `skip`, which is non-destructive. Resuming an interrupted job keeps the job's policy and uses
   `skip-identical` only for the files the job itself started (#17). An interactive "ask" per
   conflict is not planned.
5. History lives in `~/.cache/cpv/`, which is already persisted.
