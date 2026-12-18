/*
 * Copyright © 2018, Steve Smith <tarkasteve@gmail.com>
 *
 * This program is free software: you can redistribute it and/or
 * modify it under the terms of the GNU General Public License version
 * 3 as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful, but
 * WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

//! Parallelise copying at the block level. Block-size is
//! configurable. This can have better performance for large files,
//! but has a higher overhead.

use std::cmp;
use std::ops::Range;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;

use cfg_if::cfg_if;
use crossbeam_channel as cbc;
use log::{error, info};
use blocking_threadpool::{Builder, ThreadPool};

use crate::config::Config;
use crate::control::JobControl;
use crate::drivers::{collect_join, copy_special, is_disk_full, CopyDriver, Failures};
use crate::errors::{Result, XcpError};
use crate::feedback::{StatusUpdate, StatusUpdater};
use crate::operations::{replace_link_target, CopyHandle, Operation, tree_walker};
use libfs::{copy_file_offset, map_extents, merge_extents, probably_sparse};

// ********************************************************************** //

const fn supported_platform() -> bool {
    cfg_if! {
        if #[cfg(
            any(target_os = "linux",
                target_os = "android",
                target_os = "freebsd",
                target_os = "netbsd",
                target_os = "dragonfly",
                target_os = "macos",
            ))]
        {
            true
        } else {
            false
        }
    }
}


pub struct Driver {
    config: Arc<Config>,
}

impl Driver {
    pub fn new(config: Arc<Config>) -> Result<Self> {
        if !supported_platform() {
            let msg = "The parblock driver is not currently supported on this OS.";
            error!("{msg}");
            return Err(XcpError::UnsupportedOS(msg).into());
        }

        Ok(Self {
            config,
        })
    }
}

impl CopyDriver for Driver {
    fn copy_with_control(
        &self,
        sources: Vec<PathBuf>,
        dest: &Path,
        stats: Arc<dyn StatusUpdater>,
        control: JobControl,
    ) -> Result<()> {
        let (file_tx, file_rx) = cbc::unbounded::<Operation>();

        // Start (single) dispatch worker
        let dispatcher = {
            let q_config = self.config.clone();
            let st = stats.clone();
            let ctl = control.clone();
            thread::spawn(move || dispatch_worker(file_rx, &st, q_config, ctl))
        };

        // Thread which walks the file tree and sends jobs to the
        // workers. The worker tx channel is moved to the walker so it is
        // closed, which will cause the workers to shutdown on completion.
        let walk_worker = {
            let sc = stats.clone();
            let d = dest.to_path_buf();
            let c = self.config.clone();
            let ctl = control.clone();
            thread::spawn(move || tree_walker(sources, &d, &c, file_tx, sc, ctl))
        };

        let mut cancelled = false;
        collect_join(walk_worker.join(), "Error walking copy tree", &control, &mut cancelled)?;
        collect_join(dispatcher.join(), "Error dispatching copy operation", &control, &mut cancelled)?;

        if cancelled {
            return Err(XcpError::Cancelled.into());
        }
        Ok(())
    }
}

// ********************************************************************** //

/// The block errors of the job, shared by the blocks on the pool. In
/// keep-going mode each failed file is counted in `files`; otherwise
/// the first error is kept in `first` and the dispatcher fails the copy
/// with it once the pool has finished.
struct Failure {
    first: Mutex<Option<String>>,
    files: Failures,
}

type BlockFailure = Arc<Failure>;

fn new_failure(config: &Config) -> BlockFailure {
    Arc::new(Failure { first: Mutex::new(None), files: Failures::new(config) })
}

fn record_failure(failure: &BlockFailure, msg: String) {
    let mut f = failure.first.lock().unwrap_or_else(|e| e.into_inner());
    if f.is_none() {
        *f = Some(msg);
    }
}

fn has_failure(failure: &BlockFailure) -> bool {
    failure.first.lock().unwrap_or_else(|e| e.into_inner()).is_some()
}

fn take_failure(failure: &BlockFailure) -> Option<String> {
    failure.first.lock().unwrap_or_else(|e| e.into_inner()).take()
}

/// Sends `FileEnd` when dropped, unless the copy was aborted.
struct FileEndOnDrop {
    path: PathBuf,
    size: u64,
    started: Instant,
    stats: Arc<dyn StatusUpdater>,
    aborted: AtomicBool,
}

impl Drop for FileEndOnDrop {
    fn drop(&mut self) {
        // A panicking block (a failed status send) did not finish its file.
        if self.aborted.load(Ordering::Relaxed) || thread::panicking() {
            return;
        }
        let end = StatusUpdate::FileEnd {
            path: std::mem::take(&mut self.path),
            size: self.size,
            elapsed: self.started.elapsed(),
        };
        if let Err(e) = self.stats.send(end) {
            error!("Failed to send file-end update: {e}");
        }
    }
}

/// A file being copied block by block, shared by its blocks on the
/// pool. The last drop finalises (or, when aborted, removes) the
/// destination, then reports `FileEnd` if the file was copied: fields
/// drop in declaration order.
struct BlockFile {
    handle: CopyHandle,
    end: FileEndOnDrop,
    /// A block of this file failed and its error was reported.
    failed: AtomicBool,
}

impl BlockFile {
    fn new(
        source: &Path,
        dest: &Path,
        size: u64,
        config: &Arc<Config>,
        control: &JobControl,
        stats: &Arc<dyn StatusUpdater>,
    ) -> Result<Self> {
        let started = Instant::now();
        let handle = CopyHandle::new(source, dest, config, control)?;
        let end = FileEndOnDrop {
            path: source.to_path_buf(),
            size,
            started,
            stats: stats.clone(),
            aborted: AtomicBool::new(false),
        };
        Ok(Self { handle, end, failed: AtomicBool::new(false) })
    }

    fn abort(&self) {
        self.handle.abort();
        self.end.aborted.store(true, Ordering::Relaxed);
    }

    fn aborted(&self) -> bool {
        self.end.aborted.load(Ordering::Relaxed)
    }

    fn check_control(&self) -> Result<()> {
        let r = self.handle.check_control();
        if r.is_err() {
            self.abort();
        }
        r
    }
}

fn queue_file_range(
    file: &Arc<BlockFile>,
    range: Range<u64>,
    pool: &ThreadPool,
    status_channel: &Arc<dyn StatusUpdater>,
    failure: &BlockFailure,
) -> Result<u64> {
    let len = range.end - range.start;
    let bsize = file.handle.config.block_size;
    let blocks = (len / bsize) + (if len % bsize > 0 { 1 } else { 0 });

    for blkn in 0..blocks {
        let harc = file.clone();
        let stat_tx = status_channel.clone();
        let fail = failure.clone();
        let bytes = cmp::min(len - (blkn * bsize), bsize);
        let off = range.start + (blkn * bsize);

        pool.execute(move || {
            // Pauses here; a cancel skips the block and marks the
            // file as aborted, so the last drop of the handle removes it.
            if harc.check_control().is_err() {
                return;
            }
            // Another block of this file failed: it is removed anyway.
            if harc.aborted() {
                return;
            }
            let copy_result = copy_file_offset(&harc.handle.infd, &harc.handle.outfd, bytes, off as i64);
            let stat_result = match copy_result {
                Ok(bytes) => {
                    stat_tx.send(StatusUpdate::Copied(bytes as u64))
                }
                Err(e) => block_failed(&harc, &fail, &e, &stat_tx),
            };
            if let Err(e) = stat_result {
                let msg = format!("Failed to send status update message. This should not happen; aborting. Error: {e}");
                error!("{msg}");
                panic!("{}", msg);
            }
        });
    }
    Ok(len)
}

/// A failed block leaves the file incomplete: mark it aborted so the
/// last drop removes it, and record the error once per file: counted in
/// keep-going mode, otherwise (and for a full disk, which would fail
/// every further file) kept so the dispatcher fails the copy.
fn block_failed(harc: &BlockFile, fail: &BlockFailure, e: &libfs::Error, stat_tx: &Arc<dyn StatusUpdater>) -> Result<()> {
    harc.abort();
    if harc.failed.swap(true, Ordering::Relaxed) {
        Ok(())
    } else if fail.files.keep_going() && !is_disk_full(std::iter::once(e as &(dyn std::error::Error + 'static))) {
        fail.files.record(&harc.end.path, e, stat_tx)
    } else {
        error!("Error copying: aborting.");
        record_failure(fail, e.to_string());
        stat_tx.send(StatusUpdate::Error(XcpError::CopyError(e.to_string())))
    }
}

fn queue_file_blocks(
    source: &Path,
    dest: &Path,
    size: u64,
    pool: &ThreadPool,
    status_channel: &Arc<dyn StatusUpdater>,
    config: &Arc<Config>,
    control: &JobControl,
    failure: &BlockFailure,
) -> Result<u64> {
    // Put the open files in an Arc, which we drop once work has been
    // queued. This will keep the files open until all work has been
    // consumed, then close them. (This may be overkill; opening the
    // files in the workers would also be valid.)
    let harc = Arc::new(BlockFile::new(source, dest, size, config, control, status_channel)?);
    let r = queue_handle_blocks(&harc, pool, status_channel, failure);
    if r.is_err() {
        // Nothing (or not all) was queued: the last drop removes the
        // destination instead of finalising it.
        harc.abort();
    }
    r
}

// FIEMAP rounds the last extent up to the block size and reports
// extents allocated past end of file (fallocate KEEP_SIZE); copy only
// the part inside the file.
fn clip_extent(ext: Range<u64>, len: u64) -> Option<Range<u64>> {
    if ext.start >= len {
        None
    } else {
        Some(ext.start..cmp::min(ext.end, len))
    }
}

fn queue_handle_blocks(
    harc: &Arc<BlockFile>,
    pool: &ThreadPool,
    status_channel: &Arc<dyn StatusUpdater>,
    failure: &BlockFailure,
) -> Result<u64> {
    let len = harc.handle.metadata.len();

    if harc.handle.try_reflink()? {
        info!("Reflinked, skipping rest of copy");
        status_channel.send(StatusUpdate::Copied(len))?;
        return Ok(len);
    }

    let queue_whole_file = || {
        queue_file_range(harc, 0..len, pool, status_channel, failure)
    };

    if probably_sparse(&harc.handle.infd)? {
        if let Some(extents) = map_extents(&harc.handle.infd)? {
            let sparse_map = merge_extents(extents)?;
            let mut queued = 0;
            for ext in sparse_map {
                if let Some(range) = clip_extent(ext.into(), len) {
                    queued += queue_file_range(harc, range, pool, status_channel, failure)?;
                }
            }
            // The holes are not copied; count them as done.
            if len > queued {
                status_channel.send(StatusUpdate::Copied(len - queued))?;
            }
            Ok(queued)
        } else {
            queue_whole_file()
        }
    } else {
        queue_whole_file()
    }
}

// Dispatch worker; receives queued files and hands them to
// queue_file_blocks() which splits them onto the copy-pool.
fn dispatch_worker(
    file_q: cbc::Receiver<Operation>,
    stats: &Arc<dyn StatusUpdater>,
    config: Arc<Config>,
    control: JobControl,
) -> Result<()> {
    let nworkers = config.num_workers();
    let copy_pool = Builder::new()
        .num_threads(nworkers)
        // Use bounded queue for backpressure; this limits open
        // files in-flight so we don't run out of file handles.
        // FIXME: Number is arbitrary ATM, we should be able to
        // calculate it from ulimits.
        .queue_len(128)
        .build();
    let failure = new_failure(&config);
    // Every way out of the loop joins the pool first: blocking_threadpool
    // does not join on drop, so queued blocks would keep writing after
    // copy() returned.
    let dispatched = (|| -> Result<()> {
        for op in file_q {
            // The queued blocks see the cancel and remove their partial
            // files before the pool is joined below.
            control.check()?;
            // A failed block fails the copy, as in parfile: copy nothing
            // more. Keep draining the queue so the walker ends cleanly and
            // the block's error is the one reported.
            if has_failure(&failure) {
                continue;
            }
            match op {
                Operation::Copy(from, to) => {
                    info!("Dispatch[{:?}]: Copy {:?} -> {:?}", thread::current().id(), from, to);
                    let size = from.metadata().map(|m| m.len()).unwrap_or(0);
                    stats.send(StatusUpdate::FileStart { path: from.clone(), size })?;
                    let r = queue_file_blocks(&from, &to, size, &copy_pool, stats, &config, &control, &failure);
                    if let Err(e) = r {
                        if !failure.files.keep_going() {
                            stats.send(StatusUpdate::Error(XcpError::CopyError(e.to_string())))?;
                            error!("Dispatcher: Error copying {from:?} -> {to:?}.");
                            return Err(e)
                        }
                        failure.files.go_on(&from, e, stats)?;
                    }
                }

                // Inline the following operations as the should be near-instant.
                Operation::Link(from, to) => {
                    info!("Dispatch[{:?}]: Symlink {:?} -> {:?}", thread::current().id(), from, to);
                    if let Err(e) = replace_link_target(&to, &config) {
                        failure.files.go_on(&from, e, stats)?;
                        continue;
                    }
                    let r = symlink(&from, &to);
                    if let Err(e) = r {
                        if failure.files.keep_going() {
                            failure.files.go_on(&from, e.into(), stats)?;
                            continue;
                        }
                        stats.send(StatusUpdate::Error(XcpError::CopyError(e.to_string())))?;
                        error!("Error symlinking: {from:?} -> {to:?}; aborting.");
                        return Err(e.into())
                    }
                }

                Operation::Special(from, to) => {
                    info!("Dispatch[{:?}]: Special file {:?} -> {:?}", thread::current().id(), from, to);
                    if let Err(e) = copy_special(&from, &to, &config) {
                        failure.files.go_on(&from, e, stats)?;
                    }
                }
            }
        }
        Ok(())
    })();
    info!("Queuing complete");

    copy_pool.join();
    info!("Pool complete");
    dispatched?;

    // A cancel after the last file was queued skips its remaining
    // blocks; report it.
    if control.is_cancelled() {
        return Err(XcpError::Cancelled.into());
    }
    if let Some(msg) = take_failure(&failure) {
        return Err(XcpError::CopyError(msg).into());
    }

    failure.files.result()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::{self, OpenOptions};
    use std::io::{Seek, SeekFrom, Write};
    use tempfile::TempDir;
    use crate::config::Reflink;

    struct Discard;

    /// Keeps the `FileEnd` updates (path, size).
    #[derive(Default)]
    struct Ends(Mutex<Vec<(PathBuf, u64)>>);

    impl StatusUpdater for Ends {
        fn send(&self, update: StatusUpdate) -> Result<()> {
            if let StatusUpdate::FileEnd { path, size, .. } = update {
                self.0.lock().unwrap().push((path, size));
            }
            Ok(())
        }
    }

    impl Ends {
        fn take(&self) -> Vec<(PathBuf, u64)> {
            let mut v = std::mem::take(&mut *self.0.lock().unwrap());
            v.sort();
            v
        }
    }

    impl StatusUpdater for Discard {
        fn send(&self, _update: StatusUpdate) -> Result<()> {
            Ok(())
        }
    }

    // A block that fails (here: the source ends before the queued
    // range) records the error and the destination is removed.
    #[test]
    fn failed_block_is_recorded() -> Result<()> {
        let dir = TempDir::new()?;
        let src = dir.path().join("short");
        let dest = dir.path().join("copy");
        fs::write(&src, vec![0x5au8; 100])?;

        let config = Arc::new(Config { workers: 1, block_size: 4096, ..Config::default() });
        let control = JobControl::new();
        let pool = Builder::new().num_threads(1).build();
        let ends = Arc::new(Ends::default());
        let updates: Arc<dyn StatusUpdater> = ends.clone();
        let failure = new_failure(&config);
        {
            let harc = Arc::new(BlockFile::new(&src, &dest, 100, &config, &control, &updates)?);
            queue_file_range(&harc, 0..8192, &pool, &updates, &failure)?;
        }
        pool.join();

        assert!(take_failure(&failure).is_some());
        assert!(!dest.exists());
        assert!(ends.take().is_empty(), "a failed file has no FileEnd");
        Ok(())
    }

    /// Keeps the `Error` updates.
    #[derive(Default)]
    struct Errors(Mutex<Vec<String>>);

    impl StatusUpdater for Errors {
        fn send(&self, update: StatusUpdate) -> Result<()> {
            if let StatusUpdate::Error(e) = update {
                self.0.lock().unwrap().push(e.to_string());
            }
            Ok(())
        }
    }

    // In keep-going mode a file whose blocks fail is reported once,
    // counted once and removed, and no first error stops the copy.
    #[test]
    fn keep_going_reports_failed_file_once() -> Result<()> {
        let dir = TempDir::new()?;
        let src = dir.path().join("short");
        let dest = dir.path().join("copy");
        fs::write(&src, vec![0x5au8; 100])?;

        let config = Arc::new(Config { workers: 1, block_size: 4096, keep_going: true, ..Config::default() });
        let control = JobControl::new();
        let pool = Builder::new().num_threads(1).build();
        let errors = Arc::new(Errors::default());
        let updates: Arc<dyn StatusUpdater> = errors.clone();
        let failure = new_failure(&config);
        {
            let harc = Arc::new(BlockFile::new(&src, &dest, 100, &config, &control, &updates)?);
            queue_file_range(&harc, 0..4 * 4096, &pool, &updates, &failure)?;
        }
        pool.join();

        assert!(!has_failure(&failure));
        let r = failure.files.result();
        assert!(matches!(r.unwrap_err().downcast_ref::<XcpError>(), Some(XcpError::FilesFailed(1))));
        assert_eq!(errors.0.lock().unwrap().len(), 1);
        assert!(!dest.exists());
        Ok(())
    }

    // In keep-going mode a block that fails with ENOSPC is not just
    // counted: it is kept as the first error, so the dispatcher queues
    // no more files and fails the copy, and it is reported.
    #[test]
    fn keep_going_full_disk_block_stops_copy() -> Result<()> {
        let dir = TempDir::new()?;
        let src = dir.path().join("src");
        let dest = dir.path().join("copy");
        fs::write(&src, vec![0x5au8; 100])?;

        let config = Arc::new(Config { workers: 1, block_size: 4096, keep_going: true, ..Config::default() });
        let control = JobControl::new();
        let errors = Arc::new(Errors::default());
        let updates: Arc<dyn StatusUpdater> = errors.clone();
        let failure = new_failure(&config);
        {
            let harc = BlockFile::new(&src, &dest, 100, &config, &control, &updates)?;
            let enospc = libfs::Error::IOError(std::io::Error::from_raw_os_error(28));
            block_failed(&harc, &failure, &enospc, &updates)?;
        }

        assert!(has_failure(&failure));
        assert!(failure.files.result().is_ok(), "a full disk is not counted as a failed file");
        assert_eq!(errors.0.lock().unwrap().len(), 1);
        assert!(!dest.exists());
        Ok(())
    }

    // Every copied file gets one FileEnd with its size, sent once its
    // last block is done: empty, single- and multi-block files.
    #[test]
    fn each_copied_file_ends_once() -> Result<()> {
        let dir = TempDir::new()?;
        let sizes = [0usize, 1, 4096, 3 * 4096 + 7];
        let (tx, rx) = cbc::unbounded();
        let mut expected = Vec::new();
        for (i, &n) in sizes.iter().enumerate() {
            let src = dir.path().join(format!("src{i}"));
            fs::write(&src, vec![i as u8 + 1; n])?;
            tx.send(Operation::Copy(src.clone(), dir.path().join(format!("dst{i}"))))?;
            expected.push((src, n as u64));
        }
        drop(tx);

        let config = Arc::new(Config { workers: 2, block_size: 4096, reflink: Reflink::Never, ..Config::default() });
        let ends = Arc::new(Ends::default());
        let updates: Arc<dyn StatusUpdater> = ends.clone();
        dispatch_worker(rx, &updates, config, JobControl::new())?;

        assert_eq!(ends.take(), expected);
        for (i, (src, _)) in expected.iter().enumerate() {
            assert_eq!(fs::read(dir.path().join(format!("dst{i}")))?, fs::read(src)?);
        }
        Ok(())
    }

    // A cancelled file is removed and has no FileEnd.
    #[test]
    fn cancelled_file_has_no_end() -> Result<()> {
        let dir = TempDir::new()?;
        let src = dir.path().join("src");
        let dest = dir.path().join("copy");
        fs::write(&src, vec![0x5au8; 8192])?;

        let config = Arc::new(Config { workers: 1, block_size: 4096, ..Config::default() });
        let control = JobControl::new();
        let pool = Builder::new().num_threads(1).build();
        let ends = Arc::new(Ends::default());
        let updates: Arc<dyn StatusUpdater> = ends.clone();
        let failure = new_failure(&config);
        {
            let harc = Arc::new(BlockFile::new(&src, &dest, 8192, &config, &control, &updates)?);
            control.cancel();
            queue_file_range(&harc, 0..8192, &pool, &updates, &failure)?;
        }
        pool.join();

        assert!(!dest.exists());
        assert!(ends.take().is_empty());
        Ok(())
    }

    // dispatch_worker fails the copy when a block failed, after the
    // pool has finished, instead of returning Ok.
    #[test]
    fn dispatch_fails_on_failed_block() -> Result<()> {
        let dir = TempDir::new()?;
        // A directory as the source: its length is non-zero on most
        // filesystems, but every block read fails.
        let srcdir = dir.path().join("srcdir");
        fs::create_dir(&srcdir)?;
        for i in 0..64 {
            fs::write(srcdir.join(format!("f{i}")), b"x")?;
        }
        if fs::metadata(&srcdir)?.len() == 0 {
            eprintln!("skipping: directories have no length here");
            return Ok(());
        }

        let config = Arc::new(Config { workers: 1, reflink: Reflink::Never, ..Config::default() });
        let ends = Arc::new(Ends::default());
        let updates: Arc<dyn StatusUpdater> = ends.clone();
        let (tx, rx) = cbc::unbounded();
        tx.send(Operation::Copy(srcdir.clone(), dir.path().join("copy1")))?;
        drop(tx);

        let r = dispatch_worker(rx, &updates, config, JobControl::new());
        assert!(r.is_err());
        assert!(!dir.path().join("copy1").exists());
        assert!(ends.take().is_empty());
        Ok(())
    }

    #[test]
    fn clip_extent_to_file_length() {
        assert_eq!(clip_extent(0..4096, 10000), Some(0..4096));
        assert_eq!(clip_extent(8192..12288, 10000), Some(8192..10000));
        assert_eq!(clip_extent(10000..12288, 10000), None);
        assert_eq!(clip_extent(16384..20480, 10000), None);
    }

    // FIEMAP rounds the last extent of a sparse file up past end of
    // file; that block must not be asked for. (Skips where FIEMAP is
    // unsupported, e.g. tmpfs.)
    #[test]
    fn sparse_file_with_partial_last_block() -> Result<()> {
        let dir = TempDir::new()?;
        let src = dir.path().join("sparse");
        let dest = dir.path().join("copy");
        let tail = vec![0x5au8; 1808];
        {
            let mut f = OpenOptions::new().write(true).create(true).truncate(true).open(&src)?;
            f.seek(SeekFrom::Start(1024 * 1024))?;
            f.write_all(&tail)?;
        }
        let infd = fs::File::open(&src)?;
        if !probably_sparse(&infd)? || map_extents(&infd)?.is_none() {
            eprintln!("skipping: no sparse file or FIEMAP here");
            return Ok(());
        }

        let config = Arc::new(Config { workers: 1, reflink: Reflink::Never, ..Config::default() });
        let updates: Arc<dyn StatusUpdater> = Arc::new(Discard);
        Driver::new(config)?.copy(vec![src.clone()], &dest, updates)?;

        let data = fs::read(&dest)?;
        assert_eq!(data.len(), 1024 * 1024 + tail.len());
        assert!(data[..1024 * 1024].iter().all(|&b| b == 0));
        assert_eq!(&data[1024 * 1024..], &tail[..]);
        Ok(())
    }
}
