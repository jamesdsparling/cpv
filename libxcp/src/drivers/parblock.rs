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
use std::fs::remove_file;
use std::ops::Range;
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;

use cfg_if::cfg_if;
use crossbeam_channel as cbc;
use libfs::copy_node;
use log::{error, info};
use blocking_threadpool::{Builder, ThreadPool};

use crate::config::{Config, Conflict};
use crate::control::JobControl;
use crate::drivers::{collect_join, CopyDriver};
use crate::errors::{Result, XcpError};
use crate::feedback::{StatusUpdate, StatusUpdater};
use crate::operations::{backup_existing, replace_link_target, CopyHandle, Operation, tree_walker};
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

fn queue_file_range(
    handle: &Arc<CopyHandle>,
    range: Range<u64>,
    pool: &ThreadPool,
    status_channel: &Arc<dyn StatusUpdater>,
) -> Result<u64> {
    let len = range.end - range.start;
    let bsize = handle.config.block_size;
    let blocks = (len / bsize) + (if len % bsize > 0 { 1 } else { 0 });

    for blkn in 0..blocks {
        let harc = handle.clone();
        let stat_tx = status_channel.clone();
        let bytes = cmp::min(len - (blkn * bsize), bsize);
        let off = range.start + (blkn * bsize);

        pool.execute(move || {
            // Pauses here; a cancel skips the block and marks the
            // file as aborted, so the last drop of the handle removes it.
            if harc.check_control().is_err() {
                return;
            }
            let copy_result = copy_file_offset(&harc.infd, &harc.outfd, bytes, off as i64);
            let stat_result = match copy_result {
                Ok(bytes) => {
                    stat_tx.send(StatusUpdate::Copied(bytes as u64))
                }
                Err(e) => {
                    // A failed block leaves the file incomplete: mark it
                    // aborted so the last drop removes it.
                    error!("Error copying: aborting.");
                    harc.abort();
                    stat_tx.send(StatusUpdate::Error(XcpError::CopyError(e.to_string())))
                }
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

fn queue_file_blocks(
    source: &Path,
    dest: &Path,
    pool: &ThreadPool,
    status_channel: &Arc<dyn StatusUpdater>,
    config: &Arc<Config>,
    control: &JobControl,
) -> Result<u64> {
    // Put the open files in an Arc, which we drop once work has been
    // queued. This will keep the files open until all work has been
    // consumed, then close them. (This may be overkill; opening the
    // files in the workers would also be valid.)
    let harc = Arc::new(CopyHandle::new(source, dest, config, control)?);
    let r = queue_handle_blocks(&harc, pool, status_channel);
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
    harc: &Arc<CopyHandle>,
    pool: &ThreadPool,
    status_channel: &Arc<dyn StatusUpdater>,
) -> Result<u64> {
    let len = harc.metadata.len();

    if harc.try_reflink()? {
        info!("Reflinked, skipping rest of copy");
        status_channel.send(StatusUpdate::Copied(len))?;
        return Ok(len);
    }

    let queue_whole_file = || {
        queue_file_range(harc, 0..len, pool, status_channel)
    };

    if probably_sparse(&harc.infd)? {
        if let Some(extents) = map_extents(&harc.infd)? {
            let sparse_map = merge_extents(extents)?;
            let mut queued = 0;
            for ext in sparse_map {
                if let Some(range) = clip_extent(ext.into(), len) {
                    queued += queue_file_range(harc, range, pool, status_channel)?;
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
    for op in file_q {
        if let Err(e) = control.check() {
            // Let the queued blocks see the cancel and remove their
            // partial files before returning.
            copy_pool.join();
            return Err(e);
        }
        match op {
            Operation::Copy(from, to) => {
                info!("Dispatch[{:?}]: Copy {:?} -> {:?}", thread::current().id(), from, to);
                let size = from.metadata().map(|m| m.len()).unwrap_or(0);
                stats.send(StatusUpdate::FileStart { path: from.clone(), size })?;
                let r = queue_file_blocks(&from, &to, &copy_pool, stats, &config, &control);
                if let Err(e) = r {
                    stats.send(StatusUpdate::Error(XcpError::CopyError(e.to_string())))?;
                    error!("Dispatcher: Error copying {from:?} -> {to:?}.");
                    return Err(e)
                }
            }

            // Inline the following operations as the should be near-instant.
            Operation::Link(from, to) => {
                info!("Dispatch[{:?}]: Symlink {:?} -> {:?}", thread::current().id(), from, to);
                replace_link_target(&to, &config)?;
                let r = symlink(&from, &to);
                if let Err(e) = r {
                    stats.send(StatusUpdate::Error(XcpError::CopyError(e.to_string())))?;
                    error!("Error symlinking: {from:?} -> {to:?}; aborting.");
                    return Err(e.into())
                }
            }

            Operation::Special(from, to) => {
                info!("Dispatch[{:?}]: Special file {:?} -> {:?}", thread::current().id(), from, to);
                let conflict = config.conflict_for(&from);
                if to.exists() {
                    if conflict == Conflict::Abort {
                        return Err(XcpError::DestinationExists("Destination file exists and --no-clobber is set.", to).into());
                    }
                    if conflict == Conflict::Backup {
                        backup_existing(&to, conflict, &config)?;
                    } else {
                        remove_file(&to)?;
                    }
                }
                copy_node(&from, &to)?;
            }
        }
    }
    info!("Queuing complete");

    copy_pool.join();
    info!("Pool complete");

    // A cancel after the last file was queued skips its remaining
    // blocks; report it.
    if control.is_cancelled() {
        return Err(XcpError::Cancelled.into());
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::{self, OpenOptions};
    use std::io::{Seek, SeekFrom, Write};
    use tempfile::TempDir;
    use crate::config::Reflink;

    struct Discard;

    impl StatusUpdater for Discard {
        fn send(&self, _update: StatusUpdate) -> Result<()> {
            Ok(())
        }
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
