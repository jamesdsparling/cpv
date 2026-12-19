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

use std::os::unix::fs::{chown, symlink, MetadataExt};
use std::{cmp, iter, thread};
use std::fs::{self, canonicalize, create_dir_all, read_link, remove_file, File, Metadata, OpenOptions};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crossbeam_channel as cbc;
use libfs::{
    allocate_file, copy_file_bytes, copy_node, copy_owner, copy_permissions, copy_timestamps, next_sparse_segments, probably_sparse, reflink, sync, FileType
};
use log::{debug, error, info, warn};
use walkdir::WalkDir;

use crate::backup::{get_backup_path, needs_backup};
use crate::config::{Config, Conflict, Reflink};
use crate::control::JobControl;
use crate::drivers::{is_disk_full, stops_copy, Failures};
use crate::errors::{Result, XcpError};
use crate::feedback::{SkipReason, StatusUpdate, StatusUpdater};
use crate::paths::{parse_ignore, ignore_filter};

#[derive(Debug)]
pub struct CopyHandle {
    pub infd: File,
    pub outfd: File,
    pub metadata: Metadata,
    pub config: Arc<Config>,
    pub to: PathBuf,
    pub control: JobControl,
    /// Set when the copy stopped before all bytes were written
    /// (cancelled or failed); the destination is then removed instead
    /// of finalised on drop, so it never carries the source's mtime.
    aborted: AtomicBool,
}

impl CopyHandle {
    pub fn new(from: &Path, to: &Path, config: &Arc<Config>, control: &JobControl) -> Result<CopyHandle> {
        let infd = File::open(from)?;
        let metadata = infd.metadata()?;

        backup_existing(to, config.conflict_for(from), config)?;

        let outfd = create_dest(to)?;
        if let Err(e) = allocate_file(&outfd, metadata.len()) {
            if let Err(re) = remove_file(to) {
                error!("Error removing partial file {to:?}: {re}");
            }
            return Err(e.into());
        }

        let handle = CopyHandle {
            infd,
            outfd,
            metadata,
            config: config.clone(),
            to: to.to_path_buf(),
            control: control.clone(),
            aborted: AtomicBool::new(false),
        };

        Ok(handle)
    }

    /// Mark the copy as incomplete, so drop removes the destination.
    pub fn abort(&self) {
        self.aborted.store(true, Ordering::Relaxed);
    }

    /// Job-control check made before each block; a cancel marks the
    /// copy as aborted.
    pub fn check_control(&self) -> Result<()> {
        let r = self.control.check();
        if r.is_err() {
            self.abort();
        }
        r
    }

    /// Copy len bytes from wherever the descriptor cursors are set.
    fn copy_bytes(&self, len: u64, updates: &Arc<dyn StatusUpdater>) -> Result<u64> {
        let mut written = 0;
        while written < len {
            self.check_control()?;
            let bytes_to_copy = cmp::min(len - written, self.config.block_size);
            let bytes = copy_file_bytes(&self.infd, &self.outfd, bytes_to_copy)? as u64;
            written += bytes;
            updates.send(StatusUpdate::Copied(bytes))?;
        }

        Ok(written)
    }

    /// Wrapper around copy_bytes that looks for sparse blocks and skips
    /// them. A skipped hole counts as copied.
    fn copy_sparse(&self, updates: &Arc<dyn StatusUpdater>) -> Result<u64> {
        let len = self.metadata.len();
        let mut pos = 0;

        while pos < len {
            let (next_data, next_hole) = next_sparse_segments(&self.infd, &self.outfd, pos)?;
            if next_data > pos {
                updates.send(StatusUpdate::Copied(next_data - pos))?;
            }

            let _written = self.copy_bytes(next_hole - next_data, updates)?;
            pos = next_hole;
        }

        Ok(len)
    }

    pub fn try_reflink(&self) -> Result<bool> {
        match self.config.reflink {
            Reflink::Always | Reflink::Auto => {
                debug!("Attempting reflink from {:?}->{:?}", self.infd, self.outfd);
                let worked = reflink(&self.infd, &self.outfd)?;
                if worked {
                    debug!("Reflink {:?} succeeded", self.outfd);
                    Ok(true)
                } else if self.config.reflink == Reflink::Always {
                    Err(XcpError::ReflinkFailed(format!("{:?}->{:?}", self.infd, self.outfd)).into())
                } else {
                    debug!("Failed to reflink, falling back to copy");
                    Ok(false)
                }
            }

            Reflink::Never => {
                Ok(false)
            }
        }
    }

    /// Copy the whole file; on any error the copy is marked aborted, so
    /// drop removes the destination instead of finalising it.
    pub fn copy_file(&self, updates: &Arc<dyn StatusUpdater>) -> Result<u64> {
        let r = self.copy_contents(updates);
        if r.is_err() {
            self.abort();
        }
        r
    }

    fn copy_contents(&self, updates: &Arc<dyn StatusUpdater>) -> Result<u64> {
        if self.try_reflink()? {
            let len = self.metadata.len();
            updates.send(StatusUpdate::Copied(len))?;
            return Ok(len);
        }
        let total = if probably_sparse(&self.infd)? {
            self.copy_sparse(updates)?
        } else {
            self.copy_bytes(self.metadata.len(), updates)?
        };

        Ok(total)
    }

    fn finalise_copy(&self) -> Result<()> {
        if !self.config.no_perms {
            copy_permissions(&self.infd, &self.outfd)?;
        }
        if !self.config.no_timestamps {
            copy_timestamps(&self.infd, &self.outfd)?;
        }
        if self.config.ownership && copy_owner(&self.infd, &self.outfd).is_err() {
            warn!("Failed to copy file ownership: {:?}", self.infd);
        }
        if self.config.fsync {
            debug!("Syncing file {:?}", self.outfd);
            sync(&self.outfd)?;
        }
        Ok(())
    }
}

impl Drop for CopyHandle {
    fn drop(&mut self) {
        if self.aborted.load(Ordering::Relaxed) {
            info!("Copy of {:?} stopped or failed; removing partial file", self.to);
            if let Err(e) = remove_file(&self.to) {
                error!("Error removing partial file {:?}: {}", self.to, e);
            }
            return;
        }
        // FIXME: Should we check for panicking() here?
        if let Err(e) = self.finalise_copy() {
            error!("Error during finalising copy operation {:?} -> {:?}: {}", self.infd, self.outfd, e);
        }
    }
}

#[derive(Debug)]
pub enum Operation {
    Copy(PathBuf, PathBuf),
    /// Make a symlink at `to` pointing at `text`, the link text read
    /// from the source link `from` (the path errors are reported under).
    Link { from: PathBuf, text: PathBuf, to: PathBuf },
    Special(PathBuf, PathBuf),
}

/// What the walker does with one entry of the tree.
enum Step {
    /// Nothing more to send (a directory, now created).
    Done,
    Skip(PathBuf, SkipReason),
    Op(Operation),
    /// A file of `size` bytes to copy.
    File(PathBuf, PathBuf, u64),
    /// The target exists and conflicts are [Conflict::Abort].
    Exists(PathBuf, PathBuf),
}

/// Walk `sources` and send what to copy to `work_tx`. In keep-going
/// mode an entry that cannot be read or made (an unreadable directory,
/// a dangling link to dereference, a target directory that cannot be
/// created, an unsupported file type) is recorded in `failures` and
/// skipped, with its contents; otherwise its error ends the walk.
pub(crate) fn tree_walker(
    sources: Vec<PathBuf>,
    dest: &Path,
    config: &Config,
    work_tx: cbc::Sender<Operation>,
    stats: Arc<dyn StatusUpdater>,
    control: JobControl,
    failures: &Failures,
) -> Result<()> {
    debug!("Starting walk worker {:?}", thread::current().id());
    let mut scanned_files = 0u64;
    let mut scanned_bytes = 0u64;

    for source in sources {
        let target_base = target_base(&source, dest, config)?;
        debug!("Target base is {target_base:?}");

        let gitignore = parse_ignore(&source, config)?;

        let mut walk = WalkDir::new(&source).follow_root_links(false)
            .into_iter()
            .filter_entry(|e| ignore_filter(e, &gitignore));
        while let Some(entry) = walk.next() {
            control.check()?;
            debug!("Got tree entry {entry:?}");
            // `entered`: walkdir descends into the entry, so its
            // contents are skipped if it fails.
            let step = match entry {
                Ok(entry) => {
                    let entered = entry.file_type().is_dir();
                    let epath = entry.into_path();
                    walk_entry(&epath, &source, &target_base, config).map_err(|e| (epath, e, entered))
                }
                Err(e) => {
                    // walkdir has already skipped the contents of a
                    // directory it could not read.
                    let path = e.path().unwrap_or(&source).to_path_buf();
                    Err((path, e.into(), false))
                }
            };
            let step = match step {
                Ok(step) => step,
                Err((path, err, entered)) => {
                    walk_failed(&path, err, failures, &stats)?;
                    if entered {
                        walk.skip_current_dir();
                    }
                    continue;
                }
            };
            match step {
                Step::Done => {}
                Step::Skip(path, reason) => {
                    debug!("Skipping {path:?} ({reason:?})");
                    stats.send(StatusUpdate::Skipped { path, reason })?;
                }
                Step::File(from, target, size) => {
                    debug!("Send copy operation {from:?} to {target:?}");
                    scanned_files += 1;
                    scanned_bytes += size;
                    stats.send(StatusUpdate::Size(size))?;
                    work_tx.send(Operation::Copy(from, target))?;
                }
                Step::Op(op) => {
                    debug!("Send operation {op:?}");
                    work_tx.send(op)?;
                }
                Step::Exists(from, target) => {
                    let msg = "Destination file exists and --no-clobber is set.";
                    stats.send(StatusUpdate::Error {
                        path: Some(from),
                        err: XcpError::DestinationExists(msg, target),
                    })?;
                    return Err(XcpError::EarlyShutdown(msg).into());
                }
            }
        }
    }
    debug!("Walk-worker finished: {:?}", thread::current().id());
    stats.send(StatusUpdate::ScanDone { files: scanned_files, bytes: scanned_bytes })?;

    Ok(())
}

/// Handle the error `err` of the walk entry `path`: in keep-going mode
/// record it as a failed file and go on, unless it stops any copy (a
/// full disk); otherwise return it, ending the walk.
fn walk_failed(path: &Path, err: anyhow::Error, failures: &Failures, stats: &Arc<dyn StatusUpdater>) -> Result<()> {
    if failures.keep_going() && !stops_copy(&err) {
        return failures.record(path, &err, stats);
    }
    Err(err)
}

/// Look at one entry `epath` of the walk of `source` and decide what to
/// do with it; a directory is created here.
fn walk_entry(epath: &Path, source: &Path, target_base: &Path, config: &Config) -> Result<Step> {
    let from = if config.dereference {
        let cpath = canonicalize(epath)?;
        debug!("Dereferencing {epath:?} into {cpath:?}");
        cpath
    } else {
        epath.to_path_buf()
    };
    let meta = from.symlink_metadata()?;
    let path = epath.strip_prefix(source)?;
    let target = if !empty_path(path) {
        target_base.join(path)
    } else {
        target_base.to_path_buf()
    };

    if config.resuming() && is_resumed_target(&from, &meta, &target)? {
        // Made by the interrupted run (or identical anyway).
        if !meta.is_dir() {
            debug!("{target:?} is identical (resume)");
            return Ok(Step::Skip(from, SkipReason::Identical));
        }
    } else if config.conflict_for(&from) == Conflict::Abort && target.exists() {
        return Ok(Step::Exists(from, target));
    }

    let ft = FileType::from(meta.file_type());

    if !matches!(ft, FileType::Dir) &&
        let Some(reason) = skip_reason(&from, &meta, &target, config)?
    {
        debug!("{target:?} exists ({reason:?})");
        return Ok(Step::Skip(from, reason));
    }
    let step = match ft {
        FileType::File => Step::File(from, target, meta.len()),

        FileType::Symlink => {
            let text = read_link(&from)?;
            Step::Op(Operation::Link { from, text, to: target })
        }

        FileType::Dir => {
            // Create dir tree immediately as we can't
            // guarantee a worker will action the creation
            // before a subsequent copy operation requires it.
            debug!("Creating target directory {target:?}");
            if let Err(err) = create_dir_all(&target) {
                let msg = format!("Error creating target directory: {err}");
                error!("{msg}");
                if is_disk_full(iter::once(&err as &(dyn std::error::Error + 'static))) {
                    // Keep the io::Error so that a full disk stops the copy.
                    return Err(anyhow::Error::new(err).context(msg));
                }
                return Err(XcpError::CopyError(msg).into())
            }
            if config.ownership &&
                let Err(e) = chown(&target, Some(meta.uid()), Some(meta.gid()))
            {
                warn!("Failed to copy directory ownership: {target:?}: {e}");
            }
            Step::Done
        }

        FileType::Socket | FileType::Char | FileType::Fifo => Step::Op(Operation::Special(from, target)),

        FileType::Block | FileType::Other => {
            error!("Unsupported filetype found: {target:?} -> {ft:?}");
            return Err(XcpError::UnknownFileType(target).into());
        }
    };
    Ok(step)
}

/// Where `source` goes: inside `dest` if that is an existing directory
/// (unless `no_target_directory`), otherwise `dest` itself.
pub(crate) fn target_base(source: &Path, dest: &Path, config: &Config) -> Result<PathBuf> {
    let sourcedir = source
        .components()
        .next_back()
        .ok_or(XcpError::InvalidSource("Failed to find source directory name."))?;

    let base = if dest.exists() && dest.is_dir() && !config.no_target_directory {
        dest.join(sourcedir)
    } else {
        dest.to_path_buf()
    };
    Ok(base)
}

/// Refuses to copy `source` to `dest` when its target (see [target_base])
/// is the source itself, or, for a directory, lies inside it: the copy
/// would overwrite the source with itself or descend into what it creates.
/// Compares device and inode, so `.`, `..`, symlinks and bind mounts in
/// either path do not hide it. Call it for each source before a copy.
pub fn check_source_target(source: &Path, dest: &Path, config: &Config) -> Result<()> {
    let target = resolve_path(&target_base(source, dest, config)?)?;
    let Ok(smeta) = source.metadata() else {
        // A dangling symlink: copied as a link, nothing is read through it.
        return Ok(());
    };
    let same = |p: &Path| p.metadata().is_ok_and(|m| m.dev() == smeta.dev() && m.ino() == smeta.ino());
    if same(&target) {
        return Err(XcpError::InvalidArguments(format!(
            "Source is same as destination: {} would be copied onto itself ({})",
            source.display(), target.display()
        )).into());
    }
    // The walk descends only into a directory, not a symlink to one.
    if source.symlink_metadata()?.is_dir() {
        if let Some(anc) = target.ancestors().skip(1).find(|a| same(a)) {
            return Err(XcpError::InvalidArguments(format!(
                "Cannot copy a directory into itself: {} would go to {}, inside {}",
                source.display(), target.display(), anc.display()
            )).into());
        }
    }
    Ok(())
}

/// `path` made absolute with every existing part resolved (symlinks, `.`
/// and `..`); the parts that do not exist yet are appended as they are.
fn resolve_path(path: &Path) -> Result<PathBuf> {
    let mut out = std::env::current_dir()?;
    for c in path.components() {
        match c {
            Component::Prefix(_) | Component::RootDir => out = PathBuf::from(c.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(n) => {
                out.push(n);
                if let Ok(real) = canonicalize(&out) {
                    out = real;
                }
            }
        }
    }
    Ok(out)
}

/// Whether the conflict policy skips copying `from` (a non-directory
/// with metadata `meta`) onto `target`; `None` means copy it.
fn skip_reason(from: &Path, meta: &Metadata, target: &Path, config: &Config) -> Result<Option<SkipReason>> {
    let Ok(dmeta) = target.symlink_metadata() else {
        return Ok(None);
    };
    let reason = match config.conflict_for(from) {
        Conflict::Skip => Some(SkipReason::Exists),
        Conflict::SkipIdentical if is_identical(from, meta, target, &dmeta)? => Some(SkipReason::Identical),
        _ => None,
    };
    Ok(reason)
}

/// On resume, whether `target` is identical to `from`: a directory for
/// a directory (merged into), else as [is_identical].
fn is_resumed_target(from: &Path, meta: &Metadata, target: &Path) -> Result<bool> {
    let Ok(dmeta) = target.symlink_metadata() else {
        return Ok(false);
    };
    if meta.is_dir() {
        return Ok(dmeta.is_dir());
    }
    is_identical(from, meta, target, &dmeta)
}

/// A cheap identity check for resuming a job: regular files of the same
/// size and modification time (which a finished copy carries, unless
/// `no_timestamps` is set; an interrupted one does not), or symlinks
/// with the same link text.
fn is_identical(from: &Path, meta: &Metadata, target: &Path, dmeta: &Metadata) -> Result<bool> {
    let (sft, dft) = (meta.file_type(), dmeta.file_type());
    let same = if sft.is_file() && dft.is_file() {
        meta.len() == dmeta.len() && meta.modified()? == dmeta.modified()?
    } else if sft.is_symlink() && dft.is_symlink() {
        read_link(from)? == read_link(target)?
    } else {
        false
    };
    Ok(same)
}

/// Move an existing destination aside to a numbered backup if the
/// policy `conflict` (the path's, from [Config::conflict_for]) or the
/// config asks for one ([Conflict::Backup], or `backup` with
/// [Conflict::Overwrite]).
pub(crate) fn backup_existing(to: &Path, conflict: Conflict, config: &Config) -> Result<()> {
    if needs_backup(to, conflict, config)? {
        let backup = get_backup_path(to)?;
        info!("Backup: Rename {to:?} to {backup:?}");
        fs::rename(to, backup)?;
    }
    Ok(())
}

/// Create the destination file `to`, never writing through a symlink:
/// a destination link (left after any backup) is removed and a regular
/// file created in its place. `create_new` (O_EXCL) does not follow a
/// link, so one that appears meanwhile fails the copy instead.
fn create_dest(to: &Path) -> Result<File> {
    let file = if to.symlink_metadata().is_ok_and(|m| m.is_symlink()) {
        debug!("Replacing destination symlink {to:?}");
        remove_file(to)?;
        OpenOptions::new().write(true).create_new(true).open(to)?
    } else {
        File::create(to)?
    };
    Ok(file)
}

/// Clear the way for a new symlink at `to`: back up (with
/// [Conflict::Backup], or as `Config::backup` asks) or remove an existing non-directory, so the
/// link is replaced rather than failing with EEXIST. [Conflict::Abort]
/// leaves it (the walker has already refused an existing target).
pub(crate) fn replace_link_target(to: &Path, config: &Config) -> Result<()> {
    // config.conflict, not conflict_for: symlinks never get a file_start, so they are never
    // in resume_paths.
    match config.conflict {
        Conflict::Backup => backup_existing(to, config.conflict, config),
        Conflict::Abort => Ok(()),
        _ => {
            // Config::backup still applies, as for files.
            backup_existing(to, config.conflict, config)?;
            if to.symlink_metadata().is_ok_and(|m| !m.is_dir()) {
                remove_file(to)?;
            }
            Ok(())
        }
    }
}

/// Make the symlink `to` pointing at `target`, replacing an existing
/// destination as [replace_link_target] does.
pub(crate) fn copy_link(target: &Path, to: &Path, config: &Config) -> Result<()> {
    replace_link_target(to, config)?;
    symlink(target, to)?;
    Ok(())
}

/// Create the special file (fifo, device) `to` like `from`, handling an
/// existing destination by the conflict policy.
pub(crate) fn copy_special(from: &Path, to: &Path, config: &Config) -> Result<()> {
    let conflict = config.conflict_for(from);
    if to.exists() {
        if conflict == Conflict::Abort {
            return Err(XcpError::DestinationExists("Destination file exists and --no-clobber is set.", to.to_path_buf()).into());
        }
        if conflict == Conflict::Backup {
            backup_existing(to, conflict, config)?;
        } else {
            remove_file(to)?;
        }
    }
    copy_node(from, to)?;
    Ok(())
}

pub(crate) fn empty_path(path: &Path) -> bool {
    *path == PathBuf::new()
}
