//! Move mode: move sources to a destination instead of copying them.
//!
//! [move_with_control()] handles each top-level source in turn:
//!
//! * If the source and the destination's parent directory are on the
//!   same device (`st_dev`), the source is renamed
//!   ([libfs::rename_noreplace()]). A renamed tree is reported like a
//!   single copied file: `Size`, `FileStart`, `Copied` (all its bytes at
//!   once) and `FileEnd`, with the source path and the total size of
//!   its regular files. A rename never replaces an existing destination;
//!   if one exists the source is copied instead, so the
//!   [Conflict](crate::config::Conflict) policy applies per file.
//! * The other sources are copied by the driver as usual. Only after the
//!   whole copy finished without errors are the sources deleted: each
//!   file once its destination passed [Verify], then directories bottom
//!   up. In keep-going mode ([Config::keep_going]) a copy whose only
//!   errors were failed files ([XcpError::FilesFailed]) still deletes
//!   the sources that copied, like `mv`: the failed sources stay, and so
//!   do the directories holding them; the move then returns the copy's
//!   [XcpError::FilesFailed]. A source whose destination was kept by
//!   [Conflict::Skip](crate::config::Conflict::Skip) is not deleted, nor
//!   one that `.gitignore` excluded from the copy; directories still
//!   holding such files stay too. A file that fails verification is kept
//!   and reported as [XcpError::VerifyFailed].
//!
//! `ScanDone` counts the renamed files and bytes as well as the copied
//! ones. A cancel or an error that stopped the copy deletes nothing, so a
//! cancelled move never loses data; a cancel during the delete phase
//! stops it with the remaining sources in place.
//!
//! Sources are not renamed (but copied) when `dereference` is set, or
//! for a directory when `gitignore` is set, so that both give the same
//! result as a copy across devices.

use std::collections::HashSet;
use std::fs::{read_link, remove_dir, remove_file, File, Metadata};
use std::io::{ErrorKind, Read};
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use libfs::rename_noreplace;
use log::{debug, info, warn};
use walkdir::WalkDir;

use crate::config::{Config, Verify};
use crate::control::JobControl;
use crate::drivers::CopyDriver;
use crate::errors::{Result, XcpError};
use crate::feedback::{SkipReason, StatusUpdate, StatusUpdater};
use crate::operations::{empty_path, target_base};
use crate::paths::{ignore_filter, parse_ignore};

/// Move `sources` to `dest` with `driver` (loaded with the same
/// `config`); see the module documentation. `dest` follows the same
/// rules as for [CopyDriver::copy()]; with several sources it must be
/// an existing directory. Blocks until done, like a copy.
pub fn move_with_control<D: CopyDriver + ?Sized>(
    driver: &D,
    config: &Config,
    sources: Vec<PathBuf>,
    dest: &Path,
    stats: Arc<dyn StatusUpdater>,
    control: JobControl,
    verify: Verify,
) -> Result<()> {
    move_sources(driver, config, sources, dest, stats, control, verify, true)
}

/// Totals of the renamed trees, added to the copy's `ScanDone`.
#[derive(Default)]
struct Renamed {
    files: u64,
    bytes: u64,
}

/// Passes the copy's events on, adding the renamed totals to `ScanDone`
/// and noting what the delete phase must leave alone.
struct MoveUpdater {
    inner: Arc<dyn StatusUpdater>,
    renamed: Renamed,
    kept: Mutex<HashSet<PathBuf>>,
    /// Source paths of the files the copy reported as failed.
    failed: Mutex<HashSet<PathBuf>>,
    /// Errors that name no path: the delete phase cannot tell what
    /// they spared.
    pathless: AtomicU64,
}

impl StatusUpdater for MoveUpdater {
    fn send(&self, update: StatusUpdate) -> Result<()> {
        let update = match update {
            StatusUpdate::ScanDone { files, bytes } => StatusUpdate::ScanDone {
                files: files + self.renamed.files,
                bytes: bytes + self.renamed.bytes,
            },
            StatusUpdate::Skipped { path, reason: SkipReason::Exists } => {
                self.kept.lock().unwrap_or_else(|e| e.into_inner()).insert(path.clone());
                StatusUpdate::Skipped { path, reason: SkipReason::Exists }
            }
            StatusUpdate::Error { path, err } => {
                match &path {
                    Some(p) => {
                        self.failed.lock().unwrap_or_else(|e| e.into_inner()).insert(p.clone());
                    }
                    None => {
                        self.pathless.fetch_add(1, Ordering::Relaxed);
                    }
                }
                StatusUpdate::Error { path, err }
            }
            other => other,
        };
        self.inner.send(update)
    }
}

/// [move_with_control()]; `allow_rename` false forces the copy path
/// (for tests on a single device).
#[allow(clippy::too_many_arguments)]
pub(crate) fn move_sources<D: CopyDriver + ?Sized>(
    driver: &D,
    config: &Config,
    sources: Vec<PathBuf>,
    dest: &Path,
    stats: Arc<dyn StatusUpdater>,
    control: JobControl,
    verify: Verify,
    allow_rename: bool,
) -> Result<()> {
    if sources.len() > 1 && !dest.is_dir() {
        return Err(XcpError::InvalidDestination("Multiple sources and destination is not a directory.").into());
    }

    // Work out every target before anything moves: the first move may
    // create `dest`, which would change where later sources go.
    let mut planned = Vec::with_capacity(sources.len());
    for source in sources {
        let target = target_base(&source, dest, config)?;
        check_not_inside(&source, &target)?;
        planned.push((source, target));
    }

    let mut renamed = Renamed::default();
    let mut to_copy = Vec::new();
    for (source, target) in planned {
        control.check()?;
        if allow_rename && can_rename(&source, &target, config)? {
            let started = Instant::now();
            if rename_noreplace(&source, &target)? {
                info!("Renamed {source:?} -> {target:?}");
                let (files, bytes) = tree_size(&target)?;
                renamed.files += files;
                renamed.bytes += bytes;
                stats.send(StatusUpdate::Size(bytes))?;
                stats.send(StatusUpdate::FileStart { path: source.clone(), size: bytes })?;
                stats.send(StatusUpdate::Copied(bytes))?;
                stats.send(StatusUpdate::FileEnd { path: source, size: bytes, elapsed: started.elapsed() })?;
                continue;
            }
            debug!("Cannot rename {source:?} -> {target:?}; copying");
        }
        to_copy.push((source, target));
    }

    if to_copy.is_empty() {
        stats.send(StatusUpdate::ScanDone { files: renamed.files, bytes: renamed.bytes })?;
        return Ok(());
    }

    let updater = Arc::new(MoveUpdater {
        inner: stats.clone(),
        renamed,
        kept: Mutex::new(HashSet::new()),
        failed: Mutex::new(HashSet::new()),
        pathless: AtomicU64::new(0),
    });
    let copy_sources = to_copy.iter().map(|(s, _)| s.clone()).collect();
    let copied = driver.copy_with_control(copy_sources, dest, updater.clone(), control.clone());
    let failed = std::mem::take(&mut *updater.failed.lock().unwrap_or_else(|e| e.into_inner()));
    let pathless = updater.pathless.load(Ordering::Relaxed);
    // Only per-file failures of a keep-going copy let the delete phase
    // run: every other error stopped the copy part way.
    let files_failed = match &copied {
        Ok(()) => None,
        Err(e) => match e.downcast_ref::<XcpError>() {
            Some(XcpError::FilesFailed(n)) if config.keep_going && pathless == 0 => Some(*n),
            _ => return copied,
        },
    };
    if files_failed.is_none() && (pathless > 0 || !failed.is_empty()) {
        let errors = pathless + failed.len() as u64;
        return Err(XcpError::CopyError(format!("{errors} error(s) during the copy; sources not deleted")).into());
    }

    let kept = std::mem::take(&mut *updater.kept.lock().unwrap_or_else(|e| e.into_inner()));
    let mut first_failed = None;
    for (source, target) in to_copy {
        delete_source(&source, &target, config, &kept, &failed, verify, &stats, &control, &mut first_failed)?;
    }
    match (first_failed, files_failed) {
        (Some(path), _) => Err(XcpError::VerifyFailed(path).into()),
        (None, Some(_)) => copied,
        (None, None) => Ok(()),
    }
}

/// Refuse to move a directory into itself.
fn check_not_inside(source: &Path, target: &Path) -> Result<()> {
    let Ok(src) = source.canonicalize() else {
        // A missing source fails in the copy with its own error.
        return Ok(());
    };
    let parent = match target.parent() {
        Some(p) if !empty_path(p) => p,
        _ => Path::new("."),
    };
    let Ok(parent) = parent.canonicalize() else {
        return Ok(());
    };
    let resolved = match target.file_name() {
        Some(name) => parent.join(name),
        None => parent,
    };
    if resolved == src {
        return Err(XcpError::InvalidDestination("Source and destination are the same.").into());
    }
    if resolved.starts_with(&src) {
        return Err(XcpError::InvalidDestination("Cannot move a source into itself.").into());
    }
    Ok(())
}

/// Whether to try a rename: same device, and no option that makes the
/// copy differ from the source tree.
fn can_rename(source: &Path, target: &Path, config: &Config) -> Result<bool> {
    if config.dereference {
        return Ok(false);
    }
    let smeta = source.symlink_metadata()?;
    if config.gitignore && smeta.is_dir() {
        return Ok(false);
    }
    let parent = match target.parent() {
        Some(p) if !empty_path(p) => p,
        _ => Path::new("."),
    };
    let same = parent.metadata().is_ok_and(|m| m.dev() == smeta.dev());
    Ok(same)
}

/// Number and total size of the regular files under `path` (or `path`
/// itself), not following symlinks.
fn tree_size(path: &Path) -> Result<(u64, u64)> {
    let (mut files, mut bytes) = (0, 0);
    for entry in WalkDir::new(path).follow_root_links(false) {
        let meta = entry?.metadata()?;
        if meta.is_file() {
            files += 1;
            bytes += meta.len();
        }
    }
    Ok((files, bytes))
}

/// Delete the copied tree `source`: files whose `target` passes
/// `verify`, then directories bottom up, as far as they are empty.
/// Paths in `kept` (destination kept by the conflict policy) and in
/// `failed` (the copy failed; also anything below them) stay.
#[allow(clippy::too_many_arguments)]
fn delete_source(
    source: &Path,
    target_base: &Path,
    config: &Config,
    kept: &HashSet<PathBuf>,
    failed: &HashSet<PathBuf>,
    verify: Verify,
    stats: &Arc<dyn StatusUpdater>,
    control: &JobControl,
    first_failed: &mut Option<PathBuf>,
) -> Result<()> {
    let gitignore = parse_ignore(source, config)?;
    let mut dirs = Vec::new();
    for entry in WalkDir::new(source).follow_root_links(false)
        .into_iter()
        .filter_entry(|e| ignore_filter(e, &gitignore))
    {
        control.check()?;
        // The walker in operations.rs records a failure under the walked
        // path or, with `dereference`, the canonical one: match both.
        let is_failed = |p: &Path| !failed.is_empty() && p.ancestors().any(|a| failed.contains(a));
        let epath = match entry {
            Ok(e) => e.into_path(),
            // The copy's walk failed here too (an unreadable directory):
            // keep what lies below it and go on.
            Err(e) if e.path().is_some_and(is_failed) => {
                debug!("Keeping {:?}: its copy failed", e.path());
                continue;
            }
            Err(e) => return Err(e.into()),
        };
        // As the walker in operations.rs: `from` is what was copied,
        // `epath` is what the move deletes.
        let from = if config.dereference {
            match epath.canonicalize() {
                Ok(p) => p,
                Err(_) if is_failed(&epath) => {
                    debug!("Keeping {epath:?}: its copy failed");
                    continue;
                }
                Err(e) => return Err(e.into()),
            }
        } else {
            epath.clone()
        };
        if is_failed(&epath) || is_failed(&from) {
            debug!("Keeping {epath:?}: its copy failed");
            continue;
        }
        let rel = epath.strip_prefix(source)?;
        let target = if empty_path(rel) { target_base.to_path_buf() } else { target_base.join(rel) };
        let meta = from.symlink_metadata()?;

        // Decide on `epath` itself: with `dereference` a link to a
        // directory has a directory `meta`, but it is not one.
        if epath.symlink_metadata()?.is_dir() {
            dirs.push(epath);
            continue;
        }
        if meta.is_dir() {
            // The copy made a directory for the link but did not follow
            // it, so the link stays.
            info!("Keeping {epath:?}: a link to a directory");
            continue;
        }
        if kept.contains(&from) {
            debug!("Keeping {epath:?}: destination kept by the conflict policy");
            continue;
        }
        if verified(&from, &meta, &target, verify, control)? {
            debug!("Deleting moved source {epath:?}");
            remove_file(&epath)?;
        } else {
            warn!("Verification of {from:?} -> {target:?} failed; keeping the source");
            stats.send(StatusUpdate::Error { path: Some(from.clone()), err: XcpError::VerifyFailed(from.clone()) })?;
            first_failed.get_or_insert(from);
        }
    }

    for dir in dirs.iter().rev() {
        control.check()?;
        match remove_dir(dir) {
            Ok(()) => debug!("Deleted moved directory {dir:?}"),
            Err(e) if e.kind() == ErrorKind::DirectoryNotEmpty => {
                info!("Keeping {dir:?}: it still holds files that were not moved");
            }
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

/// Whether `target` is a faithful copy of `from` (metadata `meta`).
fn verified(from: &Path, meta: &Metadata, target: &Path, verify: Verify, control: &JobControl) -> Result<bool> {
    let Ok(tmeta) = target.symlink_metadata() else {
        return Ok(false);
    };
    let (sft, tft) = (meta.file_type(), tmeta.file_type());
    let ok = if sft.is_file() {
        tft.is_file() && meta.len() == tmeta.len()
            && (verify == Verify::Size || same_contents(from, target, meta.len(), control)?)
    } else if sft.is_symlink() {
        tft.is_symlink() && read_link(from)? == read_link(target)?
    } else {
        // Sockets, fifos, devices: recreated with the same type.
        sft.is_socket() == tft.is_socket() && sft.is_fifo() == tft.is_fifo()
            && sft.is_char_device() == tft.is_char_device()
            && sft.is_block_device() == tft.is_block_device()
    };
    Ok(ok)
}

/// Compare two regular files byte for byte, checking `control` before
/// each chunk. `len` is the expected length: the buffers are sized to
/// it (one byte more, so a file of that length ends in one read) up to
/// 1 MiB, as a fresh 1 MiB allocation per small file dominates the time.
fn same_contents(a: &Path, b: &Path, len: u64, control: &JobControl) -> Result<bool> {
    const CHUNK: u64 = 1 << 20;
    let size = len.saturating_add(1).min(CHUNK) as usize;
    let (mut fa, mut fb) = (File::open(a)?, File::open(b)?);
    let (mut ba, mut bb) = (vec![0u8; size], vec![0u8; size]);
    loop {
        control.check()?;
        let na = read_full(&mut fa, &mut ba)?;
        let nb = read_full(&mut fb, &mut bb)?;
        if na != nb || ba[..na] != bb[..nb] {
            return Ok(false);
        }
        if na == 0 {
            return Ok(true);
        }
    }
}

/// Read until `buf` is full or the file ends.
fn read_full(f: &mut File, buf: &mut [u8]) -> Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match f.read(&mut buf[n..])? {
            0 => break,
            r => n += r,
        }
    }
    Ok(n)
}

#[cfg(test)]
mod tests {
    use std::fs::{self, create_dir_all, write};
    use std::os::unix::fs::{symlink, MetadataExt};
    use std::sync::Mutex;

    use tempfile::TempDir;

    use super::*;
    use crate::config::Conflict;
    use crate::control::is_cancelled_error;
    use crate::drivers::{load_driver, Drivers};

    /// Records events; optionally tampers with a destination or cancels.
    #[derive(Default)]
    struct Recorder {
        events: Mutex<Vec<String>>,
        scan_done: Mutex<Option<(u64, u64)>>,
        /// On `FileEnd` of a source named `.0`, overwrite destination `.1`.
        tamper: Option<(String, PathBuf, Vec<u8>)>,
        cancel_on_copied: Option<JobControl>,
    }

    impl StatusUpdater for Recorder {
        fn send(&self, update: StatusUpdate) -> Result<()> {
            let ev = match &update {
                StatusUpdate::Copied(_) => {
                    if let Some(c) = &self.cancel_on_copied {
                        c.cancel();
                    }
                    "Copied".to_string()
                }
                StatusUpdate::Size(_) => "Size".to_string(),
                StatusUpdate::ScanDone { files, bytes } => {
                    *self.scan_done.lock().unwrap() = Some((*files, *bytes));
                    "ScanDone".to_string()
                }
                StatusUpdate::FileStart { .. } => "FileStart".to_string(),
                StatusUpdate::FileEnd { path, .. } => {
                    if let Some((name, dest, data)) = &self.tamper
                        && path.file_name().unwrap() == name.as_str()
                    {
                        write(dest, data)?;
                    }
                    "FileEnd".to_string()
                }
                StatusUpdate::Skipped { .. } => "Skipped".to_string(),
                StatusUpdate::Error { err, .. } => format!("Error: {err}"),
            };
            self.events.lock().unwrap().push(ev);
            Ok(())
        }
    }

    impl Recorder {
        fn errors(&self) -> Vec<String> {
            self.events.lock().unwrap().iter().filter(|e| e.starts_with("Error")).cloned().collect()
        }
    }

    /// src/{a (5 bytes), sub/b (3 bytes), sub/link -> a}
    fn make_tree(root: &Path) -> PathBuf {
        let src = root.join("src");
        create_dir_all(src.join("sub")).unwrap();
        write(src.join("a"), "aaaaa").unwrap();
        write(src.join("sub/b"), "bbb").unwrap();
        symlink("../a", src.join("sub/link")).unwrap();
        src
    }

    fn check_moved(dest: &Path) {
        assert_eq!(fs::read(dest.join("a")).unwrap(), b"aaaaa");
        assert_eq!(fs::read(dest.join("sub/b")).unwrap(), b"bbb");
        assert_eq!(read_link(dest.join("sub/link")).unwrap(), Path::new("../a"));
    }

    #[allow(clippy::too_many_arguments)]
    fn run(
        drv: Drivers,
        config: Config,
        sources: Vec<PathBuf>,
        dest: &Path,
        rec: &Arc<Recorder>,
        control: JobControl,
        verify: Verify,
        allow_rename: bool,
    ) -> Result<()> {
        let config = Arc::new(Config { workers: 2, ..config });
        let driver = load_driver(drv, &config)?;
        let stats: Arc<dyn StatusUpdater> = rec.clone();
        move_sources(&*driver, &config, sources, dest, stats, control, verify, allow_rename)
    }

    fn drivers() -> Vec<Drivers> {
        vec![Drivers::ParFile, #[cfg(feature = "parblock")] Drivers::ParBlock]
    }

    #[test]
    fn same_device_renames_tree() -> Result<()> {
        let tmp = TempDir::new()?;
        let src = make_tree(tmp.path());
        let ino = fs::metadata(src.join("a"))?.ino();
        let dest = tmp.path().join("dest");
        create_dir_all(&dest)?;
        let rec = Arc::new(Recorder::default());

        run(Drivers::ParFile, Config::default(), vec![src.clone()], &dest, &rec, JobControl::new(), Verify::Size, true)?;

        assert!(!src.exists());
        check_moved(&dest.join("src"));
        assert_eq!(fs::metadata(dest.join("src/a"))?.ino(), ino, "renamed, not copied");
        assert_eq!(*rec.events.lock().unwrap(), ["Size", "FileStart", "Copied", "FileEnd", "ScanDone"]);
        assert_eq!(*rec.scan_done.lock().unwrap(), Some((2, 8)));
        Ok(())
    }

    #[test]
    fn same_device_renames_file_to_new_name() -> Result<()> {
        let tmp = TempDir::new()?;
        let src = tmp.path().join("f");
        write(&src, "data")?;
        let dest = tmp.path().join("g");
        let rec = Arc::new(Recorder::default());

        run(Drivers::ParFile, Config::default(), vec![src.clone()], &dest, &rec, JobControl::new(), Verify::Size, true)?;

        assert!(!src.exists());
        assert_eq!(fs::read(&dest)?, b"data");
        assert_eq!(*rec.scan_done.lock().unwrap(), Some((1, 4)));
        Ok(())
    }

    #[test]
    fn copy_then_delete() -> Result<()> {
        for drv in drivers() {
            for verify in [Verify::Size, Verify::Contents] {
                let tmp = TempDir::new()?;
                let src = make_tree(tmp.path());
                let ino = fs::metadata(src.join("a"))?.ino();
                let dest = tmp.path().join("dest");
                create_dir_all(&dest)?;
                let rec = Arc::new(Recorder::default());

                run(drv, Config::default(), vec![src.clone()], &dest, &rec, JobControl::new(), verify, false)?;

                assert!(!src.exists(), "{drv:?}: source tree deleted");
                check_moved(&dest.join("src"));
                assert_ne!(fs::metadata(dest.join("src/a"))?.ino(), ino, "copied, not renamed");
                assert_eq!(*rec.scan_done.lock().unwrap(), Some((2, 8)));
                assert!(rec.errors().is_empty());
            }
        }
        Ok(())
    }

    #[test]
    fn existing_destination_falls_back_to_copy() -> Result<()> {
        // A rename never replaces: an existing target directory is merged
        // by the copy, then the source is deleted.
        let tmp = TempDir::new()?;
        let src = make_tree(tmp.path());
        let dest = tmp.path().join("dest");
        create_dir_all(dest.join("src"))?;
        write(dest.join("src/other"), "o")?;
        let rec = Arc::new(Recorder::default());

        run(Drivers::ParFile, Config::default(), vec![src.clone()], &dest, &rec, JobControl::new(), Verify::Size, true)?;

        assert!(!src.exists());
        check_moved(&dest.join("src"));
        assert!(dest.join("src/other").exists());
        Ok(())
    }

    #[test]
    fn skipped_sources_are_kept() -> Result<()> {
        let tmp = TempDir::new()?;
        let src = make_tree(tmp.path());
        let dest = tmp.path().join("dest");
        create_dir_all(dest.join("src/sub"))?;
        write(dest.join("src/sub/b"), "old")?;
        let rec = Arc::new(Recorder::default());
        let config = Config { conflict: Conflict::Skip, ..Config::default() };

        run(Drivers::ParFile, config, vec![src.clone()], &dest, &rec, JobControl::new(), Verify::Size, false)?;

        assert_eq!(fs::read(dest.join("src/sub/b"))?, b"old");
        assert_eq!(fs::read(src.join("sub/b"))?, b"bbb", "skipped source kept");
        assert!(!src.join("a").exists());
        assert!(!src.join("sub/link").exists());
        Ok(())
    }

    #[test]
    fn gitignored_files_stay() -> Result<()> {
        let tmp = TempDir::new()?;
        let src = make_tree(tmp.path());
        write(src.join(".gitignore"), "a\n")?;
        let dest = tmp.path().join("dest");
        create_dir_all(&dest)?;
        let rec = Arc::new(Recorder::default());
        let config = Config { gitignore: true, ..Config::default() };

        // Same device, but gitignore makes it a copy.
        run(Drivers::ParFile, config, vec![src.clone()], &dest, &rec, JobControl::new(), Verify::Size, true)?;

        assert!(!dest.join("src/a").exists());
        assert!(src.join("a").exists(), "ignored file not moved");
        assert!(!src.join("sub").exists());
        assert!(dest.join("src/sub/b").exists());
        Ok(())
    }

    #[test]
    fn verify_failure_keeps_source() -> Result<()> {
        // Size: the destination grows; Contents: same size, other bytes.
        for (verify, data) in [(Verify::Size, b"bbbb".to_vec()), (Verify::Contents, b"xxx".to_vec())] {
            let tmp = TempDir::new()?;
            let src = make_tree(tmp.path());
            let dest = tmp.path().join("dest");
            create_dir_all(&dest)?;
            let tamper = Some(("b".to_string(), dest.join("src/sub/b"), data));
            let rec = Arc::new(Recorder { tamper, ..Recorder::default() });

            let r = run(Drivers::ParFile, Config::default(), vec![src.clone()], &dest, &rec, JobControl::new(), verify, false);

            let err = r.unwrap_err();
            assert!(matches!(err.downcast_ref::<XcpError>(), Some(XcpError::VerifyFailed(_))), "{verify:?}: {err}");
            assert_eq!(rec.errors().len(), 1);
            assert_eq!(fs::read(src.join("sub/b"))?, b"bbb", "{verify:?}: source kept");
            assert!(!src.join("a").exists(), "{verify:?}: verified files deleted");
        }
        Ok(())
    }

    #[test]
    fn size_verify_misses_same_size_change() -> Result<()> {
        let tmp = TempDir::new()?;
        let src = make_tree(tmp.path());
        let dest = tmp.path().join("dest");
        create_dir_all(&dest)?;
        let tamper = Some(("b".to_string(), dest.join("src/sub/b"), b"xxx".to_vec()));
        let rec = Arc::new(Recorder { tamper, ..Recorder::default() });

        run(Drivers::ParFile, Config::default(), vec![src.clone()], &dest, &rec, JobControl::new(), Verify::Size, false)?;
        assert!(!src.exists());
        Ok(())
    }

    #[test]
    fn cancelled_move_deletes_nothing() -> Result<()> {
        for drv in drivers() {
            let tmp = TempDir::new()?;
            let src = make_tree(tmp.path());
            let dest = tmp.path().join("dest");
            create_dir_all(&dest)?;
            let control = JobControl::new();
            let rec = Arc::new(Recorder { cancel_on_copied: Some(control.clone()), ..Recorder::default() });

            let r = run(drv, Config::default(), vec![src.clone()], &dest, &rec, control, Verify::Size, false);

            assert!(is_cancelled_error(&r.unwrap_err()));
            check_moved(&src);
        }
        Ok(())
    }

    #[test]
    fn failed_copy_deletes_nothing() -> Result<()> {
        let tmp = TempDir::new()?;
        let src = make_tree(tmp.path());
        let dest = tmp.path().join("dest");
        create_dir_all(dest.join("src/sub"))?;
        write(dest.join("src/sub/b"), "old")?;
        let rec = Arc::new(Recorder::default());
        let config = Config { conflict: Conflict::Abort, ..Config::default() };

        let r = run(Drivers::ParFile, config, vec![src.clone()], &dest, &rec, JobControl::new(), Verify::Size, true);

        assert!(r.is_err());
        check_moved(&src);
        Ok(())
    }

    /// `make_tree` with `sub/b` unreadable, or `None` when it can be read
    /// anyway (root).
    fn tree_with_unreadable(root: &Path) -> Option<PathBuf> {
        use std::os::unix::fs::PermissionsExt;
        let src = make_tree(root);
        fs::set_permissions(src.join("sub/b"), fs::Permissions::from_mode(0o000)).unwrap();
        if File::open(src.join("sub/b")).is_ok() {
            eprintln!("skipped: unreadable file is readable (root?)");
            return None;
        }
        Some(src)
    }

    #[test]
    fn keep_going_moves_what_copied_and_keeps_failed_sources() -> Result<()> {
        for drv in drivers() {
            let tmp = TempDir::new()?;
            let Some(src) = tree_with_unreadable(tmp.path()) else { return Ok(()) };
            let dest = tmp.path().join("dest");
            create_dir_all(&dest)?;
            let rec = Arc::new(Recorder::default());
            let config = Config { keep_going: true, ..Config::default() };

            let r = run(drv, config, vec![src.clone()], &dest, &rec, JobControl::new(), Verify::Contents, false);

            let err = r.unwrap_err();
            assert!(matches!(err.downcast_ref::<XcpError>(), Some(XcpError::FilesFailed(1))), "{drv:?}: {err}");
            assert_eq!(rec.errors().len(), 1, "{drv:?}: only the failed file: {:?}", rec.errors());
            assert!(src.join("sub/b").symlink_metadata().is_ok(), "{drv:?}: failed source kept");
            assert!(!src.join("a").exists(), "{drv:?}: copied file deleted");
            assert!(src.join("sub/link").symlink_metadata().is_err(), "{drv:?}: copied link deleted");
            assert_eq!(fs::read(dest.join("src/a"))?, b"aaaaa");
            assert_eq!(read_link(dest.join("src/sub/link"))?, Path::new("../a"));
            assert!(!dest.join("src/sub/b").exists());
        }
        Ok(())
    }

    #[test]
    fn keep_going_keeps_directories_of_failed_sources_only() -> Result<()> {
        let tmp = TempDir::new()?;
        let Some(src) = tree_with_unreadable(tmp.path()) else { return Ok(()) };
        create_dir_all(src.join("other"))?;
        write(src.join("other/c"), "c")?;
        let dest = tmp.path().join("dest");
        create_dir_all(&dest)?;
        let rec = Arc::new(Recorder::default());
        let config = Config { keep_going: true, ..Config::default() };

        let r = run(Drivers::ParFile, config, vec![src.clone()], &dest, &rec, JobControl::new(), Verify::Size, false);

        assert!(r.is_err());
        assert!(!src.join("other").exists(), "emptied directory deleted");
        assert!(src.join("sub").is_dir() && src.is_dir(), "ancestors of the failed source kept");
        assert_eq!(fs::read(dest.join("src/other/c"))?, b"c");
        Ok(())
    }

    #[test]
    fn failed_file_without_keep_going_deletes_nothing() -> Result<()> {
        let tmp = TempDir::new()?;
        let Some(src) = tree_with_unreadable(tmp.path()) else { return Ok(()) };
        let dest = tmp.path().join("dest");
        create_dir_all(&dest)?;
        let rec = Arc::new(Recorder::default());

        let r = run(Drivers::ParFile, Config::default(), vec![src.clone()], &dest, &rec, JobControl::new(), Verify::Size, false);

        assert!(r.is_err());
        assert_eq!(fs::read(src.join("a"))?, b"aaaaa");
        assert!(src.join("sub/link").symlink_metadata().is_ok());
        Ok(())
    }

    #[test]
    fn refuses_move_into_itself() -> Result<()> {
        let tmp = TempDir::new()?;
        let src = make_tree(tmp.path());
        let rec = Arc::new(Recorder::default());

        let r = run(Drivers::ParFile, Config::default(), vec![src.clone()], &src.join("sub"), &rec, JobControl::new(), Verify::Size, false);

        assert!(matches!(r.unwrap_err().downcast_ref::<XcpError>(), Some(XcpError::InvalidDestination(_))));
        check_moved(&src);
        assert!(!src.join("sub/src").exists());
        Ok(())
    }

    #[test]
    fn dereferenced_directory_link_is_kept() -> Result<()> {
        let tmp = TempDir::new()?;
        let src = make_tree(tmp.path());
        let outside = tmp.path().join("outside");
        create_dir_all(&outside)?;
        write(outside.join("c"), "c")?;
        symlink(&outside, src.join("dirlink"))?;
        let dest = tmp.path().join("dest");
        create_dir_all(&dest)?;
        let rec = Arc::new(Recorder::default());
        let config = Config { dereference: true, ..Config::default() };

        run(Drivers::ParFile, config, vec![src.clone()], &dest, &rec, JobControl::new(), Verify::Size, true)?;

        assert!(rec.errors().is_empty());
        assert!(src.join("dirlink").symlink_metadata()?.is_symlink(), "directory link kept");
        assert!(outside.join("c").exists());
        assert!(!src.join("a").exists() && !src.join("sub").exists());
        assert_eq!(fs::read(dest.join("src/a"))?, b"aaaaa");
        Ok(())
    }

    #[test]
    fn refuses_move_onto_itself() -> Result<()> {
        let tmp = TempDir::new()?;
        let src = make_tree(tmp.path());
        let rec = Arc::new(Recorder::default());
        let config = Config { no_target_directory: true, ..Config::default() };

        let r = run(Drivers::ParFile, config, vec![src.clone()], &src, &rec, JobControl::new(), Verify::Size, true);

        let err = r.unwrap_err();
        assert!(err.to_string().contains("Source and destination are the same"), "{err}");
        check_moved(&src);
        Ok(())
    }

    #[test]
    fn several_sources_need_a_directory() -> Result<()> {
        let tmp = TempDir::new()?;
        let (a, b) = (tmp.path().join("a"), tmp.path().join("b"));
        write(&a, "a")?;
        write(&b, "b")?;
        let rec = Arc::new(Recorder::default());

        let r = run(Drivers::ParFile, Config::default(), vec![a.clone(), b.clone()], &tmp.path().join("none"), &rec, JobControl::new(), Verify::Size, true);

        assert!(r.is_err());
        assert!(a.exists() && b.exists());
        Ok(())
    }

    /// Buffers sized to the file: equal and differing contents at the
    /// buffer boundaries, and a file longer than the expected length.
    #[test]
    fn same_contents_sizes() -> Result<()> {
        let tmp = TempDir::new()?;
        let (a, b) = (tmp.path().join("a"), tmp.path().join("b"));
        let control = JobControl::new();
        let big = (1usize << 20) + 3;
        for n in [0, 1, 4096, (1 << 20) - 1, 1 << 20, big] {
            let data: Vec<u8> = (0..n).map(|i| (i % 251) as u8).collect();
            write(&a, &data)?;
            write(&b, &data)?;
            assert!(same_contents(&a, &b, n as u64, &control)?, "equal {n}");
            if n > 0 {
                let mut other = data.clone();
                other[n - 1] ^= 1;
                write(&b, &other)?;
                assert!(!same_contents(&a, &b, n as u64, &control)?, "last byte differs {n}");
            }
            // The target grew past the length the buffers were sized for.
            let mut longer = data.clone();
            longer.push(7);
            write(&b, &longer)?;
            assert!(!same_contents(&a, &b, n as u64, &control)?, "longer {n}");
            // Both grew equally: still compared to the end.
            write(&a, &longer)?;
            assert!(same_contents(&a, &b, n as u64, &control)?, "both longer {n}");
        }
        Ok(())
    }

    /// `n` directories `d<i>` under `src`, each holding one file.
    fn many_dirs(src: &Path, n: usize) {
        for i in 0..n {
            create_dir_all(src.join(format!("d{i}"))).unwrap();
            write(src.join(format!("d{i}/f")), format!("{i}")).unwrap();
        }
    }

    #[test]
    fn keep_going_delete_skips_unreadable_directory() -> Result<()> {
        use std::os::unix::fs::PermissionsExt;
        for drv in drivers() {
            let tmp = TempDir::new()?;
            let src = tmp.path().join("src");
            create_dir_all(src.join("locked"))?;
            write(src.join("locked/x"), "x")?;
            many_dirs(&src, 30);
            fs::set_permissions(src.join("locked"), fs::Permissions::from_mode(0o000))?;
            if fs::read_dir(src.join("locked")).is_ok() {
                eprintln!("skipped: unreadable directory is readable (root?)");
                return Ok(());
            }
            let dest = tmp.path().join("dest");
            create_dir_all(&dest)?;
            let rec = Arc::new(Recorder::default());
            let config = Config { keep_going: true, ..Config::default() };

            let r = run(drv, config, vec![src.clone()], &dest, &rec, JobControl::new(), Verify::Contents, false);

            fs::set_permissions(src.join("locked"), fs::Permissions::from_mode(0o755))?;
            let err = r.unwrap_err();
            assert!(matches!(err.downcast_ref::<XcpError>(), Some(XcpError::FilesFailed(1))), "{drv:?}: {err}");
            for i in 0..30 {
                assert!(!src.join(format!("d{i}")).exists(), "{drv:?}: d{i} deleted");
                assert_eq!(fs::read(dest.join(format!("src/d{i}/f")))?, format!("{i}").as_bytes());
            }
            assert!(src.join("locked/x").exists(), "{drv:?}: locked kept");
        }
        Ok(())
    }

    #[test]
    fn keep_going_dereference_delete_skips_dangling_link_via_linked_parent() -> Result<()> {
        let tmp = TempDir::new()?;
        let real = tmp.path().join("real");
        let src_real = real.join("src");
        create_dir_all(&src_real)?;
        many_dirs(&src_real, 3);
        symlink("nowhere", src_real.join("dangling"))?;
        // The source is named through a linked parent: the walked and the
        // canonical paths differ.
        symlink(&real, tmp.path().join("alias"))?;
        let src = tmp.path().join("alias/src");
        let dest = tmp.path().join("dest");
        create_dir_all(&dest)?;
        let rec = Arc::new(Recorder::default());
        let config = Config { keep_going: true, dereference: true, ..Config::default() };

        let r = run(Drivers::ParFile, config, vec![src.clone()], &dest, &rec, JobControl::new(), Verify::Contents, false);

        let err = r.unwrap_err();
        assert!(matches!(err.downcast_ref::<XcpError>(), Some(XcpError::FilesFailed(1))), "{err}");
        assert_eq!(rec.errors().len(), 1, "only the dangling link: {:?}", rec.errors());
        for i in 0..3 {
            assert!(!src_real.join(format!("d{i}")).exists(), "d{i} deleted");
        }
        assert!(src_real.join("dangling").symlink_metadata().is_ok(), "dangling link kept");
        Ok(())
    }
}
