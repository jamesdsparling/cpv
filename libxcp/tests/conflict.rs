//! Conflict policy (`Config::conflict`) and the `Skipped` event.

use std::fs::{self, File};
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, SystemTime};

use libxcp::config::{Backup, Config, Conflict};
use libxcp::drivers::{load_driver, Drivers};
use libxcp::errors::{Result, XcpError};
use libxcp::feedback::{ChannelUpdater, SkipReason, StatusUpdate, StatusUpdater};
use tempfile::TempDir;

fn drivers() -> Vec<Drivers> {
    vec![Drivers::ParFile, Drivers::ParBlock]
}

/// Copy `src` into `dest` with the given policy; return the driver
/// result and every event sent.
fn run(drv: Drivers, conflict: Conflict, src: &Path, dest: &Path) -> (Result<()>, Vec<StatusUpdate>) {
    run_with(drv, Config { conflict, ..Config::default() }, src, dest)
}

fn run_with(drv: Drivers, config: Config, src: &Path, dest: &Path) -> (Result<()>, Vec<StatusUpdate>) {
    let config = Arc::new(Config { workers: 2, ..config });
    let updater = ChannelUpdater::new(&config);
    let rx = updater.rx_channel();
    let stats: Arc<dyn StatusUpdater> = Arc::new(updater);
    let driver = load_driver(drv, &config).unwrap();
    let sources = vec![src.to_path_buf()];
    let d = dest.to_path_buf();
    let handle = thread::spawn(move || driver.copy(sources, &d, stats));
    let events: Vec<StatusUpdate> = rx.iter().collect();
    (handle.join().unwrap(), events)
}

fn skipped(events: &[StatusUpdate]) -> Vec<(PathBuf, SkipReason)> {
    let mut v: Vec<_> = events.iter()
        .filter_map(|e| match e {
            StatusUpdate::Skipped { path, reason } => Some((path.clone(), *reason)),
            _ => None,
        })
        .collect();
    v.sort_by(|a, b| a.0.cmp(&b.0));
    v
}

fn scan_done(events: &[StatusUpdate]) -> (u64, u64) {
    events.iter()
        .find_map(|e| match e {
            StatusUpdate::ScanDone { files, bytes } => Some((*files, *bytes)),
            _ => None,
        })
        .expect("no ScanDone")
}

fn set_mtime(path: &Path, t: SystemTime) {
    File::options().write(true).open(path).unwrap().set_modified(t).unwrap();
}

fn mtime(path: &Path) -> SystemTime {
    fs::metadata(path).unwrap().modified().unwrap()
}

/// Source tree `src/{a,b,c}` and a destination that already holds
/// `src/a` (different content) and `src/b` (an identical finished copy).
struct Tree {
    _dir: TempDir,
    src: PathBuf,
    dest: PathBuf,
    out: PathBuf,
}

fn tree() -> Tree {
    let dir = TempDir::new().unwrap();
    let src = dir.path().join("src");
    let dest = dir.path().join("dest");
    let out = dest.join("src");
    fs::create_dir_all(&src).unwrap();
    fs::create_dir_all(&out).unwrap();
    let old = SystemTime::now() - Duration::from_secs(3600);

    fs::write(src.join("a"), "new a").unwrap();
    fs::write(src.join("b"), "same b").unwrap();
    fs::write(src.join("c"), "only in source").unwrap();
    set_mtime(&src.join("b"), old);

    // Same size as the source; mtimes set apart, as writes in the same
    // clock tick share an mtime.
    fs::write(out.join("a"), "old a").unwrap();
    set_mtime(&out.join("a"), old - Duration::from_secs(60));
    fs::write(out.join("b"), "same b").unwrap();
    set_mtime(&out.join("b"), old);

    Tree { _dir: dir, src, dest, out }
}

#[test]
fn conflict_from_str() {
    assert_eq!("overwrite".parse::<Conflict>().unwrap(), Conflict::Overwrite);
    assert_eq!("skip".parse::<Conflict>().unwrap(), Conflict::Skip);
    assert_eq!("Skip-Identical".parse::<Conflict>().unwrap(), Conflict::SkipIdentical);
    assert_eq!("backup".parse::<Conflict>().unwrap(), Conflict::Backup);
    assert_eq!("abort".parse::<Conflict>().unwrap(), Conflict::Abort);
    assert!("clobber".parse::<Conflict>().is_err());
    assert_eq!(Config::default().conflict, Conflict::Overwrite);
}

#[test]
fn overwrite_replaces_existing() {
    for drv in drivers() {
        let t = tree();
        let (r, events) = run(drv, Conflict::Overwrite, &t.src, &t.dest);
        r.unwrap();
        assert!(skipped(&events).is_empty());
        assert_eq!(fs::read_to_string(t.out.join("a")).unwrap(), "new a");
        assert_eq!(fs::read_to_string(t.out.join("c")).unwrap(), "only in source");
        assert_eq!(scan_done(&events).0, 3);
    }
}

#[test]
fn skip_keeps_existing_and_merges_dirs() {
    for drv in drivers() {
        let t = tree();
        let (r, events) = run(drv, Conflict::Skip, &t.src, &t.dest);
        r.unwrap();
        assert_eq!(skipped(&events), vec![
            (t.src.join("a"), SkipReason::Exists),
            (t.src.join("b"), SkipReason::Exists),
        ]);
        assert_eq!(fs::read_to_string(t.out.join("a")).unwrap(), "old a");
        assert_eq!(fs::read_to_string(t.out.join("c")).unwrap(), "only in source");
        // Skipped files are left out of the totals.
        assert_eq!(scan_done(&events), (1, "only in source".len() as u64));
        assert!(!events.iter().any(|e| matches!(e, StatusUpdate::Error { .. })));
    }
}

#[test]
fn skip_identical_skips_only_finished_copies() {
    for drv in drivers() {
        let t = tree();
        // An interrupted copy: right size (preallocated) but its own mtime.
        fs::write(t.src.join("d"), "dddd").unwrap();
        fs::write(t.out.join("d"), "\0\0\0\0").unwrap();
        set_mtime(&t.out.join("d"), mtime(&t.src.join("d")) + Duration::from_secs(1));

        let (r, events) = run(drv, Conflict::SkipIdentical, &t.src, &t.dest);
        r.unwrap();
        assert_eq!(skipped(&events), vec![(t.src.join("b"), SkipReason::Identical)]);
        assert_eq!(fs::read_to_string(t.out.join("a")).unwrap(), "new a");
        assert_eq!(fs::read_to_string(t.out.join("d")).unwrap(), "dddd");
        assert_eq!(mtime(&t.out.join("d")), mtime(&t.src.join("d")));
        assert_eq!(fs::read_to_string(t.out.join("c")).unwrap(), "only in source");
        assert_eq!(scan_done(&events).0, 3);
    }
}

#[test]
fn skip_identical_compares_symlinks() {
    for drv in drivers() {
        let t = tree();
        symlink("a", t.src.join("same")).unwrap();
        symlink("a", t.out.join("same")).unwrap();
        symlink("b", t.src.join("moved")).unwrap();
        symlink("c", t.out.join("moved")).unwrap();

        let (r, events) = run(drv, Conflict::SkipIdentical, &t.src, &t.dest);
        r.unwrap();
        assert_eq!(skipped(&events), vec![
            (t.src.join("b"), SkipReason::Identical),
            (t.src.join("same"), SkipReason::Identical),
        ]);
        assert_eq!(fs::read_link(t.out.join("same")).unwrap(), Path::new("a"));
        assert_eq!(fs::read_link(t.out.join("moved")).unwrap(), Path::new("b"));
    }
}

#[test]
fn overwrite_replaces_symlinks() {
    for drv in drivers() {
        let t = tree();
        symlink("b", t.src.join("moved")).unwrap();
        symlink("c", t.out.join("moved")).unwrap();
        // A dangling destination link is replaced too.
        symlink("a", t.src.join("dangling")).unwrap();
        symlink("missing", t.out.join("dangling")).unwrap();

        let (r, events) = run(drv, Conflict::Overwrite, &t.src, &t.dest);
        r.unwrap();
        assert!(skipped(&events).is_empty());
        assert_eq!(fs::read_link(t.out.join("moved")).unwrap(), Path::new("b"));
        assert_eq!(fs::read_link(t.out.join("dangling")).unwrap(), Path::new("a"));
    }
}

#[test]
fn overwrite_with_backup_keeps_old_symlink() {
    for drv in drivers() {
        let t = tree();
        symlink("b", t.src.join("moved")).unwrap();
        symlink("c", t.out.join("moved")).unwrap();

        // A dangling link is backed up too (its target need not exist).
        symlink("a", t.src.join("dangling")).unwrap();
        symlink("missing", t.out.join("dangling")).unwrap();

        let config = Config { conflict: Conflict::Overwrite, backup: Backup::Numbered, ..Config::default() };
        let (r, _events) = run_with(drv, config, &t.src, &t.dest);
        r.unwrap();
        assert_eq!(fs::read_link(t.out.join("moved")).unwrap(), Path::new("b"));
        assert_eq!(fs::read_link(t.out.join("moved.~1~")).unwrap(), Path::new("c"));
        assert_eq!(fs::read_link(t.out.join("dangling")).unwrap(), Path::new("a"));
        assert_eq!(fs::read_link(t.out.join("dangling.~1~")).unwrap(), Path::new("missing"));
    }
}

/// Replace the destination files `a` and `c` with symlinks to files
/// outside the destination tree: `a` to an existing file, `c` to a
/// missing one. Returns the two link targets.
fn link_dest_files(t: &Tree) -> (PathBuf, PathBuf) {
    let outside = t.dest.parent().unwrap();
    let victim = outside.join("victim");
    let missing = outside.join("missing");
    fs::write(&victim, "victim").unwrap();
    fs::remove_file(t.out.join("a")).unwrap();
    symlink(&victim, t.out.join("a")).unwrap();
    symlink(&missing, t.out.join("c")).unwrap();
    (victim, missing)
}

#[test]
fn copy_never_writes_through_destination_symlink() {
    for conflict in [Conflict::Overwrite, Conflict::SkipIdentical] {
        for drv in drivers() {
            let t = tree();
            let (victim, missing) = link_dest_files(&t);

            let (r, _events) = run(drv, conflict, &t.src, &t.dest);
            r.unwrap();
            for (name, content) in [("a", "new a"), ("c", "only in source")] {
                let p = t.out.join(name);
                assert!(p.symlink_metadata().unwrap().is_file(), "{conflict:?} {drv:?}: {p:?}");
                assert_eq!(fs::read_to_string(&p).unwrap(), content);
            }
            assert_eq!(fs::read_to_string(&victim).unwrap(), "victim");
            assert!(missing.symlink_metadata().is_err());
        }
    }
}

#[test]
fn overwrite_with_backup_keeps_destination_symlink() {
    for drv in drivers() {
        let t = tree();
        let (victim, missing) = link_dest_files(&t);

        let config = Config { conflict: Conflict::Overwrite, backup: Backup::Numbered, ..Config::default() };
        let (r, _events) = run_with(drv, config, &t.src, &t.dest);
        r.unwrap();
        assert!(t.out.join("a").symlink_metadata().unwrap().is_file());
        assert_eq!(fs::read_to_string(t.out.join("a")).unwrap(), "new a");
        assert_eq!(fs::read_link(t.out.join("a.~1~")).unwrap(), victim);
        assert_eq!(fs::read_to_string(&victim).unwrap(), "victim");
        assert!(t.out.join("c").symlink_metadata().unwrap().is_file());
        assert_eq!(fs::read_link(t.out.join("c.~1~")).unwrap(), missing);
        assert!(missing.symlink_metadata().is_err());
    }
}

#[test]
fn backup_renames_existing() {
    for drv in drivers() {
        let t = tree();
        let (r, events) = run(drv, Conflict::Backup, &t.src, &t.dest);
        r.unwrap();
        assert!(skipped(&events).is_empty());
        assert_eq!(fs::read_to_string(t.out.join("a")).unwrap(), "new a");
        assert_eq!(fs::read_to_string(t.out.join("a.~1~")).unwrap(), "old a");
        assert!(t.out.join("b.~1~").exists());
        // No backup for a file that did not exist.
        assert!(!t.out.join("c.~1~").exists());
    }
}

#[test]
fn abort_stops_at_first_existing() {
    for drv in drivers() {
        let t = tree();
        let (r, events) = run(drv, Conflict::Abort, &t.src, &t.dest);
        let err = r.unwrap_err();
        assert!(matches!(err.downcast_ref::<XcpError>(), Some(XcpError::EarlyShutdown(_))), "{err}");
        assert!(events.iter().any(|e| matches!(e, StatusUpdate::Error { path: Some(_), err: XcpError::DestinationExists(..) })));
        assert!(skipped(&events).is_empty());
        assert_eq!(fs::read_to_string(t.out.join("a")).unwrap(), "old a");
    }
}

/// Resume after an interrupted run that had started `src/c` and left
/// it partial: `resume_paths` names it, so it is copied again, while
/// every other path keeps `conflict`.
fn resume(drv: Drivers, conflict: Conflict, t: &Tree) -> (Result<()>, Vec<StatusUpdate>) {
    fs::write(t.out.join("c"), "only").unwrap();
    let paths = [t.src.join("c")].into_iter().collect();
    let config = Config { conflict, resume_paths: Some(Arc::new(paths)), ..Config::default() };
    run_with(drv, config, &t.src, &t.dest)
}

#[test]
fn conflict_for_resumed_paths() {
    let config = Config {
        conflict: Conflict::Skip,
        resume_paths: Some(Arc::new([PathBuf::from("/s/c")].into_iter().collect())),
        ..Config::default()
    };
    assert_eq!(config.conflict_for(Path::new("/s/c")), Conflict::SkipIdentical);
    assert_eq!(config.conflict_for(Path::new("/s/a")), Conflict::Skip);
    assert_eq!(Config::default().conflict_for(Path::new("/s/c")), Conflict::Overwrite);
}

#[test]
fn resume_of_skip_keeps_differing_existing_file() {
    for drv in drivers() {
        let t = tree();
        let (r, events) = resume(drv, Conflict::Skip, &t);
        r.unwrap();
        assert_eq!(fs::read_to_string(t.out.join("a")).unwrap(), "old a");
        assert_eq!(fs::read_to_string(t.out.join("c")).unwrap(), "only in source");
        assert_eq!(skipped(&events), [
            (t.src.join("a"), SkipReason::Exists),
            (t.src.join("b"), SkipReason::Identical),
        ]);
    }
}

#[test]
fn resume_of_backup_still_backs_up() {
    for drv in drivers() {
        let t = tree();
        let (r, _) = resume(drv, Conflict::Backup, &t);
        r.unwrap();
        assert_eq!(fs::read_to_string(t.out.join("a")).unwrap(), "new a");
        assert_eq!(fs::read_to_string(t.out.join("a.~1~")).unwrap(), "old a");
        assert_eq!(fs::read_to_string(t.out.join("c")).unwrap(), "only in source");
        // The partial file was the job's own: no backup of it.
        assert!(!t.out.join("c.~1~").exists());
    }
}

#[test]
fn resume_of_abort_merges_its_own_dirs_and_completes_partial() {
    for drv in drivers() {
        let t = tree();
        // Before the job only `b` (identical) was there; the
        // interrupted run made `dest/src` and part of `c`.
        fs::remove_file(t.out.join("a")).unwrap();
        let (r, events) = resume(drv, Conflict::Abort, &t);
        r.unwrap();
        assert_eq!(fs::read_to_string(t.out.join("a")).unwrap(), "new a");
        assert_eq!(fs::read_to_string(t.out.join("c")).unwrap(), "only in source");
        assert_eq!(skipped(&events), [(t.src.join("b"), SkipReason::Identical)]);

        // A differing file the job did not write still aborts.
        let t = tree();
        let (r, _) = resume(drv, Conflict::Abort, &t);
        assert!(r.is_err());
        assert_eq!(fs::read_to_string(t.out.join("a")).unwrap(), "old a");
    }
}
