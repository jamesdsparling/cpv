//! Keep-going mode (`Config::keep_going`): a file that cannot be copied
//! is reported once and the other files are still copied (#16).

use std::fs::{self, Permissions};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use libxcp::config::{Config, Reflink, Verify};
use libxcp::control::JobControl;
use libxcp::drivers::{load_driver, Drivers};
use libxcp::errors::{Result, XcpError};
use libxcp::feedback::{StatusUpdate, StatusUpdater};
use libxcp::mover::move_with_control;
use tempfile::TempDir;

/// Keeps the errors: path and message.
#[derive(Default)]
struct Errors(Mutex<Vec<(Option<PathBuf>, String)>>);

impl StatusUpdater for Errors {
    fn send(&self, update: StatusUpdate) -> Result<()> {
        if let StatusUpdate::Error { path, err } = update {
            self.0.lock().unwrap().push((path, err.to_string()));
        }
        Ok(())
    }
}

fn drivers() -> Vec<Drivers> {
    vec![Drivers::ParFile, Drivers::ParBlock]
}

/// A source tree `src/{a,b,c}` where `b` cannot be read, or `None`
/// when it can be read anyway (root).
fn tree_with_unreadable(dir: &Path) -> Option<PathBuf> {
    let src = dir.join("src");
    fs::create_dir(&src).unwrap();
    fs::write(src.join("a"), vec![1u8; 10000]).unwrap();
    fs::write(src.join("b"), vec![2u8; 10000]).unwrap();
    fs::write(src.join("c"), vec![3u8; 10000]).unwrap();
    fs::set_permissions(src.join("b"), Permissions::from_mode(0o000)).unwrap();
    if fs::read(src.join("b")).is_ok() {
        eprintln!("skipping: unreadable file is readable (root?)");
        return None;
    }
    Some(src)
}

fn config(keep_going: bool) -> Arc<Config> {
    Arc::new(Config {
        workers: 2,
        block_size: 4096,
        reflink: Reflink::Never,
        keep_going,
        ..Config::default()
    })
}

#[test]
fn unreadable_file_is_reported_and_others_copied() {
    for driver in drivers() {
        let dir = TempDir::new().unwrap();
        let Some(src) = tree_with_unreadable(dir.path()) else { return };
        let dest = dir.path().join("dest");

        let errors = Arc::new(Errors::default());
        let r = load_driver(driver, &config(true)).unwrap()
            .copy(vec![src.clone()], &dest, errors.clone());

        let err = r.expect_err("a failed file fails the result");
        assert!(matches!(err.downcast_ref::<XcpError>(), Some(XcpError::FilesFailed(1))),
                "{driver:?}: expected FilesFailed(1), got {err}");
        assert_eq!(fs::read(dest.join("a")).unwrap(), vec![1u8; 10000], "{driver:?}");
        assert_eq!(fs::read(dest.join("c")).unwrap(), vec![3u8; 10000], "{driver:?}");
        assert!(!dest.join("b").exists(), "{driver:?}: failed file left at destination");
        let errors = errors.0.lock().unwrap();
        assert_eq!(errors.len(), 1, "{driver:?}: errors reported: {errors:?}");
        assert_eq!(errors[0].0, Some(src.join("b")), "{driver:?}: error does not name the file");
        assert!(errors[0].1.contains("Permission denied"), "{driver:?}: {}", errors[0].1);
    }
}

#[test]
fn no_failures_is_ok() {
    for driver in drivers() {
        let dir = TempDir::new().unwrap();
        let src = dir.path().join("src");
        fs::create_dir(&src).unwrap();
        fs::write(src.join("a"), b"a").unwrap();
        let dest = dir.path().join("dest");

        let errors = Arc::new(Errors::default());
        load_driver(driver, &config(true)).unwrap()
            .copy(vec![src], &dest, errors.clone())
            .unwrap();
        assert_eq!(fs::read(dest.join("a")).unwrap(), b"a");
        assert!(errors.0.lock().unwrap().is_empty());
    }
}

#[test]
fn default_still_stops_on_error() {
    for driver in drivers() {
        let dir = TempDir::new().unwrap();
        let Some(src) = tree_with_unreadable(dir.path()) else { return };
        let dest = dir.path().join("dest");

        let errors = Arc::new(Errors::default());
        let r = load_driver(driver, &config(false)).unwrap()
            .copy(vec![src.clone()], &dest, errors.clone());

        let err = r.expect_err("an unreadable file fails the copy");
        assert!(!matches!(err.downcast_ref::<XcpError>(), Some(XcpError::FilesFailed(_))),
                "{driver:?}: keep-going result without keep_going");
        let errors = errors.0.lock().unwrap();
        assert_eq!(errors.first().map(|e| e.0.clone()), Some(Some(src.join("b"))),
                   "{driver:?}: error does not name the file: {errors:?}");
    }
}

/// A source tree `src/` with an unreadable directory `locked/` (made
/// first, so first in readdir order on most filesystems) and 30
/// directories `d0..d29` of one file each, or `None` when `locked/` can
/// be read anyway (root).
fn tree_with_unreadable_dir(dir: &Path) -> Option<PathBuf> {
    let src = dir.join("src");
    fs::create_dir(&src).unwrap();
    let locked = src.join("locked");
    fs::create_dir(&locked).unwrap();
    fs::write(locked.join("hidden"), b"x").unwrap();
    for i in 0..30 {
        let d = src.join(format!("d{i}"));
        fs::create_dir(&d).unwrap();
        fs::write(d.join("f"), format!("file {i}")).unwrap();
    }
    fs::set_permissions(&locked, Permissions::from_mode(0o000)).unwrap();
    if fs::read_dir(&locked).is_ok() {
        fs::set_permissions(&locked, Permissions::from_mode(0o755)).unwrap();
        eprintln!("skipping: unreadable directory is readable (root?)");
        return None;
    }
    Some(src)
}

#[test]
fn unreadable_dir_is_reported_and_others_copied() {
    for driver in drivers() {
        let dir = TempDir::new().unwrap();
        let Some(src) = tree_with_unreadable_dir(dir.path()) else { return };
        let dest = dir.path().join("dest");

        let errors = Arc::new(Errors::default());
        let r = load_driver(driver, &config(true)).unwrap()
            .copy(vec![src.clone()], &dest, errors.clone());
        // Let TempDir remove it.
        fs::set_permissions(src.join("locked"), Permissions::from_mode(0o755)).unwrap();

        let err = r.expect_err("a failed directory fails the result");
        assert!(matches!(err.downcast_ref::<XcpError>(), Some(XcpError::FilesFailed(1))),
                "{driver:?}: expected FilesFailed(1), got {err}");
        for i in 0..30 {
            assert_eq!(fs::read_to_string(dest.join(format!("d{i}/f"))).unwrap(), format!("file {i}"),
                       "{driver:?}: d{i}");
        }
        assert!(!dest.join("locked/hidden").exists(), "{driver:?}");
        let errors = errors.0.lock().unwrap();
        assert_eq!(errors.len(), 1, "{driver:?}: errors reported: {errors:?}");
        assert_eq!(errors[0].0, Some(src.join("locked")), "{driver:?}: error does not name the directory");
        assert!(errors[0].1.contains("Permission denied"), "{driver:?}: {}", errors[0].1);
    }
}

#[test]
fn unreadable_dir_and_file_are_both_counted() {
    for driver in drivers() {
        let dir = TempDir::new().unwrap();
        let Some(src) = tree_with_unreadable_dir(dir.path()) else { return };
        fs::write(src.join("d0/locked"), b"y").unwrap();
        fs::set_permissions(src.join("d0/locked"), Permissions::from_mode(0o000)).unwrap();
        let dest = dir.path().join("dest");

        let errors = Arc::new(Errors::default());
        let r = load_driver(driver, &config(true)).unwrap()
            .copy(vec![src.clone()], &dest, errors.clone());
        fs::set_permissions(src.join("locked"), Permissions::from_mode(0o755)).unwrap();

        let err = r.expect_err("failures fail the result");
        assert!(matches!(err.downcast_ref::<XcpError>(), Some(XcpError::FilesFailed(2))),
                "{driver:?}: expected FilesFailed(2), got {err}");
        assert_eq!(fs::read_to_string(dest.join("d29/f")).unwrap(), "file 29", "{driver:?}");
        assert_eq!(errors.0.lock().unwrap().len(), 2, "{driver:?}");
    }
}

#[test]
fn dangling_link_with_dereference_is_reported_and_others_copied() {
    for driver in drivers() {
        let dir = TempDir::new().unwrap();
        let src = dir.path().join("src");
        fs::create_dir(&src).unwrap();
        fs::write(src.join("a"), b"a").unwrap();
        std::os::unix::fs::symlink(dir.path().join("missing"), src.join("dangling")).unwrap();
        fs::write(src.join("z"), b"z").unwrap();
        let dest = dir.path().join("dest");

        let config = Arc::new(Config { dereference: true, ..(*config(true)).clone() });
        let errors = Arc::new(Errors::default());
        let r = load_driver(driver, &config).unwrap()
            .copy(vec![src.clone()], &dest, errors.clone());

        let err = r.expect_err("a dangling link fails the result");
        assert!(matches!(err.downcast_ref::<XcpError>(), Some(XcpError::FilesFailed(1))),
                "{driver:?}: expected FilesFailed(1), got {err}");
        assert_eq!(fs::read(dest.join("a")).unwrap(), b"a", "{driver:?}");
        assert_eq!(fs::read(dest.join("z")).unwrap(), b"z", "{driver:?}");
        let errors = errors.0.lock().unwrap();
        assert_eq!(errors.len(), 1, "{driver:?}: errors reported: {errors:?}");
        assert_eq!(errors[0].0, Some(src.join("dangling")), "{driver:?}");
    }
}

#[test]
fn unreadable_dir_without_keep_going_stops() {
    for driver in drivers() {
        let dir = TempDir::new().unwrap();
        let Some(src) = tree_with_unreadable_dir(dir.path()) else { return };
        let dest = dir.path().join("dest");

        let errors = Arc::new(Errors::default());
        let r = load_driver(driver, &config(false)).unwrap()
            .copy(vec![src.clone()], &dest, errors.clone());
        fs::set_permissions(src.join("locked"), Permissions::from_mode(0o755)).unwrap();

        let err = r.expect_err("the walk error fails the copy");
        assert!(!matches!(err.downcast_ref::<XcpError>(), Some(XcpError::FilesFailed(_))),
                "{driver:?}: got {err}");
        let errors = errors.0.lock().unwrap();
        assert_eq!(errors.len(), 1, "{driver:?}: errors reported: {errors:?}");
        assert_eq!(errors[0].0, None, "{driver:?}");
    }
}

#[test]
fn uncreatable_target_dir_is_reported_with_its_contents_skipped() {
    for driver in drivers() {
        let dir = TempDir::new().unwrap();
        let src = dir.path().join("src");
        for d in ["a", "b", "c"] {
            fs::create_dir_all(src.join(d)).unwrap();
            fs::write(src.join(d).join("f"), d).unwrap();
        }
        // A file where the target directory `b` would go.
        let dest = dir.path().join("dest");
        fs::create_dir_all(dest.join("src")).unwrap();
        fs::write(dest.join("src/b"), b"in the way").unwrap();

        let errors = Arc::new(Errors::default());
        let r = load_driver(driver, &config(true)).unwrap()
            .copy(vec![src.clone()], &dest, errors.clone());

        let err = r.expect_err("a failed directory fails the result");
        assert!(matches!(err.downcast_ref::<XcpError>(), Some(XcpError::FilesFailed(1))),
                "{driver:?}: expected FilesFailed(1), got {err}");
        assert_eq!(fs::read(dest.join("src/a/f")).unwrap(), b"a", "{driver:?}");
        assert_eq!(fs::read(dest.join("src/c/f")).unwrap(), b"c", "{driver:?}");
        let errors = errors.0.lock().unwrap();
        assert_eq!(errors.len(), 1, "{driver:?}: its contents are not tried: {errors:?}");
        assert_eq!(errors[0].0, Some(src.join("b")), "{driver:?}");
    }
}

/// A source tree `src/{a, l -> /some/link/text}` and a destination
/// where a non-empty directory `dest/src/l` takes the link's name, so
/// the link cannot be made (#40).
fn tree_with_blocked_link(dir: &Path) -> (PathBuf, PathBuf) {
    let src = dir.join("src");
    fs::create_dir(&src).unwrap();
    fs::write(src.join("a"), b"aaaa").unwrap();
    std::os::unix::fs::symlink("/some/link/text", src.join("l")).unwrap();
    let dest = dir.join("dest");
    fs::create_dir_all(dest.join("src/l")).unwrap();
    fs::write(dest.join("src/l/x"), b"in the way").unwrap();
    (src, dest)
}

#[test]
fn uncreatable_link_is_reported_under_its_path() {
    for driver in drivers() {
        let dir = TempDir::new().unwrap();
        let (src, dest) = tree_with_blocked_link(dir.path());

        let errors = Arc::new(Errors::default());
        let r = load_driver(driver, &config(true)).unwrap()
            .copy(vec![src.clone()], &dest, errors.clone());

        let err = r.expect_err("a failed link fails the result");
        assert!(matches!(err.downcast_ref::<XcpError>(), Some(XcpError::FilesFailed(1))),
                "{driver:?}: expected FilesFailed(1), got {err}");
        assert_eq!(fs::read(dest.join("src/a")).unwrap(), b"aaaa", "{driver:?}");
        let errors = errors.0.lock().unwrap();
        assert_eq!(errors.len(), 1, "{driver:?}: {errors:?}");
        assert_eq!(errors[0].0, Some(src.join("l")), "{driver:?}");
    }
}

#[test]
fn move_keeps_an_uncreatable_link() {
    for driver in drivers() {
        let dir = TempDir::new().unwrap();
        let (src, dest) = tree_with_blocked_link(dir.path());

        let config = config(true);
        let errors = Arc::new(Errors::default());
        let r = move_with_control(&*load_driver(driver, &config).unwrap(), &config, vec![src.clone()],
                                  &dest, errors.clone(), JobControl::new(), Verify::Size);

        let err = r.expect_err("a failed link fails the move");
        assert!(matches!(err.downcast_ref::<XcpError>(), Some(XcpError::FilesFailed(1))),
                "{driver:?}: expected FilesFailed(1), got {err}");
        let errors = errors.0.lock().unwrap();
        assert_eq!(errors.len(), 1, "{driver:?}: one error, no VerifyFailed: {errors:?}");
        assert_eq!(errors[0].0, Some(src.join("l")), "{driver:?}");
        assert!(!src.join("a").exists(), "{driver:?}: the copied file is deleted");
        assert!(src.join("l").symlink_metadata().is_ok(), "{driver:?}: the link is kept");
        assert_eq!(fs::read(dest.join("src/a")).unwrap(), b"aaaa", "{driver:?}");
    }
}
