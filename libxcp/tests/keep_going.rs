//! Keep-going mode (`Config::keep_going`): a file that cannot be copied
//! is reported once and the other files are still copied (#16).

use std::fs::{self, Permissions};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use libxcp::config::{Config, Reflink};
use libxcp::drivers::{load_driver, Drivers};
use libxcp::errors::{Result, XcpError};
use libxcp::feedback::{StatusUpdate, StatusUpdater};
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
