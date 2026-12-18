//! A file copy that fails is removed, not finalised: no full-size
//! destination with the source's mtime is left behind (#19).

use std::fs::{self, File};
use std::path::Path;
use std::sync::Arc;

use libxcp::config::{Config, Reflink};
use libxcp::drivers::{load_driver, Drivers};
use libxcp::errors::Result;
use libxcp::feedback::{StatusUpdate, StatusUpdater};
use tempfile::TempDir;

const BLOCK: u64 = 4096;

struct NullUpdater;

impl StatusUpdater for NullUpdater {
    fn send(&self, _update: StatusUpdate) -> Result<()> {
        Ok(())
    }
}

fn drivers() -> Vec<Drivers> {
    vec![Drivers::ParFile, Drivers::ParBlock]
}

/// A temp dir on a filesystem without reflink: tmpfs if there is one.
fn no_reflink_dir() -> TempDir {
    let shm = Path::new("/dev/shm");
    if shm.is_dir() {
        TempDir::new_in(shm).unwrap()
    } else {
        TempDir::new().unwrap()
    }
}

fn reflink_supported(dir: &Path) -> bool {
    let from = dir.join("probe-src");
    let to = dir.join("probe-dst");
    fs::write(&from, [1u8; BLOCK as usize]).unwrap();
    let out = File::create(&to).unwrap();
    let ok = libfs::reflink(&File::open(&from).unwrap(), &out).unwrap_or(false);
    fs::remove_file(&from).unwrap();
    fs::remove_file(&to).unwrap();
    ok
}

#[test]
fn failed_reflink_always_removes_destination() {
    for driver in drivers() {
        let dir = no_reflink_dir();
        if reflink_supported(dir.path()) {
            eprintln!("skipping: temp filesystem can reflink");
            return;
        }
        let src = dir.path().join("src");
        fs::write(&src, vec![7u8; (16 * BLOCK) as usize]).unwrap();
        let dest = dir.path().join("dest");

        let config = Arc::new(Config {
            workers: 1,
            block_size: BLOCK,
            reflink: Reflink::Always,
            ..Config::default()
        });
        let r = load_driver(driver, &config).unwrap()
            .copy(vec![src], &dest, Arc::new(NullUpdater));

        assert!(r.is_err(), "{driver:?}: reflink always on tmpfs should fail");
        assert!(!dest.exists(), "{driver:?}: failed copy left {dest:?}");
    }
}
