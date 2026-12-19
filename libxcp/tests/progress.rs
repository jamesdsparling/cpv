//! The `Copied` byte total matches the copied file sizes, also when
//! the copy is a reflink or skips sparse holes.

use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use libxcp::config::{Config, Reflink};
use libxcp::drivers::{load_driver, Drivers};
use libxcp::errors::Result;
use libxcp::feedback::{StatusUpdate, StatusUpdater};
use tempfile::TempDir;

const BLOCK: u64 = 4096;

#[derive(Default)]
struct CountingUpdater {
    copied: AtomicU64,
}

impl StatusUpdater for CountingUpdater {
    fn send(&self, update: StatusUpdate) -> Result<()> {
        match update {
            StatusUpdate::Copied(n) => {
                self.copied.fetch_add(n, Ordering::SeqCst);
            }
            StatusUpdate::Error { err, .. } => panic!("unexpected error event: {err}"),
            _ => {}
        }
        Ok(())
    }
}

fn drivers() -> Vec<Drivers> {
    vec![Drivers::ParFile, Drivers::ParBlock]
}

fn copy(driver: Drivers, reflink: Reflink, sources: Vec<PathBuf>, dest: &Path) -> u64 {
    let config = Arc::new(Config {
        workers: 2,
        block_size: BLOCK,
        reflink,
        ..Config::default()
    });
    let updater = Arc::new(CountingUpdater::default());
    let stats: Arc<dyn StatusUpdater> = updater.clone();
    load_driver(driver, &config).unwrap().copy(sources, dest, stats).unwrap();
    updater.copied.load(Ordering::SeqCst)
}

fn write_data(path: &Path, len: u64) {
    let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
    fs::write(path, data).unwrap();
}

/// A file of `len` bytes with data only at `data_at`, holes elsewhere.
fn write_sparse(path: &Path, len: u64, data_at: &[u64]) {
    let mut f = OpenOptions::new().write(true).create(true).truncate(true).open(path).unwrap();
    f.set_len(len).unwrap();
    for &off in data_at {
        f.seek(SeekFrom::Start(off)).unwrap();
        f.write_all(&[0xaa; BLOCK as usize]).unwrap();
    }
}

/// Whether the temp filesystem can reflink.
fn reflink_supported(dir: &Path) -> bool {
    let from = dir.join("probe-src");
    let to = dir.join("probe-dst");
    write_data(&from, BLOCK);
    let out = File::create(&to).unwrap();
    let ok = libfs::reflink(&File::open(&from).unwrap(), &out).unwrap_or(false);
    fs::remove_file(&from).unwrap();
    fs::remove_file(&to).unwrap();
    ok
}

#[test]
fn reflinked_files_count_as_copied() {
    for driver in drivers() {
        let src = TempDir::new().unwrap();
        let dst = TempDir::new().unwrap();
        if !reflink_supported(src.path()) {
            eprintln!("skipping: temp filesystem has no reflink");
            return;
        }
        let tree = src.path().join("tree");
        fs::create_dir(&tree).unwrap();
        let sizes = [3 * BLOCK + 17, 10 * BLOCK, 5];
        for (i, len) in sizes.iter().enumerate() {
            write_data(&tree.join(format!("f{i}")), *len);
        }

        let copied = copy(driver, Reflink::Always, vec![tree], &dst.path().join("tree"));
        assert_eq!(copied, sizes.iter().sum::<u64>(), "{driver:?}");
    }
}

#[test]
fn sparse_holes_count_as_copied() {
    for driver in drivers() {
        let src = TempDir::new().unwrap();
        let dst = TempDir::new().unwrap();
        let tree = src.path().join("tree");
        fs::create_dir(&tree).unwrap();
        let len = 256 * BLOCK;
        // Leading, middle and trailing holes.
        let from = tree.join("sparse.bin");
        write_sparse(&from, len, &[64 * BLOCK, 128 * BLOCK]);
        assert!(libfs::probably_sparse(&File::open(&from).unwrap()).unwrap());
        // Data at the start, hole at the end.
        let from2 = tree.join("tail.bin");
        write_sparse(&from2, len + 100, &[0]);

        let target = dst.path().join("tree");
        let copied = copy(driver, Reflink::Never, vec![tree.clone()], &target);
        assert_eq!(copied, 2 * len + 100, "{driver:?}");
        for name in ["sparse.bin", "tail.bin"] {
            assert_eq!(fs::read(target.join(name)).unwrap(), fs::read(tree.join(name)).unwrap(),
                       "{driver:?}: {name} differs");
        }
    }
}
