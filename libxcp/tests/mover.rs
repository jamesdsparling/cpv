//! Move mode across devices, through the public API.

use std::fs::{self, create_dir_all, write};
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;

use libxcp::config::{Config, Verify};
use libxcp::control::JobControl;
use libxcp::drivers::{load_driver, Drivers};
use libxcp::errors::Result;
use libxcp::feedback::NoopUpdater;
use libxcp::mover::move_with_control;
use tempfile::TempDir;

#[test]
fn cross_device_move_copies_then_deletes() -> Result<()> {
    // The default temp dir and the target dir are often on different
    // filesystems (tmpfs and disk); skip if not.
    let src_root = TempDir::new()?;
    let dest = TempDir::new_in(env!("CARGO_TARGET_TMPDIR"))?;
    if fs::metadata(src_root.path())?.dev() == fs::metadata(dest.path())?.dev() {
        eprintln!("skipped: temp dir and target dir are on the same device");
        return Ok(());
    }
    let src = src_root.path().join("tree");
    create_dir_all(src.join("sub"))?;
    write(src.join("a"), "aaaa")?;
    write(src.join("sub/b"), "bb")?;

    let config = Arc::new(Config::default());
    let driver = load_driver(Drivers::ParFile, &config)?;
    move_with_control(&*driver, &config, vec![src.clone()], dest.path(), Arc::new(NoopUpdater),
                      JobControl::new(), Verify::Contents)?;

    assert!(!src.exists());
    let moved = dest.path().join("tree");
    assert_eq!(fs::read(moved.join("a"))?, b"aaaa");
    assert_eq!(fs::read(Path::new(&moved).join("sub/b"))?, b"bb");
    Ok(())
}
