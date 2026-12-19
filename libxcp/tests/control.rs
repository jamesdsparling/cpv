//! Job control (cancel and pause) through `CopyDriver::copy_with_control`.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use libxcp::config::{Config, Reflink};
use libxcp::control::{is_cancelled_error, JobControl};
use libxcp::drivers::{load_driver, Drivers};
use libxcp::errors::Result;
use libxcp::feedback::{StatusUpdate, StatusUpdater};
use tempfile::TempDir;

const BLOCK: u64 = 4096;
const BLOCKS: u64 = 64;

/// What the updater does to the control on an event.
#[derive(Clone, Copy)]
enum Trigger {
    CancelOnFirstCopied,
    CancelOnFirstFileEnd,
    PauseOnFirstCopied,
}

struct ControlUpdater {
    control: JobControl,
    trigger: Trigger,
    copied_events: AtomicU64,
    file_ends: AtomicU64,
}

impl StatusUpdater for ControlUpdater {
    fn send(&self, update: StatusUpdate) -> Result<()> {
        match update {
            StatusUpdate::Copied(_) => {
                let n = self.copied_events.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    match self.trigger {
                        Trigger::CancelOnFirstCopied => self.control.cancel(),
                        Trigger::PauseOnFirstCopied => self.control.pause(),
                        Trigger::CancelOnFirstFileEnd => {}
                    }
                }
            }
            StatusUpdate::FileEnd { .. } => {
                let n = self.file_ends.fetch_add(1, Ordering::SeqCst);
                if n == 0 && matches!(self.trigger, Trigger::CancelOnFirstFileEnd) {
                    self.control.cancel();
                }
            }
            StatusUpdate::Error { err, .. } => panic!("unexpected error event: {err}"),
            _ => {}
        }
        Ok(())
    }
}

fn config(workers: usize) -> Arc<Config> {
    Arc::new(Config {
        workers,
        block_size: BLOCK,
        // A reflink copies the whole file at once and cannot be stopped.
        reflink: Reflink::Never,
        ..Config::default()
    })
}

fn write_source(path: &Path, seed: u8) {
    let data: Vec<u8> = (0..BLOCK * BLOCKS).map(|i| (i % 251) as u8 ^ seed).collect();
    fs::write(path, data).unwrap();
}

fn drivers() -> Vec<Drivers> {
    vec![Drivers::ParFile, Drivers::ParBlock]
}

fn run(
    driver: Drivers,
    workers: usize,
    sources: Vec<PathBuf>,
    dest: &Path,
    trigger: Trigger,
) -> (Arc<ControlUpdater>, thread::JoinHandle<Result<()>>) {
    let control = JobControl::new();
    let updater = Arc::new(ControlUpdater {
        control: control.clone(),
        trigger,
        copied_events: AtomicU64::new(0),
        file_ends: AtomicU64::new(0),
    });
    let stats: Arc<dyn StatusUpdater> = updater.clone();
    let d = load_driver(driver, &config(workers)).unwrap();
    let dest = dest.to_path_buf();
    let handle = thread::spawn(move || d.copy_with_control(sources, &dest, stats, control));
    (updater, handle)
}

#[test]
fn cancel_removes_partial_file() {
    for driver in drivers() {
        let src = TempDir::new().unwrap();
        let dst = TempDir::new().unwrap();
        let from = src.path().join("big.bin");
        let to = dst.path().join("big.bin");
        write_source(&from, 0);

        let (updater, handle) = run(driver, 1, vec![from], &to, Trigger::CancelOnFirstCopied);
        let err = handle.join().unwrap().unwrap_err();

        assert!(is_cancelled_error(&err), "{driver:?}: expected Cancelled, got {err}");
        let copied = updater.copied_events.load(Ordering::SeqCst);
        assert!(copied < BLOCKS, "{driver:?}: copy ran to the end ({copied} blocks)");
        assert!(!to.exists(), "{driver:?}: partial file left behind");
    }
}

#[test]
fn cancel_keeps_finished_files() {
    // One worker copies the files one after the other; cancel when the
    // first is done.
    let src = TempDir::new().unwrap();
    let dst = TempDir::new().unwrap();
    let tree = src.path().join("tree");
    fs::create_dir(&tree).unwrap();
    write_source(&tree.join("a.bin"), 1);
    write_source(&tree.join("b.bin"), 2);
    let target = dst.path().join("tree");

    let (_updater, handle) = run(Drivers::ParFile, 1, vec![tree.clone()], &target, Trigger::CancelOnFirstFileEnd);
    let err = handle.join().unwrap().unwrap_err();
    assert!(is_cancelled_error(&err), "expected Cancelled, got {err}");

    let mut kept = 0;
    for name in ["a.bin", "b.bin"] {
        let out = target.join(name);
        if out.exists() {
            assert_eq!(fs::read(&out).unwrap(), fs::read(tree.join(name)).unwrap(), "{name} differs");
            kept += 1;
        }
    }
    assert_eq!(kept, 1, "expected exactly the finished file to stay");
}

#[test]
fn pause_stops_copy_until_resume() {
    for driver in drivers() {
        let src = TempDir::new().unwrap();
        let dst = TempDir::new().unwrap();
        let from = src.path().join("big.bin");
        let to = dst.path().join("big.bin");
        write_source(&from, 3);

        let (updater, handle) = run(driver, 1, vec![from.clone()], &to, Trigger::PauseOnFirstCopied);

        // Wait for the pause to be taken.
        let start = Instant::now();
        while updater.copied_events.load(Ordering::SeqCst) == 0 {
            assert!(start.elapsed() < Duration::from_secs(10), "{driver:?}: copy never started");
            thread::sleep(Duration::from_millis(5));
        }
        thread::sleep(Duration::from_millis(200));
        let while_paused = updater.copied_events.load(Ordering::SeqCst);
        assert_eq!(while_paused, 1, "{driver:?}: blocks copied while paused");
        assert!(!handle.is_finished(), "{driver:?}: copy finished while paused");

        updater.control.resume();
        handle.join().unwrap().unwrap();
        assert_eq!(updater.copied_events.load(Ordering::SeqCst), BLOCKS);
        assert_eq!(fs::read(&to).unwrap(), fs::read(&from).unwrap(), "{driver:?}: copy differs");
    }
}

#[test]
fn cancel_while_paused() {
    for driver in drivers() {
        let src = TempDir::new().unwrap();
        let dst = TempDir::new().unwrap();
        let from = src.path().join("big.bin");
        let to = dst.path().join("big.bin");
        write_source(&from, 4);

        let (updater, handle) = run(driver, 1, vec![from], &to, Trigger::PauseOnFirstCopied);
        let start = Instant::now();
        while updater.copied_events.load(Ordering::SeqCst) == 0 {
            assert!(start.elapsed() < Duration::from_secs(10), "{driver:?}: copy never started");
            thread::sleep(Duration::from_millis(5));
        }
        updater.control.cancel();
        let err = handle.join().unwrap().unwrap_err();
        assert!(is_cancelled_error(&err), "{driver:?}: expected Cancelled, got {err}");
        assert!(!to.exists(), "{driver:?}: partial file left behind");
    }
}

#[test]
fn copy_without_control_unchanged() {
    for driver in drivers() {
        let src = TempDir::new().unwrap();
        let dst = TempDir::new().unwrap();
        let from = src.path().join("big.bin");
        let to = dst.path().join("big.bin");
        write_source(&from, 5);

        let stats: Arc<dyn StatusUpdater> = Arc::new(libxcp::feedback::NoopUpdater);
        load_driver(driver, &config(0)).unwrap().copy(vec![from.clone()], &to, stats).unwrap();
        assert_eq!(fs::read(&to).unwrap(), fs::read(&from).unwrap(), "{driver:?}: copy differs");
    }
}
