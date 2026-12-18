//! History files: write, flush, gzip, read back; crash leftovers.

use std::fs;
use std::io::Cursor;

use cpv_proto::history::{EVENTS_FILE, EVENTS_GZ_FILE, HistoryReader, HistoryWriter, compress};
use cpv_proto::*;

fn events(n: u64) -> Vec<Event> {
    let mut v = vec![Event::new(0, 0, EventKind::State { state: JobState::Running })];
    for i in 1..n {
        v.push(Event::new(i, i * 50, EventKind::Progress { bytes: i * 1000, total: n * 1000, files_done: 0 }));
    }
    v
}

fn read_all(dir: &std::path::Path) -> Vec<Event> {
    HistoryReader::open(dir).unwrap().collect::<Result<_, _>>().unwrap()
}

#[test]
fn write_flush_read_then_finish_gzips() {
    let dir = tempfile::tempdir().unwrap();
    let evs = events(1000);
    let mut w = HistoryWriter::open(dir.path()).unwrap();
    for e in &evs[..500] {
        w.append(e).unwrap();
    }
    w.flush().unwrap();
    // A subscriber replaying a live job sees what was flushed.
    assert_eq!(read_all(dir.path()), evs[..500]);
    for e in &evs[500..] {
        w.append(e).unwrap();
    }
    let gz = w.finish().unwrap();
    assert_eq!(gz, dir.path().join(EVENTS_GZ_FILE));
    assert!(!dir.path().join(EVENTS_FILE).exists());
    assert!(!dir.path().join(format!("{EVENTS_GZ_FILE}.tmp")).exists());
    assert_eq!(read_all(dir.path()), evs);
}

#[test]
fn reopen_appends() {
    let dir = tempfile::tempdir().unwrap();
    let evs = events(10);
    let mut w = HistoryWriter::open(dir.path()).unwrap();
    for e in &evs[..4] {
        w.append(e).unwrap();
    }
    w.flush().unwrap();
    drop(w);
    let mut w = HistoryWriter::open(dir.path()).unwrap();
    for e in &evs[4..] {
        w.append(e).unwrap();
    }
    w.flush().unwrap();
    assert_eq!(read_all(dir.path()), evs);
}

#[test]
fn torn_last_line_ends_history_and_is_cut_before_appending() {
    let dir = tempfile::tempdir().unwrap();
    let evs = events(5);
    let mut w = HistoryWriter::open(dir.path()).unwrap();
    for e in &evs[..3] {
        w.append(e).unwrap();
    }
    w.flush().unwrap();
    drop(w);
    // A crash mid-write leaves half a line.
    let path = dir.path().join(EVENTS_FILE);
    let mut text = fs::read_to_string(&path).unwrap();
    text.push_str(r#"{"v":1,"seq":3,"t":150,"ev":"progr"#);
    fs::write(&path, &text).unwrap();
    assert_eq!(read_all(dir.path()), evs[..3]);

    let mut w = HistoryWriter::open(dir.path()).unwrap();
    for e in &evs[3..] {
        w.append(e).unwrap();
    }
    w.flush().unwrap();
    assert_eq!(read_all(dir.path()), evs);
}

#[test]
fn torn_last_line_inside_a_multibyte_character_ends_history() {
    let dir = tempfile::tempdir().unwrap();
    let start = Event::new(0, 0, EventKind::State { state: JobState::Running });
    let mut w = HistoryWriter::open(dir.path()).unwrap();
    w.append(&start).unwrap();
    w.flush().unwrap();
    drop(w);
    // The crash cut the line between the two bytes of the "é" (0xC3 0xA9).
    let path = dir.path().join(EVENTS_FILE);
    let mut bytes = fs::read(&path).unwrap();
    bytes.extend_from_slice(b"{\"v\":1,\"seq\":1,\"t\":5,\"ev\":\"file_start\",\"path\":\"/a/caf\xC3");
    fs::write(&path, &bytes).unwrap();
    assert_eq!(read_all(dir.path()), vec![start.clone()]);

    // Appending after the crash cuts the torn bytes off.
    let next = Event::new(1, 5, EventKind::FileStart { path: "/a/café".into(), size: 3 });
    let mut w = HistoryWriter::open(dir.path()).unwrap();
    w.append(&next).unwrap();
    w.flush().unwrap();
    assert_eq!(read_all(dir.path()), vec![start, next]);
}

#[test]
fn invalid_utf8_on_a_complete_line_is_an_error() {
    let input = b"{\"v\":1,\"seq\":0,\"t\":0,\"ev\":\"skipped\",\"path\":\"/a/caf\xC3\",\"reason\":\"exists\"}\n".to_vec();
    let out: Vec<_> = HistoryReader::new(Cursor::new(input)).collect();
    assert_eq!(out.len(), 1);
    assert!(matches!(out[0], Err(ProtoError::Json(_))));
}

#[test]
fn torn_only_line_truncates_to_empty() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join(EVENTS_FILE), r#"{"v":1,"seq":0"#).unwrap();
    assert!(read_all(dir.path()).is_empty());
    let mut w = HistoryWriter::open(dir.path()).unwrap();
    let ev = events(1);
    w.append(&ev[0]).unwrap();
    w.flush().unwrap();
    assert_eq!(read_all(dir.path()), ev);
}

#[test]
fn corrupt_complete_line_is_an_error() {
    let input = "{\"v\":1,\"seq\":0,\"t\":0,\"ev\":\"state\",\"state\":\"running\"}\ngarbage\n";
    let out: Vec<_> = HistoryReader::new(Cursor::new(input)).collect();
    assert_eq!(out.len(), 2);
    assert!(out[0].is_ok());
    assert!(matches!(out[1], Err(ProtoError::Json(_))));
}

#[test]
fn final_line_without_newline_that_parses_is_kept() {
    let input = "{\"v\":1,\"seq\":0,\"t\":0,\"ev\":\"state\",\"state\":\"running\"}";
    let out: Vec<_> = HistoryReader::new(Cursor::new(input)).collect::<Result<_, _>>().unwrap();
    assert_eq!(out, events(1));
}

#[test]
fn unknown_kinds_pass_through_and_blank_lines_are_skipped() {
    let input = "{\"v\":1,\"seq\":0,\"t\":0,\"ev\":\"future\"}\n\n{\"v\":1,\"seq\":1,\"t\":0,\"ev\":\"state\",\"state\":\"queued\"}\n";
    let out: Vec<Event> = HistoryReader::new(Cursor::new(input)).collect::<Result<_, _>>().unwrap();
    assert_eq!(out[0].kind, EventKind::Unknown);
    assert_eq!(out[1].kind, EventKind::State { state: JobState::Queued });
}

#[test]
fn newer_version_in_history_is_an_error() {
    let input = "{\"v\":2,\"seq\":0,\"t\":0,\"ev\":\"state\",\"state\":\"running\"}\n";
    let out: Vec<_> = HistoryReader::new(Cursor::new(input)).collect();
    assert!(matches!(out[0], Err(ProtoError::Version { found: 2 })));
}

#[test]
fn compress_leftover_and_prefer_plain_when_both_exist() {
    let dir = tempfile::tempdir().unwrap();
    let evs = events(20);
    let mut w = HistoryWriter::open(dir.path()).unwrap();
    for e in &evs {
        w.append(e).unwrap();
    }
    w.flush().unwrap();
    drop(w);
    // An interrupted job's history, compressed without its writer.
    compress(dir.path()).unwrap();
    assert_eq!(read_all(dir.path()), evs);
    // Crash after the .gz rename but before removing the plain file: both complete.
    fs::write(dir.path().join(EVENTS_FILE), "").unwrap();
    assert!(read_all(dir.path()).is_empty(), "plain file preferred");
}

#[test]
fn missing_history_is_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let err = HistoryReader::open(dir.path()).err().unwrap();
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
}

#[cfg(unix)]
#[test]
fn non_utf8_paths_round_trip_as_bytes_and_keep_the_history_whole() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    use std::path::PathBuf;

    let latin1 = PathBuf::from(OsStr::from_bytes(b"/src/caf\xe9.flac"));
    let evs = vec![
        Event::new(0, 0, EventKind::ScanDone { files: 1, bytes: 1 }),
        Event::new(1, 1, EventKind::FileStart { path: latin1.clone(), size: 1 }),
        Event::new(2, 2, EventKind::FileEnd { path: latin1.clone(), size: 1, elapsed_ms: 1 }),
        Event::new(3, 3, EventKind::Skipped { path: latin1.clone(), reason: "exists".into() }),
        Event::new(4, 4, EventKind::Error { path: Some(latin1.clone()), msg: "bad".into() }),
        Event::new(5, 5, EventKind::Error { path: None, msg: "stopped".into() }),
        Event::new(6, 6, EventKind::FileStart { path: "/src/café.flac".into(), size: 2 }),
    ];

    let dir = tempfile::tempdir().unwrap();
    let mut w = HistoryWriter::open(dir.path()).unwrap();
    for e in &evs {
        w.append(e).unwrap();
    }
    w.flush().unwrap();

    let text = fs::read_to_string(dir.path().join(EVENTS_FILE)).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), evs.len());
    assert_eq!(lines[1], r#"{"v":1,"seq":1,"t":1,"ev":"file_start","path":{"bytes":[47,115,114,99,47,99,97,102,233,46,102,108,97,99]},"size":1}"#);
    // A UTF-8 path stays a plain string.
    assert_eq!(lines[6], r#"{"v":1,"seq":6,"t":6,"ev":"file_start","path":"/src/café.flac","size":2}"#);
    assert!(!lines[5].contains("path"));

    assert_eq!(read_all(dir.path()), evs);
    // The live stream uses the same encoding.
    for e in &evs {
        assert_eq!(&decode::<Event>(&encode(e).unwrap()).unwrap(), e);
    }
}
