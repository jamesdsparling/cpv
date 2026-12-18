//! The examples from `design/daemon.md` ("Wire protocol", "Event format") decode, and encode
//! back to the same JSON.

use cpv_proto::*;
use cpv_proto::job::Verify;
use serde_json::Value;

fn same_json(a: &str, b: &str) {
    let a: Value = serde_json::from_str(a).unwrap();
    let b: Value = serde_json::from_str(b).unwrap();
    assert_eq!(a, b);
}

fn id(s: &str) -> JobId {
    s.parse().unwrap()
}

const REQUESTS: &[&str] = &[
    r#"{"v":1,"req":1,"op":"start","mode":"copy","sources":["/a/x","/a/y"],"dest":"/b","options":{"conflict":"skip","reflink":"auto","fsync":false,"driver":"parfile"},"origin":"nautilus"}"#,
    r#"{"v":1,"req":2,"op":"list","all":false}"#,
    r#"{"v":1,"req":3,"op":"subscribe","job":"20261208-0007","from_seq":0}"#,
    r#"{"v":1,"req":4,"op":"pause","job":"20261208-0007"}"#,
    r#"{"v":1,"req":5,"op":"resume","job":"20261208-0007"}"#,
    r#"{"v":1,"req":6,"op":"cancel","job":"20261208-0007"}"#,
    r#"{"v":1,"req":7,"op":"forget","job":"20261208-0007"}"#,
];

#[test]
fn design_requests_round_trip() {
    for line in REQUESTS {
        let req: Request = decode(line).unwrap();
        same_json(&encode(&req).unwrap(), line);
    }
}

#[test]
fn design_requests_decode_to_the_right_ops() {
    let reqs: Vec<Request> = REQUESTS.iter().map(|l| decode(l).unwrap()).collect();
    let job = id("20261208-0007");
    assert_eq!(
        reqs[0],
        Request::new(
            1,
            Op::Start(JobSpec {
                mode: Mode::Copy,
                sources: vec!["/a/x".into(), "/a/y".into()],
                dest: "/b".into(),
                options: Options::default(),
                origin: Some("nautilus".into()),
            })
        )
    );
    assert_eq!(reqs[1].op, Op::List { all: false });
    assert_eq!(reqs[2].op, Op::Subscribe { job: job.clone(), from_seq: 0 });
    assert_eq!(reqs[3].op, Op::Pause { job: job.clone() });
    assert_eq!(reqs[4].op, Op::Resume { job: job.clone() });
    assert_eq!(reqs[5].op, Op::Cancel { job: job.clone() });
    assert_eq!(reqs[6].op, Op::Forget { job });
    assert_eq!(reqs.iter().map(|r| r.req).collect::<Vec<_>>(), (1..=7).collect::<Vec<_>>());
}

#[test]
fn optional_request_fields_default() {
    let r: Request = decode(r#"{"v":1,"req":9,"op":"start","sources":["/s"],"dest":"/d"}"#).unwrap();
    let Op::Start(spec) = r.op else { panic!("not start") };
    assert_eq!(spec.mode, Mode::Copy);
    assert_eq!(spec.options.conflict, Conflict::Skip);
    assert_eq!(spec.origin, None);
    let r: Request = decode(r#"{"v":1,"req":9,"op":"list"}"#).unwrap();
    assert_eq!(r.op, Op::List { all: false });
    let r: Request = decode(r#"{"v":1,"req":9,"op":"subscribe","job":"20261208-0007"}"#).unwrap();
    assert_eq!(r.op, Op::Subscribe { job: id("20261208-0007"), from_seq: 0 });
}

#[test]
fn every_conflict_value_decodes() {
    for (s, c) in [
        ("skip", Conflict::Skip),
        ("skip-identical", Conflict::SkipIdentical),
        ("overwrite", Conflict::Overwrite),
        ("backup", Conflict::Backup),
        ("abort", Conflict::Abort),
    ] {
        let o: Options = serde_json::from_str(&format!(r#"{{"conflict":"{s}"}}"#)).unwrap();
        assert_eq!(o.conflict, c);
    }
}

#[test]
fn verify_defaults_to_size_and_is_written_only_when_set() {
    let o: Options = serde_json::from_str("{}").unwrap();
    assert_eq!(o.verify, Verify::Size);
    assert!(!serde_json::to_string(&o).unwrap().contains("verify"));
    let o: Options = serde_json::from_str(r#"{"verify":"contents"}"#).unwrap();
    assert_eq!(o.verify, Verify::Contents);
    same_json(&serde_json::to_string(&o).unwrap(),
        r#"{"conflict":"skip","reflink":"auto","fsync":false,"driver":"parfile","verify":"contents"}"#);
    assert!(serde_json::from_str::<Options>(r#"{"verify":"checksum"}"#).is_err());
}

#[test]
fn bad_requests_are_refused_with_their_req_id() {
    for line in [
        r#"{"v":1,"req":11,"op":"explode"}"#,
        r#"{"v":1,"req":11,"op":"pause","job":"../../etc"}"#,
        r#"{"v":1,"req":11,"op":"start","sources":["/s"]}"#,
        r#"{"v":1,"req":11,"op":"start","sources":["/s"],"dest":"/d","options":{"conflict":"ask"}}"#,
    ] {
        assert!(matches!(decode::<Request>(line), Err(ProtoError::Json(_))), "{line}");
        assert_eq!(peek_req(line), Some(11));
    }
    assert!(matches!(decode::<Request>(r#"{"req":1,"op":"list"}"#), Err(ProtoError::Json(_))));
    assert_eq!(peek_req("not json"), None);
}

#[test]
fn newer_versions_are_refused() {
    // Same shape, newer version.
    let e = decode::<Request>(r#"{"v":2,"req":1,"op":"list"}"#).unwrap_err();
    assert!(matches!(e, ProtoError::Version { found: 2 }));
    // Changed shape: still reported as a version problem, not a malformed message.
    let e = decode::<Request>(r#"{"v":2,"id":"x","command":"list"}"#).unwrap_err();
    assert!(matches!(e, ProtoError::Version { found: 2 }));
    assert!(e.to_string().contains("version 2"));
    let e = decode::<Event>(r#"{"v":3,"seq":0,"t":0,"ev":"state","state":"running"}"#).unwrap_err();
    assert!(matches!(e, ProtoError::Version { found: 3 }));
}

#[test]
fn design_replies_round_trip() {
    let ok = r#"{"v":1,"req":1,"ok":true,"job":"20261208-0007"}"#;
    let err = r#"{"v":1,"req":1,"ok":false,"error":"..."}"#;
    assert_eq!(decode::<Reply>(ok).unwrap(), Reply::started(1, id("20261208-0007")));
    assert_eq!(decode::<Reply>(err).unwrap(), Reply::err(Some(1), "..."));
    same_json(&encode(&Reply::started(1, id("20261208-0007"))).unwrap(), ok);
    same_json(&encode(&Reply::err(Some(1), "...")).unwrap(), err);
    same_json(&encode(&Reply::ok(4)).unwrap(), r#"{"v":1,"req":4,"ok":true}"#);
    same_json(&encode(&Reply::err(None, "bad")).unwrap(), r#"{"v":1,"req":null,"ok":false,"error":"bad"}"#);
    assert_eq!(decode::<Reply>(err).unwrap().into_result().unwrap_err(), "...");
    assert!(decode::<Reply>(ok).unwrap().into_result().is_ok());
}

#[test]
fn list_reply_carries_summaries() {
    let summary = JobSummary {
        id: id("20261208-0007"),
        spec: JobSpec {
            mode: Mode::Move,
            sources: vec!["/a/x".into()],
            dest: "/b".into(),
            options: Options::default(),
            origin: None,
        },
        state: JobState::Running,
        files_total: Some(1234),
        bytes_total: Some(9_800_000_000),
        files_done: 10,
        bytes_done: 52_428_800,
        skipped: 1,
        errors: 0,
        speed: Some(500_000_000),
        eta: Some(19),
        created: "2026-12-08T14:03:11Z".into(),
        started: Some("2026-12-08T14:03:11Z".into()),
        ended: None,
    };
    let reply = Reply::jobs(2, vec![summary]);
    let line = encode(&reply).unwrap();
    let v: Value = serde_json::from_str(&line).unwrap();
    let job = &v["jobs"][0];
    assert_eq!(job["id"], "20261208-0007");
    assert_eq!(job["mode"], "move");
    assert_eq!(job["state"], "running");
    assert_eq!(job["bytes_done"], 52_428_800);
    assert!(job.get("ended").is_none());
    assert_eq!(decode::<Reply>(&line).unwrap(), reply);
}

const EVENTS: &[&str] = &[
    r#"{"v":1,"seq":0,"t":0,"ev":"job","id":"20261208-0007","mode":"copy","sources":["/a/x"],"dest":"/b","options":{"conflict":"skip","reflink":"auto","fsync":false,"driver":"parfile"},"created":"2026-12-08T14:03:11Z"}"#,
    r#"{"v":1,"seq":1,"t":2,"ev":"state","state":"running"}"#,
    r#"{"v":1,"seq":2,"t":40,"ev":"file_start","path":"/a/x/big.iso","size":4700000000}"#,
    r#"{"v":1,"seq":3,"t":50,"ev":"progress","bytes":52428800,"total":4700000000,"files_done":0}"#,
    r#"{"v":1,"seq":4,"t":180,"ev":"scan_done","files":1234,"bytes":9800000000}"#,
    r#"{"v":1,"seq":5,"t":9100,"ev":"file_end","path":"/a/x/big.iso","size":4700000000,"elapsed_ms":9060}"#,
    r#"{"v":1,"seq":6,"t":9100,"ev":"skipped","path":"/a/x/old.txt","reason":"exists"}"#,
    r#"{"v":1,"seq":7,"t":9200,"ev":"error","path":"/a/x/bad","msg":"Permission denied (os error 13)"}"#,
    r#"{"v":1,"seq":8,"t":20400,"ev":"state","state":"completed"}"#,
];

#[test]
fn design_events_round_trip() {
    for line in EVENTS {
        let ev: Event = decode(line).unwrap();
        assert!(ev.kind != EventKind::Unknown, "{line}");
        same_json(&encode(&ev).unwrap(), line);
    }
}

#[test]
fn design_events_decode_to_the_right_kinds() {
    let evs: Vec<Event> = EVENTS.iter().map(|l| decode(l).unwrap()).collect();
    let EventKind::Job { id: job, spec, created } = &evs[0].kind else { panic!() };
    assert_eq!(job.as_str(), "20261208-0007");
    assert_eq!(spec.sources, vec![std::path::PathBuf::from("/a/x")]);
    assert_eq!(created, "2026-12-08T14:03:11Z");
    assert_eq!(evs[1].kind, EventKind::State { state: JobState::Running });
    assert_eq!(evs[3], Event::new(3, 50, EventKind::Progress { bytes: 52428800, total: 4700000000, files_done: 0 }));
    assert_eq!(evs[4].kind, EventKind::ScanDone { files: 1234, bytes: 9800000000 });
    assert_eq!(
        evs[7].kind,
        EventKind::Error { path: Some("/a/x/bad".into()), msg: "Permission denied (os error 13)".into() }
    );
    assert_eq!(evs[8].kind, EventKind::State { state: JobState::Completed });
    assert!(JobState::Completed.is_ended() && !JobState::Paused.is_ended());
}

#[test]
fn unknown_event_kinds_and_new_fields_are_tolerated() {
    let ev: Event = decode(r#"{"v":1,"seq":9,"t":1,"ev":"verify_start","path":"/x"}"#).unwrap();
    assert_eq!(ev.kind, EventKind::Unknown);
    assert_eq!(ev.seq, 9);
    let ev: Event = decode(r#"{"v":1,"seq":9,"t":1,"ev":"state","state":"paused","why":"user"}"#).unwrap();
    assert_eq!(ev.kind, EventKind::State { state: JobState::Paused });
}

#[test]
fn incoming_tells_replies_from_events() {
    match Incoming::decode(r#"{"v":1,"req":3,"ok":true}"#).unwrap() {
        Incoming::Reply(r) => assert_eq!(r, Reply::ok(3)),
        other => panic!("{other:?}"),
    }
    match Incoming::decode(EVENTS[1]).unwrap() {
        Incoming::Event(e) => assert_eq!(e.seq, 1),
        other => panic!("{other:?}"),
    }
    assert!(matches!(
        Incoming::decode(r#"{"v":2,"seq":1,"t":2,"ev":"state","state":"running"}"#),
        Err(ProtoError::Version { found: 2 })
    ));
}

#[cfg(unix)]
#[test]
fn non_utf8_job_paths_round_trip_as_bytes() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    use std::path::PathBuf;

    let latin1 = |b: &[u8]| PathBuf::from(OsStr::from_bytes(b));
    let spec = JobSpec {
        mode: Mode::Copy,
        sources: vec![latin1(b"/a/caf\xe9"), "/a/y".into()],
        dest: latin1(b"/b/\xff"),
        options: Options::default(),
        origin: None,
    };

    let start = Request::new(1, Op::Start(spec.clone()));
    let line = encode(&start).unwrap();
    let v: Value = serde_json::from_str(&line).unwrap();
    same_json(&v["sources"].to_string(), r#"[{"bytes":[47,97,47,99,97,102,233]},"/a/y"]"#);
    same_json(&v["dest"].to_string(), r#"{"bytes":[47,98,47,255]}"#);
    assert_eq!(decode::<Request>(&line).unwrap(), start);

    let ev = Event::new(
        0,
        0,
        EventKind::Job { id: id("20261208-0007"), spec: spec.clone(), created: "2026-12-08T14:03:11Z".into() },
    );
    assert_eq!(decode::<Event>(&encode(&ev).unwrap()).unwrap(), ev);

    let summary = JobSummary {
        id: id("20261208-0007"),
        spec,
        state: JobState::Running,
        files_total: None,
        bytes_total: None,
        files_done: 0,
        bytes_done: 0,
        skipped: 0,
        errors: 0,
        speed: None,
        eta: None,
        created: "2026-12-08T14:03:11Z".into(),
        started: None,
        ended: None,
    };
    let reply = Reply::jobs(2, vec![summary]);
    assert_eq!(decode::<Reply>(&encode(&reply).unwrap()).unwrap(), reply);
}
