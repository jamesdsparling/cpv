//! The on-disk history of a job: its [`Event`]s, one JSON line each, in
//! `jobs/<id>/events.jsonl` while the job is live and `jobs/<id>/events.jsonl.gz` once it ended.
//!
//! The writer buffers, so a daemon crash can leave the last line cut short. The reader ends
//! cleanly at such a torn final line, and [`HistoryWriter::open`] cuts it off before appending.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;

use crate::{Event, ProtoError};

/// The history file of a live (or interrupted) job.
pub const EVENTS_FILE: &str = "events.jsonl";
/// The history file of an ended job.
pub const EVENTS_GZ_FILE: &str = "events.jsonl.gz";

/// Appends events to `<dir>/events.jsonl` through a buffer.
pub struct HistoryWriter {
    out: BufWriter<File>,
    dir: PathBuf,
}

impl HistoryWriter {
    /// Opens the job directory's history for appending, creating the file if needed. A torn
    /// last line left by a crash is cut off so the next event starts on a line of its own.
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        let dir = dir.as_ref().to_path_buf();
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(dir.join(EVENTS_FILE))?;
        truncate_torn_tail(&mut file)?;
        Ok(HistoryWriter { out: BufWriter::new(file), dir })
    }

    /// Appends one event. It reaches the file when the buffer fills or on [`flush`].
    ///
    /// The event is encoded whole before any byte is written, so an event that fails to encode
    /// leaves no partial line behind.
    ///
    /// [`flush`]: HistoryWriter::flush
    pub fn append(&mut self, ev: &Event) -> Result<(), ProtoError> {
        let mut line = serde_json::to_vec(ev)?;
        line.push(b'\n');
        self.out.write_all(&line)?;
        Ok(())
    }

    /// Writes buffered events to the file, so readers (a `subscribe` replaying history) see them.
    pub fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }

    /// Ends the history: flushes and syncs it, then gzips it to `events.jsonl.gz`. Returns the
    /// path of the compressed file.
    pub fn finish(mut self) -> io::Result<PathBuf> {
        self.out.flush()?;
        self.out.get_ref().sync_all()?;
        drop(self.out);
        compress(&self.dir)
    }
}

/// Gzips `<dir>/events.jsonl` to `<dir>/events.jsonl.gz` and removes the plain file. The
/// compressed file appears only once complete (written to a temporary name, then renamed).
///
/// Use it directly for a job whose writer was lost, such as one marked interrupted after a crash.
pub fn compress(dir: impl AsRef<Path>) -> io::Result<PathBuf> {
    let dir = dir.as_ref();
    let plain = dir.join(EVENTS_FILE);
    let gz = dir.join(EVENTS_GZ_FILE);
    let tmp = dir.join(format!("{EVENTS_GZ_FILE}.tmp"));

    let mut input = File::open(&plain)?;
    let mut enc = GzEncoder::new(BufWriter::new(File::create(&tmp)?), Compression::default());
    io::copy(&mut input, &mut enc)?;
    let file = enc.finish()?.into_inner().map_err(io::IntoInnerError::into_error)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&tmp, &gz)?;
    fs::remove_file(&plain)?;
    Ok(gz)
}

/// If the file does not end in a newline, truncates it after its last newline (or to empty).
fn truncate_torn_tail(file: &mut File) -> io::Result<()> {
    let len = file.metadata()?.len();
    if len == 0 {
        return Ok(());
    }
    // Scan backwards in chunks for the last newline.
    let mut end = len;
    let mut buf = [0u8; 4096];
    while end > 0 {
        let start = end.saturating_sub(buf.len() as u64);
        let chunk = &mut buf[..(end - start) as usize];
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(chunk)?;
        if let Some(i) = chunk.iter().rposition(|&b| b == b'\n') {
            let keep = start + i as u64 + 1;
            if keep != len {
                file.set_len(keep)?;
            }
            return Ok(());
        }
        end = start;
    }
    file.set_len(0)
}

/// Reads a job's events in order, from either history file.
///
/// Yields an error for a line that does not decode (and for a newer protocol version), except
/// for a torn final line, which ends the history. Events of unknown kinds are yielded as
/// [`EventKind::Unknown`](crate::EventKind::Unknown) for the caller to skip.
pub struct HistoryReader {
    input: Box<dyn BufRead + Send>,
    line: Vec<u8>,
    done: bool,
}

impl HistoryReader {
    /// Opens `<dir>/events.jsonl` if it exists (a live or interrupted job; also complete if a
    /// crash came between writing the `.gz` and removing it), else `<dir>/events.jsonl.gz`.
    pub fn open(dir: impl AsRef<Path>) -> io::Result<Self> {
        let dir = dir.as_ref();
        match File::open(dir.join(EVENTS_FILE)) {
            Ok(f) => Ok(Self::new(BufReader::new(f))),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let gz = File::open(dir.join(EVENTS_GZ_FILE))?;
                Ok(Self::new(BufReader::new(GzDecoder::new(gz))))
            }
            Err(e) => Err(e),
        }
    }

    /// Reads events from any line-oriented source (plain, not gzipped).
    pub fn new(input: impl BufRead + Send + 'static) -> Self {
        HistoryReader { input: Box::new(input), line: Vec::new(), done: false }
    }
}

impl Iterator for HistoryReader {
    type Item = Result<Event, ProtoError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.done {
                return None;
            }
            self.line.clear();
            match self.input.read_until(b'\n', &mut self.line) {
                Ok(0) => {
                    self.done = true;
                    return None;
                }
                Ok(_) => {}
                Err(e) => {
                    self.done = true;
                    return Some(Err(e.into()));
                }
            }
            let complete = self.line.ends_with(b"\n");
            let text = self.line.trim_ascii_end();
            if text.trim_ascii().is_empty() {
                continue;
            }
            return match crate::decode_slice::<Event>(text) {
                Ok(ev) => Some(Ok(ev)),
                // A crash mid-write (possibly inside a multi-byte character): the history ends
                // at the last complete line.
                Err(ProtoError::Json(_)) if !complete => {
                    self.done = true;
                    None
                }
                Err(e) => Some(Err(e)),
            };
        }
    }
}
