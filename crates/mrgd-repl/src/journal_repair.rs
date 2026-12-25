// START_AI_HEADER
// MODULE: mrgd-repl/src/journal_repair.rs
// PURPOSE: What startup does with a journal a killed process or a bad disk
//          damaged, before anything appends to it. An unfinished last line is
//          cut off and kept in <journal>.torn. A room journal with an
//          unreadable line in the middle is renamed to <journal>.damaged: its
//          room is unavailable, and nothing writes it anew, until the file is
//          mended and renamed back.
// PUBLIC_API: mend_tails, set_aside_if_damaged, AppState::room_set_aside
// DEPENDENCIES: std, serde, crate::persist::sanitize_filename, crate::state::AppState
// END_AI_HEADER

use crate::persist::sanitize_filename;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

const DAMAGED: &str = ".damaged";

fn beside(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn is_json(line: &[u8]) -> bool {
    serde_json::from_slice::<serde::de::IgnoredAny>(line).is_ok()
}

// mend_tails:start
//   purpose: Make every journal end at a line boundary, so that the next append
//            does not merge into an unfinished line and get lost with it. Also
//            names the rooms still set aside.
//   input:  data_dir
//   output: none (errors logged to stderr)
//   sideEffects: may truncate or terminate *.jsonl under data_dir and
//                data_dir/rooms; a cut tail is appended to <journal>.torn
// mend_tails:end
// START_MEND_TAILS
pub fn mend_tails(data_dir: &Path) {
    for dir in [data_dir.to_path_buf(), data_dir.join("rooms")] {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for path in entries.flatten().map(|e| e.path()) {
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if name.ends_with(DAMAGED) {
                eprintln!("matrix-hs replay: still set aside: {}", path.display());
            } else if name.ends_with(".jsonl") && path.is_file() {
                if let Err(e) = mend_tail(&path) {
                    eprintln!("matrix-hs replay: mend {}: {e}", path.display());
                }
            }
        }
    }
}
// END_MEND_TAILS

// CONTRACT: A last line without a newline is completed if it is a whole record,
// otherwise saved to <path>.torn and cut.
pub fn mend_tail(path: &Path) -> io::Result<()> {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    let len = file.metadata()?.len();
    let mut tail = Vec::new();
    let mut start = len;
    let mut block = [0u8; 4096];
    while start > 0 {
        let size = start.min(block.len() as u64) as usize;
        start -= size as u64;
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(&mut block[..size])?;
        if let Some(at) = block[..size].iter().rposition(|b| *b == b'\n') {
            tail.splice(0..0, block[at + 1..size].iter().copied());
            start += at as u64 + 1;
            break;
        }
        tail.splice(0..0, block[..size].iter().copied());
    }
    if tail.is_empty() {
        return Ok(());
    }
    if is_json(&tail) {
        file.seek(SeekFrom::End(0))?;
        file.write_all(b"\n")?;
    } else {
        let mut torn = OpenOptions::new()
            .create(true)
            .append(true)
            .open(beside(path, ".torn"))?;
        torn.write_all(&tail)?;
        torn.write_all(b"\n")?;
        torn.sync_data()?;
        let line = 1 + newlines_before(&mut file, start)?;
        file.set_len(start)?;
        eprintln!(
            "matrix-hs replay: {}: cut unfinished line {line} of {} bytes, kept in .torn",
            path.display(),
            tail.len()
        );
    }
    file.sync_data()
}

// CONTRACT: The number of newlines in the first `end` bytes of the file.
fn newlines_before(file: &mut fs::File, end: u64) -> io::Result<usize> {
    file.seek(SeekFrom::Start(0))?;
    let mut block = [0u8; 4096];
    let (mut left, mut count) = (end, 0);
    while left > 0 {
        let size = left.min(block.len() as u64) as usize;
        file.read_exact(&mut block[..size])?;
        count += block[..size].iter().filter(|b| **b == b'\n').count();
        left -= size as u64;
    }
    Ok(count)
}

// CONTRACT: The lines of a journal, ending after an error that reading further
// would only repeat (a bad disk, a directory in the journal's place). A line
// that is not UTF-8 is passed on as an error and the next one follows.
pub(crate) fn journal_lines<R: BufRead>(reader: R) -> impl Iterator<Item = io::Result<String>> {
    reader.lines().scan(false, |broken, line| {
        if *broken {
            return None;
        }
        *broken = matches!(&line, Err(e) if e.kind() != io::ErrorKind::InvalidData);
        Some(line)
    })
}

// set_aside_if_damaged:start
//   purpose: Read a room journal through before any of it is loaded. One that
//            cannot be read, or has a line that is not a record, is renamed to
//            <journal>.damaged.
//   input:  path of the room journal
//   output: whether it was set aside
//   sideEffects: may rename path; logs the reason
// set_aside_if_damaged:end
// START_SET_ASIDE
pub fn set_aside_if_damaged(path: &Path) -> bool {
    let Err(why) = read_through(path) else {
        return false;
    };
    let aside = beside(path, DAMAGED);
    match fs::rename(path, &aside) {
        Ok(()) => eprintln!(
            "matrix-hs replay: {why}; the room is unavailable, its journal is {}",
            aside.display()
        ),
        Err(e) => eprintln!(
            "matrix-hs replay: {why}; cannot set {} aside: {e}",
            path.display()
        ),
    }
    true
}
// END_SET_ASIDE

fn read_through(path: &Path) -> Result<(), String> {
    let failed = |e: io::Error| format!("read {}: {e}", path.display());
    let mut reader = BufReader::new(File::open(path).map_err(failed)?);
    let mut line = Vec::new();
    for number in 1.. {
        line.clear();
        if reader.read_until(b'\n', &mut line).map_err(failed)? == 0 {
            break;
        }
        if !line.trim_ascii().is_empty() && !is_json(&line) {
            return Err(format!("{}: line {number} is not a record", path.display()));
        }
    }
    Ok(())
}

impl crate::state::AppState {
    // CONTRACT: Whether the room's journal is set aside: the room is then neither
    // served nor written.
    pub fn room_set_aside(&self, room_id: &str) -> bool {
        self.persist.data_dir.as_ref().is_some_and(|dir| {
            let journal = dir
                .join("rooms")
                .join(format!("{}.jsonl", sanitize_filename(room_id)));
            beside(&journal, DAMAGED).exists()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_journal_that_cannot_be_read_is_set_aside_and_its_lines_end() {
        let dir = test_dir::TestDir::new(format!("mrgd_repair_{}", std::process::id()));
        let journal = dir.join("x.jsonl");
        fs::create_dir_all(&journal).unwrap();
        let reader = BufReader::new(File::open(&journal).unwrap());
        assert_eq!(journal_lines(reader).count(), 1);
        assert!(set_aside_if_damaged(&journal));
        assert!(!journal.exists() && beside(&journal, DAMAGED).exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_tail_longer_than_a_block_is_cut_whole() {
        let path = test_dir::TestDir::new(format!("mrgd_tail_{}.jsonl", std::process::id()));
        let torn = beside(&path, ".torn");
        let tail = format!("{{\"event_id\":\"{}", "x".repeat(10_000));
        fs::write(&path, format!("{{}}\n{tail}")).unwrap();
        mend_tail(&path).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "{}\n");
        assert_eq!(fs::read_to_string(&torn).unwrap(), format!("{tail}\n"));
        fs::write(&path, "{}\n{\"whole\":1}").unwrap();
        mend_tail(&path).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "{}\n{\"whole\":1}\n");
        let _ = fs::remove_file(&path);
        let _ = fs::remove_file(&torn);
    }
}
