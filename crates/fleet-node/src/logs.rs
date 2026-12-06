//! Bounded reads of a replica's or pod's node log, for the scheduler's log API.
use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom},
    path::Path,
};

/// The most bytes one reply carries; the scheduler enforces the same limit.
pub const MAX_BYTES: u64 = 256 * 1024;

/// The last `lines` lines of `path`, from at most its last `MAX_BYTES`, and the offset of
/// their end, where a read of what follows starts.
pub fn tail(path: &Path, lines: u32) -> io::Result<(Vec<u8>, u64)> {
    let mut file = File::open(path)?;
    let start = file.metadata()?.len().saturating_sub(MAX_BYTES);
    file.seek(SeekFrom::Start(start))?;
    let mut data = Vec::new();
    file.take(MAX_BYTES).read_to_end(&mut data)?;
    let end = start + data.len() as u64;
    // Drop the partial first line when the window starts mid-file.
    let mut from = if start > 0 {
        data.iter()
            .position(|b| *b == b'\n')
            .map_or(data.len(), |i| i + 1)
    } else {
        0
    };
    let body_end = data.len() - usize::from(data.last() == Some(&b'\n'));
    let mut seen = 0;
    for i in (from..body_end).rev() {
        if data[i] == b'\n' {
            seen += 1;
            if seen == lines {
                from = i + 1;
                break;
            }
        }
    }
    Ok((data.split_off(from), end))
}

/// What follows byte `offset` of `path`, at most `MAX_BYTES` of it, and the offset after it.
/// An offset past the end of `path` is one into the log it rotated into, `<path>.1`: the rest
/// of that one comes first, then `path` from its start.
pub fn since(path: &Path, offset: u64) -> io::Result<(Vec<u8>, u64)> {
    let mut file = File::open(path)?;
    let mut data = Vec::new();
    let mut from = offset;
    if offset > file.metadata()?.len() {
        let mut rotated = path.as_os_str().to_owned();
        rotated.push(".1");
        match File::open(&rotated) {
            Ok(mut previous) if offset < previous.metadata()?.len() => {
                previous.seek(SeekFrom::Start(offset))?;
                previous.take(MAX_BYTES).read_to_end(&mut data)?;
                if data.len() as u64 == MAX_BYTES {
                    return Ok((data, offset + MAX_BYTES));
                }
            }
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        from = 0;
    }
    file.seek(SeekFrom::Start(from))?;
    let before = data.len();
    file.take(MAX_BYTES - before as u64).read_to_end(&mut data)?;
    let end = from + (data.len() - before) as u64;
    Ok((data, end))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn log(name: &str, content: &[u8]) -> std::path::PathBuf {
        let path =
            std::env::temp_dir().join(format!("fleet-node-log-{}-{name}", std::process::id()));
        File::create(&path).unwrap().write_all(content).unwrap();
        path
    }

    #[test]
    fn tail_returns_the_last_lines_and_where_they_end() {
        let path = log("tail", b"a\nb\nc\nd\n");
        assert_eq!(tail(&path, 2).unwrap(), (b"c\nd\n".to_vec(), 8));
        assert_eq!(tail(&path, 99).unwrap(), (b"a\nb\nc\nd\n".to_vec(), 8));
        assert_eq!(tail(&log("open", b"a\nb\nc"), 1).unwrap(), (b"c".to_vec(), 5));
    }

    #[test]
    fn a_huge_log_is_bounded_and_starts_on_a_line_boundary() {
        let line = b"0123456789abcdef\n";
        let path = log("big", &line.repeat(40_000));
        assert_eq!(tail(&path, 2000).unwrap().0.len(), 17 * 2000);
        let (all, end) = tail(&path, 100_000).unwrap();
        assert!(all.len() as u64 <= MAX_BYTES && all.starts_with(line));
        assert_eq!(end, 17 * 40_000);
        let (next, after) = since(&path, 17 * 39_999).unwrap();
        assert_eq!((next.as_slice(), after), (&line[..], 17 * 40_000));
        let (first, after) = since(&path, 0).unwrap();
        assert_eq!((first.len() as u64, after), (MAX_BYTES, MAX_BYTES));
    }

    #[test]
    fn a_read_past_a_rotation_finishes_the_rotated_log_first() {
        let path = log("rotated", b"new\n");
        let mut rotated = path.as_os_str().to_owned();
        rotated.push(".1");
        File::create(&rotated).unwrap().write_all(b"old 1\nold 2\n").unwrap();
        assert_eq!(since(&path, 6).unwrap(), (b"old 2\nnew\n".to_vec(), 4));
        assert_eq!(since(&path, 4).unwrap(), (vec![], 4), "nothing new");
        assert_eq!(since(&path, 99).unwrap(), (b"new\n".to_vec(), 4), "a lost offset starts the log anew");
        std::fs::remove_file(&rotated).unwrap();
        assert_eq!(since(&path, 6).unwrap(), (b"new\n".to_vec(), 4));
    }

    #[test]
    fn a_missing_file_is_not_found() {
        let missing = std::env::temp_dir().join("fleet-node-log-does-not-exist");
        assert_eq!(
            tail(&missing, 5).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(since(&missing, 0).unwrap_err().kind(), io::ErrorKind::NotFound);
    }
}
