//! Reading a file of JSON Lines a line at a time with bounded memory.
//!
//! Shared by the import's export reader and the bulk put object reader: both
//! read lines from a file that may be decompressed on the fly, and both need
//! the same two caps, on the length of one line and on the bytes one file may
//! yield.

use std::io::{BufRead, Read};

/// Most bytes one file may yield before reading it fails (50 GB): an export
/// file for the import, or one object for a bulk put.
///
/// Per file, since files are read one at a time. A legitimate file can be
/// large, but a gzip bomb is small on disk and enormous once inflated, and
/// this is what stops it. Reaching the cap is an error, not the end of the
/// file: stopping quietly at the limit would report a truncated file as a
/// complete one, with fewer rows than the export and nothing to say so.
pub(crate) const MAX_FILE_BYTES: u64 = 50 * 1024 * 1024 * 1024;

/// Maximum length of a single line in bytes (4 MB).
///
/// DynamoDB items are at most 400 KB, so this is generous even after JSON
/// overhead and base64 for binary attributes. The cap is applied while the
/// line is read, not after: a line is never held in memory past this size,
/// which is the only way a cap on line length can also cap memory.
pub(crate) const MAX_LINE_LENGTH: usize = 4 * 1024 * 1024;

/// BufReader capacity (256 KB). The default 8 KB is too small for gzip
/// decompression: larger buffers amortize decoder overhead significantly.
pub(crate) const BUF_READER_CAPACITY: usize = 256 * 1024;

/// What one call to [`read_bounded_line`] found.
pub(crate) enum LineRead {
    /// Nothing left to read.
    Eof,
    /// A line, in the buffer, without its newline.
    Line,
    /// A line longer than the limit. It was consumed and discarded rather than
    /// kept, and this is how long it was. Only the import reports the length:
    /// bulk put refuses the record whatever its length.
    TooLong(
        #[cfg_attr(
            not(any(feature = "import", test)),
            expect(dead_code, reason = "only the import reports a long line's length")
        )]
        usize,
    ),
}

/// Read one line into `buf`, keeping at most `limit` bytes of it in memory.
///
/// `read_line` reads the whole line first and lets the caller measure it
/// afterwards, so a line with no newline for a gigabyte costs a gigabyte
/// before any cap can act. This one watches the size as it copies, and once
/// the line is over the limit it stops keeping bytes and only counts them
/// until the newline, so memory is bounded by `limit` however long the line
/// runs.
///
/// Bulk put reads through [`scan_bounded_line`] instead, so this is only in
/// builds with the import.
#[cfg(any(feature = "import", test))]
pub(crate) fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    limit: usize,
) -> std::io::Result<LineRead> {
    let mut scan = LineScan::default();
    loop {
        if let Some(read) = scan_bounded_line(reader, buf, limit, &mut scan, u64::MAX)? {
            return Ok(read);
        }
    }
}

/// Where [`scan_bounded_line`] got to in a line it hasn't finished.
#[derive(Debug, Default)]
pub(crate) struct LineScan {
    discarded: usize,
    too_long: bool,
    /// Bytes consumed since the caller last set this to 0.
    pub(crate) scanned: u64,
}

/// [`read_bounded_line`] that gives up for now once `scan.scanned` reaches
/// `budget`, returning `None` with the line's progress kept in `buf` and
/// `scan`. The next call with the same `buf` and `scan` carries on with the
/// same line, so the reader can be left between calls without the rest of a
/// long line being read as a new one.
pub(crate) fn scan_bounded_line<R: BufRead>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    limit: usize,
    scan: &mut LineScan,
    budget: u64,
) -> std::io::Result<Option<LineRead>> {
    let found = scan_line(reader, buf, limit, scan, budget)?;
    if found.is_some() {
        scan.discarded = 0;
        scan.too_long = false;
    }
    Ok(found)
}

fn scan_line<R: BufRead>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    limit: usize,
    scan: &mut LineScan,
    budget: u64,
) -> std::io::Result<Option<LineRead>> {
    let LineScan {
        discarded,
        too_long,
        scanned,
    } = scan;
    loop {
        if *scanned >= budget {
            return Ok(None);
        }
        // Retried rather than failed, as `read_line` does: a signal landing
        // mid-read on a network mount is not a reason to abandon the file.
        let available = match reader.fill_buf() {
            Ok(available) => available,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if available.is_empty() {
            return Ok(Some(if *too_long {
                LineRead::TooLong(buf.len() + *discarded)
            } else if buf.is_empty() {
                LineRead::Eof
            } else {
                LineRead::Line
            }));
        }
        let (chunk, done) = match available.iter().position(|&b| b == b'\n') {
            Some(i) => (&available[..i], true),
            None => (available, false),
        };
        let used = chunk.len() + usize::from(done);
        if !*too_long {
            if buf.len() + chunk.len() > limit {
                *too_long = true;
                *discarded += buf.len() + chunk.len();
                buf.clear();
            } else {
                buf.extend_from_slice(chunk);
            }
        } else {
            *discarded += chunk.len();
        }
        reader.consume(used);
        *scanned += used as u64;
        if done {
            return Ok(Some(if *too_long {
                LineRead::TooLong(*discarded)
            } else {
                LineRead::Line
            }));
        }
    }
}

/// A reader that fails once it has yielded more than `limit` bytes.
///
/// `Read::take` would stop at the limit and look like the end of the file,
/// so a bomb would read as a short file that was read cleanly. Failing is
/// the honest outcome: the file is not one Dynoxide will take, and the caller
/// says so rather than taking part of it.
pub(crate) struct Capped<R> {
    inner: R,
    remaining: u64,
    limit: u64,
}

impl<R: Read> Capped<R> {
    pub(crate) fn new(inner: R, limit: u64) -> Self {
        Self {
            inner,
            remaining: limit,
            limit,
        }
    }
}

impl<R: Read> Read for Capped<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.remaining == 0 {
            // Anything past the limit means the file is bigger than allowed.
            // Probe one byte so a file that is exactly the limit still ends
            // cleanly rather than failing on its final read.
            let mut probe = [0u8; 1];
            return match self.inner.read(&mut probe)? {
                0 => Ok(0),
                _ => Err(std::io::Error::other(format!(
                    "file yields more than the {} byte limit",
                    self.limit
                ))),
            };
        }
        let want = usize::try_from(self.remaining).map_or(buf.len(), |r| r.min(buf.len()));
        let n = self.inner.read(&mut buf[..want])?;
        self.remaining -= n as u64;
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lines_of(bytes: &[u8], limit: usize) -> Vec<Result<String, usize>> {
        let mut reader = std::io::BufReader::with_capacity(7, bytes);
        let mut out = Vec::new();
        let mut buf = Vec::new();
        loop {
            buf.clear();
            match read_bounded_line(&mut reader, &mut buf, limit).unwrap() {
                LineRead::Eof => break,
                LineRead::Line => out.push(Ok(String::from_utf8(buf.clone()).unwrap())),
                LineRead::TooLong(n) => out.push(Err(n)),
            }
        }
        out
    }

    #[test]
    fn a_line_over_the_limit_is_discarded_not_held() {
        // The buffer never grows past the limit however long the line is,
        // and the length reported is the whole line, not the part kept.
        let long = "x".repeat(100);
        let input = format!("short\n{long}\nafter\n");
        let got = lines_of(input.as_bytes(), 10);
        assert_eq!(got, vec![Ok("short".into()), Err(100), Ok("after".into())]);
    }

    #[test]
    fn a_line_at_the_limit_is_kept_whole() {
        let exact = "y".repeat(10);
        let input = format!("{exact}\n");
        assert_eq!(lines_of(input.as_bytes(), 10), vec![Ok(exact)]);
    }

    #[test]
    fn a_final_line_without_a_newline_is_still_a_line() {
        assert_eq!(
            lines_of(b"one\ntwo", 10),
            vec![Ok("one".into()), Ok("two".into())]
        );
        assert_eq!(lines_of(b"", 10), Vec::<Result<String, usize>>::new());
    }

    #[test]
    fn an_overlong_last_line_without_a_newline_is_reported_too() {
        let long = "z".repeat(50);
        assert_eq!(lines_of(long.as_bytes(), 10), vec![Err(50)]);
    }

    #[test]
    fn reading_past_the_file_cap_is_an_error_not_an_end() {
        // Read::take would return EOF at the limit and the reader would report
        // a short file as a complete one. This has to fail instead.
        let mut capped = Capped::new(&b"0123456789"[..], 10);
        let mut all = Vec::new();
        std::io::Read::read_to_end(&mut capped, &mut all).unwrap();
        assert_eq!(
            all, b"0123456789",
            "a file exactly at the cap reads in full"
        );

        let mut capped = Capped::new(&b"0123456789X"[..], 10);
        let mut all = Vec::new();
        let err = std::io::Read::read_to_end(&mut capped, &mut all).unwrap_err();
        assert!(err.to_string().contains("limit"), "{err}");
    }
}
