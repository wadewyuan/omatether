//! Reading an agent's output a line at a time, without letting one bad line
//! end the session.
//!
//! tokio's `Lines` fails the whole read on a byte that is not UTF-8, and every
//! reader here looped on `while let Ok(Some(line))`, so a single such byte
//! (a tool's binary output, a truncated multi-byte character) ended the
//! session with nothing logged and the chat waiting. It also buffers a line of
//! any length. This decodes lossily and skips a line past [`MAX_LINE`].

use std::io;

use tokio::io::{AsyncBufReadExt as _, AsyncRead, AsyncReadExt as _, BufReader};

/// The longest line kept. Far above any real frame — an inline screenshot in
/// a stream-json frame is a few MiB — and low enough that a runaway process
/// cannot grow this one without bound.
const MAX_LINE: usize = 64 * 1024 * 1024;

pub struct Lines<R> {
    reader: BufReader<R>,
    buf: Vec<u8>,
    max: usize,
}

impl<R: AsyncRead + Unpin> Lines<R> {
    pub fn new(reader: R) -> Self {
        Self::with_max(reader, MAX_LINE)
    }

    fn with_max(reader: R, max: usize) -> Self {
        Self {
            reader: BufReader::new(reader),
            buf: Vec::new(),
            max,
        }
    }

    /// The next line without its `\n` or `\r\n`, `None` at the end, or the
    /// I/O error that stopped the read. Bytes that are not UTF-8 come back as
    /// U+FFFD; a line over the cap is logged and skipped.
    pub async fn next_line(&mut self) -> io::Result<Option<String>> {
        loop {
            self.buf.clear();
            let limit = self.max as u64 + 1;
            let read = (&mut self.reader)
                .take(limit)
                .read_until(b'\n', &mut self.buf)
                .await?;
            if read == 0 {
                return Ok(None);
            }
            if self.buf.last() != Some(&b'\n') && self.buf.len() > self.max {
                tracing::warn!(target: "omatether::lines", "skipped an output line over {} bytes", self.max);
                if !self.skip_rest_of_line().await? {
                    return Ok(None);
                }
                continue;
            }
            if self.buf.last() == Some(&b'\n') {
                self.buf.pop();
                if self.buf.last() == Some(&b'\r') {
                    self.buf.pop();
                }
            }
            // The buffer is reused, so a large line's allocation is not kept
            // past the next ordinary one.
            let line = String::from_utf8_lossy(&self.buf).into_owned();
            if self.buf.capacity() > 64 * 1024 {
                self.buf = Vec::new();
            }
            return Ok(Some(line));
        }
    }

    /// Read and drop the rest of an overlong line. `false` if the output ended
    /// first.
    async fn skip_rest_of_line(&mut self) -> io::Result<bool> {
        loop {
            self.buf.clear();
            let read = (&mut self.reader)
                .take(self.max as u64)
                .read_until(b'\n', &mut self.buf)
                .await?;
            if read == 0 {
                return Ok(false);
            }
            if self.buf.last() == Some(&b'\n') {
                return Ok(true);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn all(input: &[u8], max: usize) -> Vec<String> {
        let mut lines = Lines::with_max(input, max);
        let mut out = Vec::new();
        while let Some(line) = lines.next_line().await.unwrap() {
            out.push(line);
        }
        out
    }

    #[tokio::test]
    async fn a_byte_that_is_not_utf8_does_not_end_the_output() {
        let got = all(b"{\"a\":1}\nbin \xff\xfe here\r\n{\"b\":2}", MAX_LINE).await;
        assert_eq!(got, ["{\"a\":1}", "bin \u{fffd}\u{fffd} here", "{\"b\":2}"]);
    }

    #[tokio::test]
    async fn an_overlong_line_is_skipped_and_the_next_one_read() {
        let got = all(b"short\n0123456789abcdef\nafter\n", 8).await;
        assert_eq!(got, ["short", "after"]);
        // Exactly at the cap is kept; an overlong last line just ends it.
        assert_eq!(all(b"12345678\n123456789", 8).await, ["12345678"]);
    }
}
