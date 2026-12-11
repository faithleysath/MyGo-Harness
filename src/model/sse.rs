use std::time::Duration;
use tokio_util::{
    bytes::{Bytes, BytesMut},
    codec::{Decoder, LinesCodecError},
};

// Both consumers stop at the first error. Keep the undecoded suffix in FramedRead
// across cancellation, and hand completed lines out as views of its read buffer.
pub(crate) struct SseLines {
    limit: usize,
    scanned: usize,
}
impl SseLines {
    pub(crate) fn new(limit: usize) -> Self {
        Self { limit, scanned: 0 }
    }
}
impl Decoder for SseLines {
    type Item = Bytes;
    type Error = LinesCodecError;
    fn decode(
        &mut self,
        buf: &mut BytesMut,
    ) -> std::result::Result<Option<Bytes>, LinesCodecError> {
        let end = buf.len().min(self.limit + 1);
        if let Some(n) = buf[self.scanned..end].iter().position(|&b| b == b'\n') {
            let n = n + self.scanned;
            self.scanned = 0;
            let mut line = buf.split_to(n + 1).freeze();
            line.truncate(n);
            if line.ends_with(b"\r") {
                line.truncate(n - 1);
            }
            Ok(Some(line))
        } else if buf.len() > self.limit {
            Err(LinesCodecError::MaxLineLengthExceeded)
        } else {
            self.scanned = end;
            Ok(None)
        }
    }
    fn decode_eof(
        &mut self,
        buf: &mut BytesMut,
    ) -> std::result::Result<Option<Bytes>, LinesCodecError> {
        if let Some(line) = self.decode(buf)? {
            return Ok(Some(line));
        }
        self.scanned = 0;
        if buf.is_empty() || &buf[..] == b"\r" {
            return Ok(None);
        }
        let mut last = buf.split().freeze();
        if last.ends_with(b"\r") {
            last.truncate(last.len() - 1);
        }
        Ok(Some(last))
    }
}

pub(super) const IDLE: Duration = Duration::from_secs(60);
