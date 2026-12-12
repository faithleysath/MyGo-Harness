use mygo_types::id::MessageId;
use serde::Serialize;
use tokio_util::bytes::Bytes;
#[derive(Clone)]
pub struct Notice {
    pub(super) seq: u64,
    pub(super) name_len: usize,
    pub(super) remote: bool,
    pub(super) message_id: Option<MessageId>,
    pub(super) frame: Bytes,
}

impl Notice {
    pub(super) fn json(
        seq: u64,
        name: &'static str,
        message_id: Option<MessageId>,
        value: &impl Serialize,
    ) -> serde_json::Result<Self> {
        let mut frame = Vec::new();
        frame.extend_from_slice(b"event: ");
        frame.extend_from_slice(name.as_bytes());
        frame.extend_from_slice(b"\ndata: ");
        serde_json::to_writer(&mut frame, value)?;
        frame.extend_from_slice(b"\n\n");
        Ok(Self {
            seq,
            name_len: name.len(),
            remote: false,
            message_id,
            frame: frame.into(),
        })
    }

    pub fn into_frame(self) -> Bytes {
        self.frame
    }

    pub fn is_remote(&self) -> bool {
        self.remote
    }

    pub fn name(&self) -> &str {
        let start = b"event: ".len();
        std::str::from_utf8(&self.frame[start..start + self.name_len]).expect("SSE event name")
    }

    pub fn message_id(&self) -> Option<MessageId> {
        self.message_id
    }

    // Only compact JSON produced by json() enters a Notice.
    pub fn data(&self) -> &str {
        let start = b"event: ".len() + self.name_len + b"\ndata: ".len();
        std::str::from_utf8(&self.frame[start..self.frame.len() - 2]).expect("serialized JSON")
    }
}

pub fn text_frame(event: &str, data: &str) -> Bytes {
    assert!(!event.contains(['\r', '\n']));
    let mut out = Vec::with_capacity(event.len() + data.len() + 16);
    out.extend_from_slice(b"event: ");
    out.extend_from_slice(event.as_bytes());
    out.push(b'\n');
    if !data.is_empty() {
        out.extend_from_slice(b"data: ");
        for part in data.split_inclusive(['\r', '\n']) {
            out.extend_from_slice(part.as_bytes());
            if part.ends_with(['\r', '\n']) {
                out.extend_from_slice(b"data: ");
            }
        }
        out.push(b'\n');
    }
    out.push(b'\n');
    out.into()
}
