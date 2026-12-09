use tokio::sync::Semaphore;

use crate::id::{AttachmentId, BlockId};

const MIB: usize = 1024 * 1024;
pub(crate) const TASK_BYTES: usize = 52 * MIB;
pub(crate) const MAX_TEXT_BYTES: usize = 256 * 1024;
const MAX_RAW_TEXT_BYTES: usize = 8 * MIB;
const BG_HEAD_BYTES: usize = 64 * 1024;
const BG_TAIL_RESERVE_BYTES: usize = 192 * 1024 - 128;
const PREVIEW_HEAD_BYTES: usize = 2 * 1024;
const PREVIEW_TAIL_BYTES: usize = 2 * 1024;
const GLOBAL_BYTES: usize = 192 * MIB;
static OUTPUT_BUDGET: Semaphore = Semaphore::const_new(GLOBAL_BYTES);

pub enum Part {
    Text(String),
    Attachment {
        kind: String,
        id: AttachmentId,
    },
    VfsRef {
        kind: String,
        vfs_path: String,
    },
    BlockRef {
        kind: String,
        block_id: BlockId,
    },
    BlobRef {
        kind: String,
        blob_hash: String,
        mime: Option<String>,
        filename: Option<String>,
    },
    Bytes {
        kind: String,
        mime: String,
        data: Vec<u8>,
        hash: blake3::Hash,
    },
}

pub struct Parts<'a> {
    parts: &'a [Part],
    preview: Option<Part>,
}

impl Parts<'_> {
    pub fn iter(&self) -> impl Iterator<Item = &Part> {
        let mut replacement = self.preview.as_ref();
        self.parts.iter().filter_map(move |part| {
            if self.preview.is_some() && matches!(part, Part::Text(_)) {
                replacement.take()
            } else {
                Some(part)
            }
        })
    }
}

#[derive(Default)]
pub struct Blocks {
    parts: Vec<Part>,
    reserved: usize,
    text_bytes: usize,
}

impl Drop for Blocks {
    fn drop(&mut self) {
        OUTPUT_BUDGET.add_permits(self.reserved);
    }
}

impl Blocks {
    pub fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }

    pub fn text_bytes(&self) -> usize {
        self.text_bytes
    }

    fn reserve(&mut self, bytes: usize) -> Result<(), String> {
        let bytes = bytes.saturating_add(128);
        // The VM checks the script's block count before appending its console output.
        if bytes > TASK_BYTES - self.reserved {
            return Err("task output budget exceeded".into());
        }
        OUTPUT_BUDGET
            .try_acquire_many(bytes as u32)
            .map_err(|_| "global output budget exceeded".to_owned())?
            .forget();
        self.reserved += bytes;
        Ok(())
    }
    fn reserve_text(&mut self, len: usize) -> Result<(), String> {
        if len > MAX_RAW_TEXT_BYTES.saturating_sub(self.text_bytes) {
            return Err("task text output budget exceeded".into());
        }
        self.reserve(len)?;
        self.text_bytes += len;
        Ok(())
    }
    pub fn push_text(&mut self, text: String) -> Result<(), String> {
        if text.trim().is_empty() {
            return Err("expected nonempty text".into());
        }
        self.reserve_text(text.len())?;
        self.parts.push(Part::Text(text));
        Ok(())
    }
    pub fn append_console(&mut self, logs: String) -> Result<(), String> {
        let prefix = if self.parts.is_empty() {
            ""
        } else {
            "Console output:\n"
        };
        self.reserve_text(prefix.len() + logs.len())
            .map_err(|e| format!("{e}\n\nConsole output:\n{logs}"))?;
        let text = if prefix.is_empty() {
            logs
        } else {
            format!("{prefix}{logs}")
        };
        self.parts.push(Part::Text(text));
        Ok(())
    }
    pub fn view(&self) -> Parts<'_> {
        Parts {
            parts: &self.parts,
            preview: None,
        }
    }

    pub fn with_truncated_text(&self) -> Parts<'_> {
        if self.text_bytes <= MAX_TEXT_BYTES {
            return self.view();
        }
        self.clip_text(
            BG_HEAD_BYTES,
            BG_TAIL_RESERVE_BYTES,
            "text output truncated",
        )
    }

    pub fn with_preview_text(&self) -> Parts<'_> {
        self.clip_text(
            PREVIEW_HEAD_BYTES,
            PREVIEW_TAIL_BYTES,
            "output preview only",
        )
    }

    fn clip_text(&self, head_bytes: usize, tail_bytes: usize, label: &str) -> Parts<'_> {
        use std::fmt::Write;
        let texts = self.parts.iter().filter_map(|p| match p {
            Part::Text(text) => Some(text.as_str()),
            _ => None,
        });
        let count = texts.clone().count();
        if count == 0 {
            return self.view();
        }
        let total = self.text_bytes + count - 1;
        let tail_start = total.saturating_sub(tail_bytes);
        let mut preview = String::with_capacity(total.min(head_bytes + tail_bytes + 96));
        let mut reached_tail = false;
        let mut at = 0;
        for (i, text) in texts.enumerate() {
            for piece in [if i == 0 { "" } else { "\n" }, text] {
                let end = piece.floor_char_boundary(head_bytes.saturating_sub(at));
                preview.push_str(&piece[..end]);
                let start = piece
                    .ceil_char_boundary(tail_start.saturating_sub(at))
                    .max(end);
                if !reached_tail && (start < piece.len() || at + piece.len() == total) {
                    reached_tail = true;
                    let omitted = at + start - preview.len();
                    if omitted > 0 {
                        write!(
                            preview,
                            "\n... [{label}: omitted {omitted} bytes of {total} total] ...\n"
                        )
                        .unwrap();
                    }
                }
                preview.push_str(&piece[start..]);
                at += piece.len();
            }
        }
        Parts {
            parts: &self.parts,
            preview: Some(Part::Text(preview)),
        }
    }
    pub fn push_attachment(&mut self, kind: String, id: AttachmentId) -> Result<(), String> {
        if !matches!(kind.as_str(), "image" | "audio" | "video" | "file") {
            return Err("invalid attachment reference".into());
        }
        self.reserve(kind.len())?;
        self.parts.push(Part::Attachment { kind, id });
        Ok(())
    }
    pub fn push_vfs_ref(&mut self, kind: String, vfs_path: String) -> Result<(), String> {
        if !matches!(kind.as_str(), "image" | "audio" | "video" | "file") {
            return Err("invalid media/file reference kind".into());
        }
        if vfs_path.trim().is_empty() {
            return Err("vfs_path must be nonempty".into());
        }
        self.reserve(kind.len() + vfs_path.len())?;
        self.parts.push(Part::VfsRef { kind, vfs_path });
        Ok(())
    }
    pub fn push_block_ref(&mut self, kind: String, block_id: BlockId) -> Result<(), String> {
        if !matches!(kind.as_str(), "image" | "audio" | "video" | "file") {
            return Err("invalid media/file reference kind".into());
        }
        self.reserve(kind.len() + 32)?;
        self.parts.push(Part::BlockRef { kind, block_id });
        Ok(())
    }
    pub fn push_blob_ref(
        &mut self,
        kind: String,
        blob_hash: String,
        mime: Option<String>,
        filename: Option<String>,
    ) -> Result<(), String> {
        if !matches!(kind.as_str(), "image" | "audio" | "video" | "file") {
            return Err("invalid media/file reference kind".into());
        }
        crate::blobs::hex_decode_32(&blob_hash)
            .map_err(|_| "blob_hash must be a 64-char hex BLAKE3 digest".to_owned())?;
        self.reserve(kind.len() + blob_hash.len())?;
        self.parts.push(Part::BlobRef {
            kind,
            blob_hash,
            mime,
            filename,
        });
        Ok(())
    }
    pub fn push_bytes(&mut self, kind: String, mime: String, bytes: &[u8]) -> Result<(), String> {
        if bytes.is_empty()
            || bytes.len() > crate::media::MAX_ATTACHMENT_BYTES
            || !matches!(kind.as_str(), "image" | "audio" | "video" | "file")
        {
            return Err(
                "invalid media bytes, MIME type or attachment size (maximum 50 MiB)".into(),
            );
        }
        let mime_ok = if kind == "file" {
            mime.parse::<mime::Mime>()
                .is_ok_and(|m| !m.essence_str().contains('*'))
        } else {
            mime.parse::<mime::Mime>()
                .is_ok_and(|m| m.type_().as_str() == kind && !m.essence_str().contains('*'))
        };
        if !mime_ok {
            return Err(
                "invalid media bytes, MIME type or attachment size (maximum 50 MiB)".into(),
            );
        }
        self.reserve(bytes.len() + kind.len() + mime.len())?;
        let data = bytes.to_vec();
        let hash = blake3::hash(&data);
        self.parts.push(Part::Bytes {
            kind,
            mime,
            data,
            hash,
        });
        Ok(())
    }
}
