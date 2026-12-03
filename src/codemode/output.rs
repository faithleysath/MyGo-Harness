use tokio::sync::Semaphore;

use crate::id::AttachmentId;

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

#[derive(Clone)]
pub enum Part {
    Text(String),
    Attachment {
        kind: String,
        id: AttachmentId,
    },
    Bytes {
        kind: String,
        mime: String,
        data: Vec<u8>,
    },
}

#[derive(Default)]
pub struct Blocks {
    pub parts: Vec<Part>,
    reserved: usize,
    text_bytes: usize,
}

impl Drop for Blocks {
    fn drop(&mut self) {
        OUTPUT_BUDGET.add_permits(self.reserved);
    }
}

impl Blocks {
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
    /// Clone parts with combined text truncated to head+tail if it exceeds `MAX_TEXT_BYTES`.
    pub fn with_truncated_text(&self) -> Vec<Part> {
        if self.text_bytes <= MAX_TEXT_BYTES {
            return self.parts.clone();
        }
        self.clip_text(BG_HEAD_BYTES, BG_TAIL_RESERVE_BYTES, "text output truncated")
    }
    /// Clone parts with combined text replaced by a 4 KiB head+tail preview.
    pub fn with_preview_text(&self) -> Vec<Part> {
        self.clip_text(PREVIEW_HEAD_BYTES, PREVIEW_TAIL_BYTES, "output preview only")
    }
    fn clip_text(&self, head_bytes: usize, tail_bytes: usize, label: &str) -> Vec<Part> {
        let mut combined = String::with_capacity(self.text_bytes);
        let mut out = Vec::with_capacity(self.parts.len());
        let mut text_slot = None;
        for part in &self.parts {
            match part {
                Part::Text(t) => {
                    if text_slot.is_none() {
                        text_slot = Some(out.len());
                        out.push(Part::Text(String::new()));
                    } else {
                        combined.push('\n');
                    }
                    combined.push_str(t);
                }
                other => out.push(other.clone()),
            }
        }
        if let Some(slot) = text_slot {
            let total = combined.len();
            let head_end = combined.floor_char_boundary(head_bytes);
            let tail_start = combined
                .ceil_char_boundary(total.saturating_sub(tail_bytes))
                .max(head_end);
            let omitted = tail_start - head_end;
            let truncated = if omitted > 0 {
                format!(
                    "{}\n... [{label}: omitted {omitted} bytes of {total} total] ...\n{}",
                    &combined[..head_end],
                    &combined[tail_start..]
                )
            } else {
                combined
            };
            out[slot] = Part::Text(truncated);
        }
        out
    }
    pub fn push_attachment(&mut self, kind: String, id: AttachmentId) -> Result<(), String> {
        if !matches!(kind.as_str(), "image" | "audio" | "video") {
            return Err("invalid attachment reference".into());
        }
        self.reserve(kind.len())?;
        self.parts.push(Part::Attachment { kind, id });
        Ok(())
    }
    pub fn push_bytes(&mut self, kind: String, mime: String, bytes: &[u8]) -> Result<(), String> {
        if bytes.is_empty()
            || bytes.len() > crate::media::MAX_ATTACHMENT_BYTES
            || !matches!(kind.as_str(), "image" | "audio" | "video")
            || !mime
                .parse::<mime::Mime>()
                .is_ok_and(|m| m.type_().as_str() == kind && !m.essence_str().contains('*'))
        {
            return Err(
                "invalid media bytes, MIME type or attachment size (maximum 50 MiB)".into(),
            );
        }
        self.reserve(bytes.len() + kind.len() + mime.len())?;
        self.parts.push(Part::Bytes {
            kind,
            mime,
            data: bytes.to_vec(),
        });
        Ok(())
    }
}
