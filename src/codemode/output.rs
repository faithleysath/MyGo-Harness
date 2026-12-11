use tokio::sync::{Semaphore, SemaphorePermit};

use crate::{
    blobs,
    id::{EntryId, RevisionId, UploadId},
};
use axum::body::Bytes;

const MIB: usize = 1024 * 1024;
pub(crate) const TASK_BYTES: usize = 52 * MIB;
pub(crate) const MAX_TEXT_BYTES: usize = crate::graph::TOOL_RESULT_TEXT_BYTES;
const MAX_RAW_TEXT_BYTES: usize = 8 * MIB;
const BG_HEAD_BYTES: usize = 64 * 1024;
const BG_TAIL_RESERVE_BYTES: usize = 192 * 1024 - 128;
const PREVIEW_HEAD_BYTES: usize = 2 * 1024;
const PREVIEW_TAIL_BYTES: usize = 2 * 1024;
const PART_METADATA: usize = 192;
const TEXT_FILE_NAME: &str = "codemode-output.txt";
const TEXT_FILE_MIME: &str = "text/plain";
const TEXT_FILE_METADATA: usize =
    PART_METADATA + "file".len() + TEXT_FILE_NAME.len() + TEXT_FILE_MIME.len();
const GLOBAL_BYTES: usize = 192 * MIB;
static OUTPUT_BUDGET: Semaphore = Semaphore::const_new(GLOBAL_BYTES);

pub enum Part {
    Text(String),
    Upload {
        kind: String,
        id: UploadId,
    },
    VfsRef {
        kind: String,
        vfs_path: String,
    },
    EntryRef {
        kind: String,
        entry_id: EntryId,
        revision_id: Option<RevisionId>,
    },
    BlobRef {
        kind: String,
        source: blobs::BlobSource,
        blob_hash: Option<String>,
        mime: Option<String>,
        filename: Option<String>,
    },
    Bytes {
        kind: String,
        mime: String,
        filename: &'static str,
        blob: blobs::PreparedBlob,
    },
}

pub struct Parts<'a> {
    blocks: &'a Blocks,
    preview: Option<&'a Part>,
}

impl Parts<'_> {
    pub fn iter(&self) -> impl Iterator<Item = &Part> {
        self.blocks.parts.iter().map(|part| match part {
            Part::Text(_) => self.preview.unwrap_or(part),
            other => other,
        })
    }

    pub fn has_text_file(&self) -> bool {
        self.blocks.short_preview.is_some()
    }
}

#[derive(Default)]
pub struct Blocks {
    parts: Vec<Part>,
    reserved: usize,
    text_bytes: usize,
    metadata_bytes: usize,
    // An oversized result has one inline text part and one prepared file. The
    // foreground view substitutes this shorter preview at the same position.
    short_preview: Option<Part>,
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
        self.text_bytes + self.metadata_bytes
    }

    fn acquire(&self, bytes: usize) -> Result<SemaphorePermit<'static>, String> {
        if bytes > TASK_BYTES - self.reserved {
            return Err("task output budget exceeded".into());
        }
        OUTPUT_BUDGET
            .try_acquire_many(bytes as u32)
            .map_err(|_| "global output budget exceeded".to_owned())
    }

    fn reserve(&mut self, bytes: usize) -> Result<(), String> {
        let bytes = bytes.saturating_add(2 * std::mem::size_of::<Part>());
        self.acquire(bytes)?.forget();
        self.reserved += bytes;
        Ok(())
    }
    fn reserve_text(&mut self, len: usize) -> Result<(), String> {
        let len = len + usize::from(self.text_bytes != 0); // LF between text parts
        if len > MAX_RAW_TEXT_BYTES.saturating_sub(self.text_bytes()) {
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
            blocks: self,
            preview: None,
        }
    }

    pub fn with_preview_text(&self) -> Parts<'_> {
        Parts {
            blocks: self,
            preview: self.short_preview.as_ref(),
        }
    }

    /// Seal after all text (including console output) has been collected, on the JS worker.
    /// The immutable file can be reused if SQLite retries delivery of this outcome.
    pub fn prepare_text_on_worker(&mut self) -> Result<(), String> {
        if self.text_bytes() <= MAX_TEXT_BYTES || self.short_preview.is_some() {
            return Ok(());
        }
        let mut indices = self
            .parts
            .iter()
            .enumerate()
            .filter_map(|(i, p)| matches!(p, Part::Text(_)).then_some(i));
        let first = indices.next().ok_or("oversized result has no text")?;
        let multiple = indices.next().is_some();
        let available = MAX_TEXT_BYTES - self.metadata_bytes - TEXT_FILE_METADATA - 128;
        let previews = self.text_bytes.min(available)
            + self.text_bytes.min(PREVIEW_HEAD_BYTES + PREVIEW_TAIL_BYTES)
            + 256;
        self.reserve(TEXT_FILE_METADATA + previews)?;
        let text = if multiple {
            // The single-file CAS constructor takes contiguous bytes. Charge the temporary
            // join while the original strings still exist, then return its permits.
            let scratch = self.acquire(self.text_bytes)?;
            let mut joined = String::with_capacity(self.text_bytes);
            self.parts.retain(|part| {
                if let Part::Text(value) = part {
                    if !joined.is_empty() {
                        joined.push('\n');
                    }
                    joined.push_str(value);
                    false
                } else {
                    true
                }
            });
            drop(scratch);
            joined
        } else {
            let Part::Text(text) = self.parts.remove(first) else {
                unreachable!()
            };
            text
        };
        let short = clipped_text(
            &text,
            available,
            PREVIEW_HEAD_BYTES,
            PREVIEW_TAIL_BYTES,
            "output preview only",
        );
        let background = clipped_text(
            &text,
            available,
            BG_HEAD_BYTES,
            BG_TAIL_RESERVE_BYTES,
            "text output truncated",
        );
        let blob = blobs::prepare_on_worker(Bytes::from(text)).map_err(|e| e.to_string())?;
        self.parts.insert(first, Part::Text(background));
        self.parts.push(Part::Bytes {
            kind: "file".into(),
            mime: TEXT_FILE_MIME.into(),
            filename: TEXT_FILE_NAME,
            blob,
        });
        self.short_preview = Some(Part::Text(short));
        Ok(())
    }
    // References cannot be clipped like text. Charge both the serialized fields and
    // their enclosing objects, leaving room for a preview marker alongside media.
    fn reserve_metadata(&mut self, fields: &[&str], data_len: usize) -> Result<(), String> {
        let mut bytes = PART_METADATA;
        for field in fields {
            if field.len() > MAX_TEXT_BYTES {
                return Err("output metadata exceeds 256 KiB".into());
            }
            bytes += field.len()
                + field
                    .bytes()
                    .map(|b| match b {
                        b'"' | b'\\' | b'\n' | b'\r' | b'\t' | 8 | 12 => 1,
                        0..=31 => 5,
                        _ => 0,
                    })
                    .sum::<usize>();
        }
        if bytes > (MAX_TEXT_BYTES - 128 - TEXT_FILE_METADATA).saturating_sub(self.metadata_bytes)
            || bytes > MAX_RAW_TEXT_BYTES.saturating_sub(self.text_bytes())
        {
            return Err("output metadata exceeds text budget".into());
        }
        self.reserve(bytes + data_len)?;
        self.metadata_bytes += bytes;
        Ok(())
    }

    pub fn push_upload(&mut self, kind: String, id: UploadId) -> Result<(), String> {
        self.reserve_metadata(&[&kind, id.as_str()], 0)?;
        self.parts.push(Part::Upload { kind, id });
        Ok(())
    }

    pub fn push_vfs_ref(&mut self, kind: String, vfs_path: String) -> Result<(), String> {
        self.reserve_metadata(&[&kind, &vfs_path], 0)?;
        self.parts.push(Part::VfsRef { kind, vfs_path });
        Ok(())
    }

    pub fn push_entry_ref(
        &mut self,
        kind: String,
        entry_id: EntryId,
        revision_id: Option<RevisionId>,
    ) -> Result<(), String> {
        self.reserve_metadata(
            &[
                &kind,
                entry_id.as_str(),
                revision_id.as_ref().map_or("", |id| id.as_str()),
            ],
            0,
        )?;
        self.parts.push(Part::EntryRef {
            kind,
            entry_id,
            revision_id,
        });
        Ok(())
    }

    pub fn push_blob_ref(
        &mut self,
        kind: String,
        source: blobs::BlobSource,
        blob_hash: Option<String>,
        mime: Option<String>,
        mut filename: Option<String>,
    ) -> Result<(), String> {
        self.reserve_metadata(
            &[
                &kind,
                blob_hash.as_deref().unwrap_or(""),
                mime.as_deref().unwrap_or(""),
                filename.as_deref().unwrap_or(""),
                source.owner_kind.as_str(),
                &source.owner_id,
                &source.slot,
            ],
            0,
        )?;
        if let Some(name) = &mut filename {
            name.retain(|c| !c.is_control());
        }
        self.parts.push(Part::BlobRef {
            kind,
            source,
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
        if !valid_mime(&kind, &mime) {
            return Err("invalid MIME type for output kind".into());
        }
        self.reserve_metadata(&[&kind, &mime], bytes.len())?;
        let blob =
            blobs::prepare_on_worker(Bytes::copy_from_slice(bytes)).map_err(|e| e.to_string())?;
        self.parts.push(Part::Bytes {
            kind,
            mime,
            filename: "",
            blob,
        });
        Ok(())
    }
}

fn clipped_text(text: &str, available: usize, head: usize, tail: usize, label: &str) -> String {
    use std::fmt::Write;
    let head = head.min(available / 2);
    let tail = tail.min(available - head);
    let end = text.floor_char_boundary(head);
    let start = text.ceil_char_boundary(text.len().saturating_sub(tail));
    if start <= end {
        return text.to_owned();
    }
    let mut preview = String::with_capacity(end + (text.len() - start) + 128);
    preview.push_str(&text[..end]);
    write!(
        preview,
        "\n... [{label}: omitted {} bytes of {} total] ...\n",
        start - end,
        text.len()
    )
    .unwrap();
    preview.push_str(&text[start..]);
    preview
}

pub(super) fn valid_mime(kind: &str, mime: &str) -> bool {
    crate::mime_types::any_concrete_mime(mime)
        .is_ok_and(|m| kind == "file" || m.type_().as_str() == kind)
}
