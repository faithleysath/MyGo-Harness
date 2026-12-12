use bytes::Bytes;
use mygo_types::{
    BlobOwnerKind,
    id::{EntryId, RevisionId, UploadId},
};

/// Seals immutable attachment bytes on the JS worker against the host's shared budget.
pub trait OutputBlob: Sized + Send + 'static {
    fn prepare(bytes: Bytes) -> Result<Self, String>;
    fn valid_mime(kind: &str, mime: &str) -> bool;
}

pub enum Part<B> {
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
        owner_kind: BlobOwnerKind,
        owner_id: String,
        slot: String,
        blob_hash: Option<String>,
        mime: Option<String>,
        filename: Option<String>,
    },
    Bytes {
        kind: String,
        mime: String,
        filename: &'static str,
        blob: B,
    },
}

pub struct Parts<'a, B> {
    blocks: &'a Output<B>,
    preview: Option<&'a Part<B>>,
}

impl<B> Parts<'_, B> {
    pub fn iter(&self) -> impl Iterator<Item = &Part<B>> {
        self.blocks.parts.iter().map(|part| match part {
            Part::Text(_) => self.preview.unwrap_or(part),
            other => other,
        })
    }

    pub fn has_text_file(&self) -> bool {
        self.blocks.short_preview.is_some()
    }
}

/// Immutable result data shared by execution and receipt storage.
pub struct Output<B> {
    pub parts: Vec<Part<B>>,
    pub short_preview: Option<Part<B>>,
    pub text_bytes: usize,
}

impl<B> Output<B> {
    pub fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }
    pub fn view(&self) -> Parts<'_, B> {
        Parts {
            blocks: self,
            preview: None,
        }
    }

    pub fn with_preview_text(&self) -> Parts<'_, B> {
        Parts {
            blocks: self,
            preview: self.short_preview.as_ref(),
        }
    }
}
