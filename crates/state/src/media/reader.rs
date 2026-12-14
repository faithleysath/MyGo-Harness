use crate::{Error, Result, blobs, media::BlobSource, store::Db};
use bytes::Bytes;
use mygo_model::wire::Wire;
use mygo_types::{BlobOwnerKind, ResolvedBlobRef, id::PlanId};
use rusqlite::Connection;
use std::sync::Arc;
use tokio::sync::SemaphorePermit;

pub struct MediaBlob {
    reference: ResolvedBlobRef,
    // Downloads re-authorize each slice. Replay is pinned to the verified immutable plan.
    source: Option<Arc<(BlobSource, String)>>,
}

impl Db {
    pub async fn download_source_info(
        &self,
        handle: BlobSource,
        actor: String,
    ) -> Result<(ResolvedBlobRef, bool)> {
        self.call(move |s| {
            let r = crate::media::resolve_source(&s.conn, &handle, &actor)?;
            let present = blobs::blob_present(&s.conn, &r.hash, Some(r.byte_len))?;
            Ok((r, present))
        })
        .await
    }

    // Recheck ownership after a peer fetch. A live entry or temporary upload can disappear meanwhile.
    pub async fn open_download(
        &self,
        handle: BlobSource,
        actor: String,
        expected: ResolvedBlobRef,
    ) -> Result<MediaBlob> {
        self.call(move |s| {
            let current = crate::media::resolve_source(&s.conn, &handle, &actor)?;
            if current != expected {
                return Err(Error::conflict("media source changed during fetch"));
            }
            MediaBlob::from_resolved(&s.conn, current, Some(Arc::new((handle, actor))))
        })
        .await
    }

    pub(crate) async fn open_plan_media(
        &self,
        pid: PlanId,
        idx: usize,
        wire: Arc<Wire>,
    ) -> Result<MediaBlob> {
        self.call(move |s| {
            if !s
                .conn
                .prepare_cached("SELECT 1 FROM input_plans WHERE id=? AND state='committed'")?
                .exists([pid])?
            {
                return Err(Error::conflict("committed plan unavailable"));
            }
            let expected = wire
                .media
                .get(idx)
                .ok_or_else(|| Error::conflict("invalid frozen media index"))?;
            let r = ResolvedBlobRef {
                hash: blobs::hex_decode_32(&expected.blob_hash)?,
                byte_len: expected.byte_len,
                mime_type: expected.mime_type.clone(),
                filename: expected.filename.clone(),
            };
            MediaBlob::from_resolved(&s.conn, r, None)
        })
        .await
    }
}

impl MediaBlob {
    fn from_resolved(
        conn: &Connection,
        reference: ResolvedBlobRef,
        source: Option<Arc<(BlobSource, String)>>,
    ) -> Result<Self> {
        if !blobs::blob_present(conn, &reference.hash, Some(reference.byte_len))? {
            return Err(Error::conflict("media source bytes unavailable locally"));
        }
        Ok(Self { reference, source })
    }

    pub fn reference(&self) -> &ResolvedBlobRef {
        &self.reference
    }

    pub(super) async fn read_frame(
        &self,
        db: &Db,
        offset: usize,
        n: usize,
        budget: SemaphorePermit<'static>,
    ) -> Result<Frame> {
        let hash = self.reference.hash;
        let len = self.reference.byte_len;
        let handle = self.source.clone();
        db.call(move |s| {
            if let Some(handle) = handle.as_ref()
                && handle.0.owner_kind == BlobOwnerKind::MessagePart
            {
                // The message was resolved at open and is immutable, even after branch retirement.
                super::require_workspace_read(&s.conn, &handle.1)?;
            } else if let Some(handle) = handle {
                let r = crate::media::resolve_source(&s.conn, &handle.0, &handle.1)?;
                if r.hash != hash || r.byte_len != len {
                    return Err(Error::conflict("media source changed"));
                }
            }
            Ok(Frame {
                bytes: blobs::read_slice(&s.conn, &hash, offset, n)?,
                _budget: budget,
            })
        })
        .await
    }
}

pub(super) struct Frame {
    pub(super) bytes: Bytes,
    pub(super) _budget: SemaphorePermit<'static>,
}

impl AsRef<[u8]> for Frame {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
