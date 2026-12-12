use crate::{
    Error, Result,
    blobs::{self, BlobSource, ResolvedBlobRef},
    id::PlanId,
    principal::BlobOwnerKind,
    store::Db,
};
use axum::body::Bytes;
use mygo_model::wire::{MediaRef, Wire};
use rusqlite::Connection;
use std::sync::Arc;
use tokio::sync::SemaphorePermit;

pub(crate) struct MediaBlob {
    reference: ResolvedBlobRef,
    // Downloads re-authorize each slice. Replay is pinned to the verified immutable plan.
    source: Option<Arc<(BlobSource, String)>>,
}

impl Db {
    pub(super) async fn download_source_info(
        &self,
        handle: BlobSource,
        actor: String,
    ) -> Result<(ResolvedBlobRef, bool)> {
        self.call(move |s| {
            let r = blobs::resolve_source(&s.conn, &handle, &actor)?;
            let present = blobs::blob_present(&s.conn, &r.hash, Some(r.byte_len))?;
            Ok((r, present))
        })
        .await
    }

    // Recheck ownership after a peer fetch. A live entry or temporary upload can disappear meanwhile.
    pub(super) async fn open_download(
        &self,
        handle: BlobSource,
        actor: String,
        expected: ResolvedBlobRef,
    ) -> Result<MediaBlob> {
        self.call(move |s| {
            let current = blobs::resolve_source(&s.conn, &handle, &actor)?;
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
            let r = blobs::lookup_ref(
                &s.conn,
                BlobOwnerKind::Plan,
                pid.as_str(),
                &format!("media:{idx}"),
            )?
            .ok_or_else(|| Error::conflict("frozen plan media root missing"))?;
            let expected = wire
                .media
                .get(idx)
                .ok_or_else(|| Error::conflict("frozen plan media root missing"))?;
            if MediaRef::from(&r) != *expected {
                return Err(Error::conflict("frozen plan media root changed"));
            }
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

    pub(super) fn reference(&self) -> &ResolvedBlobRef {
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
            if let Some(handle) = handle {
                let r = blobs::resolve_source(&s.conn, &handle.0, &handle.1)?;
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
