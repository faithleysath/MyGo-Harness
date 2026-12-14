use crate::{Error, Result, blobs, media::BlobSource, store::Db};
use bytes::Bytes;
use mygo_trust::delegation::DelegationContext;
use mygo_types::{BlobOwnerKind, ResolvedBlobRef, id::RunId};
use rusqlite::Connection;
use std::sync::Arc;
use tokio::sync::SemaphorePermit;

pub struct MediaBlob {
    reference: ResolvedBlobRef,
    source: Arc<(BlobSource, String)>,
    run: Option<(RunId, Arc<DelegationContext>)>,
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
            MediaBlob::from_resolved(&s.conn, current, Arc::new((handle, actor)))
        })
        .await
    }
}

impl MediaBlob {
    // A committed message owns immutable slots. Only the live grant needs
    // rechecking for every slice, including repeated uses of the same slot.
    pub(crate) fn for_replay(
        run: RunId,
        authority: Arc<DelegationContext>,
        slot: crate::input::MessageMedia,
    ) -> Self {
        let (source, reference) = slot.into_parts();
        Self {
            reference,
            source: Arc::new((source, crate::principal::LOCAL_PRINCIPAL.into())),
            run: Some((run, authority)),
        }
    }

    fn from_resolved(
        conn: &Connection,
        reference: ResolvedBlobRef,
        source: Arc<(BlobSource, String)>,
    ) -> Result<Self> {
        if !blobs::blob_present(conn, &reference.hash, Some(reference.byte_len))? {
            return Err(Error::conflict("media source bytes unavailable locally"));
        }
        Ok(Self {
            reference,
            source,
            run: None,
        })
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
        let run = self.run.clone();
        db.call(move |s| {
            if let Some((run, ctx)) = run {
                crate::input::check_media_authority(s, run, (*ctx).clone())?;
            } else if handle.0.owner_kind == BlobOwnerKind::MessagePart {
                // The message was resolved at open and is immutable, even after branch retirement.
                super::require_workspace_read(&s.conn, &handle.1)?;
            } else {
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
