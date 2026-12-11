use axum::body::Bytes;
use base64::prelude::{BASE64_STANDARD, Engine as _};
use futures_util::{Stream, stream};
use rusqlite::Connection;
use std::sync::Arc;
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::{
    Error, Result,
    blobs::{self, BlobSource, ResolvedBlobRef},
    store::Db,
};

// Keep each interior base64 frame divisible by three so concatenation never adds interior padding.
const FRAME_BYTES: usize = 192 * 1024;
static STREAM_BYTES: Semaphore = Semaphore::const_new(16 * 1024 * 1024);
static ENCODERS: Semaphore = Semaphore::const_new(4);

pub(crate) struct MediaBlob {
    pub(super) reference: ResolvedBlobRef,
}

impl MediaBlob {
    pub(crate) fn from_resolved(conn: &Connection, reference: ResolvedBlobRef) -> Result<Self> {
        if !blobs::blob_present(conn, &reference.hash, Some(reference.byte_len))? {
            return Err(Error::conflict("media source bytes unavailable locally"));
        }
        Ok(Self { reference })
    }

    pub(crate) fn encoded_chunks(self, db: Db) -> impl Stream<Item = Result<Bytes>> {
        self.chunks(db, true, None)
    }

    pub(super) fn raw_chunks(
        self,
        db: Db,
        source: BlobSource,
        principal: String,
    ) -> impl Stream<Item = Result<Bytes>> {
        self.chunks(db, false, Some(Arc::new((source, principal))))
    }

    fn chunks(
        self,
        db: Db,
        encode: bool,
        source: Option<Arc<(BlobSource, String)>>,
    ) -> impl Stream<Item = Result<Bytes>> {
        let hash = self.reference.hash;
        let len = self.reference.byte_len as usize;
        stream::try_unfold(
            (db, 0usize, source),
            move |(db, offset, source)| async move {
                if offset >= len {
                    return Ok(None);
                }
                let n = FRAME_BYTES.min(len - offset);
                let charge = n + if encode { n.div_ceil(3) * 4 } else { 0 };
                let budget = STREAM_BYTES
                    .acquire_many(charge as u32)
                    .await
                    .map_err(|_| Error::internal("media stream budget closed"))?;
                // Permits follow both the database job and the returned buffer, including cancellation and slow clients.
                let handle = source.clone();
                let frame = db
                    .call(move |s| {
                        if let Some(handle) = handle {
                            let r = blobs::resolve_source(&s.conn, &handle.0, &handle.1)?;
                            if r.hash != hash || r.byte_len != len as i64 {
                                return Err(Error::conflict("media source changed"));
                            }
                        }
                        Ok(Frame {
                            bytes: blobs::read_slice(&s.conn, &hash, offset, n)?,
                            _budget: budget,
                        })
                    })
                    .await?;
                let frame = if encode {
                    let encoder = ENCODERS
                        .acquire()
                        .await
                        .map_err(|_| Error::internal("media encoders closed"))?;
                    tokio::task::spawn_blocking(move || {
                        let _encoder = encoder;
                        Frame {
                            bytes: BASE64_STANDARD.encode(&frame.bytes).into(),
                            _budget: frame._budget,
                        }
                    })
                    .await
                    .map_err(|e| Error::internal(format!("media encoding failed: {e}")))?
                } else {
                    frame
                };
                Ok(Some((Bytes::from_owner(frame), (db, offset + n, source))))
            },
        )
    }
}

struct Frame {
    bytes: Bytes,
    _budget: SemaphorePermit<'static>,
}

impl AsRef<[u8]> for Frame {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
