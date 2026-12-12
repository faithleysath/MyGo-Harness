use super::reader::{Frame, MediaBlob};
use crate::{Error, Result, store::Db};
use axum::body::Bytes;
use base64::prelude::{BASE64_STANDARD, Engine as _};
use futures_util::{Stream, stream};
use tokio::sync::Semaphore;

// Keep each interior base64 frame divisible by three so concatenation never adds interior padding.
const FRAME_BYTES: usize = 192 * 1024;
static STREAM_BYTES: Semaphore = Semaphore::const_new(16 * 1024 * 1024);
static ENCODERS: Semaphore = Semaphore::const_new(4);

impl MediaBlob {
    pub(crate) fn encoded_chunks(self, db: Db) -> impl Stream<Item = Result<Bytes>> {
        self.chunks(db, true)
    }

    pub(super) fn raw_chunks(self, db: Db) -> impl Stream<Item = Result<Bytes>> {
        self.chunks(db, false)
    }

    fn chunks(self, db: Db, encode: bool) -> impl Stream<Item = Result<Bytes>> {
        let len = self.reference().byte_len as usize;
        stream::try_unfold((db, 0usize, self), move |(db, offset, blob)| async move {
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
            let frame = blob.read_frame(&db, offset, n, budget).await?;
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
            Ok(Some((Bytes::from_owner(frame), (db, offset + n, blob))))
        })
    }
}
