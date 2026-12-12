use crate::{Error, Result, blobs, id::PlanId, principal::BlobOwnerKind, store::Db};
use axum::body::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use mygo_model::wire::{MediaRef, Wire};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Instant,
};

pub(crate) struct RequestBodyStats {
    pub request_bytes: AtomicU64,
    pub request_media_bytes: AtomicU64,
    pub body_done_ms: AtomicU64,
    pub streamed: AtomicBool,
}
impl RequestBodyStats {
    pub const UNSET_MS: u64 = u64::MAX;
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            request_bytes: AtomicU64::new(0),
            request_media_bytes: AtomicU64::new(0),
            body_done_ms: AtomicU64::new(Self::UNSET_MS),
            streamed: AtomicBool::new(true),
        })
    }
}
struct Literal {
    wire: Arc<Wire>,
    idx: usize,
}
impl AsRef<[u8]> for Literal {
    fn as_ref(&self) -> &[u8] {
        self.wire.segments[self.idx].wire.as_bytes()
    }
}

pub(crate) fn replay(
    db: Db,
    pid: PlanId,
    wire: Arc<Wire>,
    stats: Arc<RequestBodyStats>,
) -> Result<reqwest::Body> {
    wire.validate()?;
    use futures_util::stream;
    let origin = Instant::now();
    enum Frame {
        Text(Bytes),
        Media(usize),
    }
    let mut frames = Vec::new();
    for (idx, s) in wire.segments.iter().enumerate() {
        let bytes = Bytes::from_owner(Literal {
            wire: wire.clone(),
            idx,
        });
        let mut at = 0;
        for insert in &s.insertions {
            if insert.offset > at {
                frames.push(Frame::Text(bytes.slice(at..insert.offset)));
            }
            frames.push(Frame::Media(insert.media));
            at = insert.offset;
        }
        if at < bytes.len() {
            frames.push(Frame::Text(bytes.slice(at..)));
        }
    }
    let done = stats.clone();
    let frame_stream = stream::iter(frames)
        .then(move |f| {
            let db = db.clone();
            let wire = wire.clone();
            let stats = stats.clone();
            async move {
                match f {
                    Frame::Text(text) => Ok::<_, Error>(futures_util::future::Either::Left(
                        stream::once(async move {
                            stats
                                .request_bytes
                                .fetch_add(text.len() as u64, Ordering::Relaxed);
                            Ok::<_, Error>(text)
                        }),
                    )),
                    Frame::Media(idx) => {
                        let blob = db
                            .call(move |s| {
                                let r = blobs::lookup_ref(
                                    &s.conn,
                                    BlobOwnerKind::Plan,
                                    pid.as_str(),
                                    &format!("media:{idx}"),
                                )?
                                .ok_or_else(|| Error::conflict("frozen plan media root missing"))?;
                                if MediaRef::from(&r) != wire.media[idx] {
                                    return Err(Error::conflict("frozen plan media root changed"));
                                }
                                crate::media::MediaBlob::from_resolved(&s.conn, r)
                            })
                            .await?;
                        Ok(futures_util::future::Either::Right(
                            blob.encoded_chunks(db).inspect_ok(move |b| {
                                stats
                                    .request_bytes
                                    .fetch_add(b.len() as u64, Ordering::Relaxed);
                                stats
                                    .request_media_bytes
                                    .fetch_add(b.len() as u64, Ordering::Relaxed);
                            }),
                        ))
                    }
                }
            }
        })
        .try_flatten();
    Ok(reqwest::Body::wrap_stream(frame_stream.chain(
        stream::once(async move {
            done.body_done_ms
                .store(origin.elapsed().as_millis() as u64, Ordering::Relaxed);
            Ok(Bytes::new())
        }),
    )))
}
