use crate::{Error, Result};
use axum::body::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use mygo_state::{
    plans::ReplayFrame as Frame,
    store::{Db, RunInput},
};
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

pub(crate) fn replay(
    db: Db,
    input: &RunInput,
    stats: Arc<RequestBodyStats>,
) -> Result<reqwest::Body> {
    use futures_util::stream;
    let replay = input.replay()?;
    let origin = Instant::now();
    let frames = replay.frames();
    let done = stats.clone();
    let frame_stream = stream::iter(frames)
        .then(move |f| {
            let db = db.clone();
            let replay = replay.clone();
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
                        let blob = replay.media(&db, idx).await?;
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
