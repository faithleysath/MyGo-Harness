use crate::{blobs, media::UPLOAD_TTL_MS, store::Db};
use std::time::Duration;
pub async fn reap_orphan_blobs(db: Db, stopping: tokio_util::sync::CancellationToken) {
    let mut cursor = (i64::MIN, i64::MIN);
    let mut delay = Duration::ZERO;
    loop {
        tokio::select! {
            biased;
            _ = stopping.cancelled() => return,
            _ = tokio::time::sleep(delay) => (),
        }
        let cutoff = crate::utc::now_ms() - UPLOAD_TTL_MS;
        for _ in 0..16 {
            if stopping.is_cancelled() {
                return;
            }
            match db
                .write(
                    move |tx| {
                        let expired_plans =
                            crate::plans::expire_staged(tx, crate::utc::now_ms(), 8)?;
                        let (removed, next) = blobs::gc_batch(tx, cutoff, cursor, 64)?;
                        let receipts = crate::vfs::reap_receipts(tx, crate::utc::now_ms())?;
                        Ok((expired_plans == 8 || removed >= 64 || receipts == 64, next))
                    },
                    |_, result| Ok(result),
                )
                .await
            {
                Ok((_, Some(next))) => {
                    cursor = next;
                    delay = Duration::from_secs(1);
                }
                Ok((true, None)) => {
                    cursor = (i64::MIN, i64::MIN);
                    delay = Duration::from_secs(1);
                }
                Ok((false, None)) => {
                    cursor = (i64::MIN, i64::MIN);
                    delay = Duration::from_secs(3600);
                    break;
                }
                Err(e) => {
                    tracing::warn!(error=%e,"blob garbage collection failed");
                    delay = Duration::from_secs(60);
                    break;
                }
            }
            tokio::task::yield_now().await;
        }
    }
}
