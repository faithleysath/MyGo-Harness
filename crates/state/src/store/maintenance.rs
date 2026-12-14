use super::Db;
use crate::{Result, blobs};

impl Db {
    pub async fn wait_for_reap(&self) {
        loop {
            let deadline = self
                .call(|s| {
                    if super::retirement::pending(&s.conn)? {
                        return Ok(Some(0));
                    }
                    Ok(s.conn
                        .prepare_cached("SELECT min(expires_at) FROM blob_staging")?
                        .query_row([], |r| r.get::<_, Option<i64>>(0))?)
                })
                .await;
            let millis = match deadline {
                Ok(Some(at)) => at
                    .saturating_sub(mygo_base::utc::now_ms())
                    .clamp(0, 3600000),
                Ok(None) => 3600000,
                Err(_) => 60000,
            };
            tokio::select! {
                _=tokio::time::sleep(std::time::Duration::from_millis(millis as u64))=>return,
                _=self.retirement_ready.notified()=>()
            }
        }
    }

    pub async fn reap_batch(
        &self,
        cutoff: i64,
        cursor: (i64, i64),
    ) -> Result<(bool, Option<(i64, i64)>)> {
        self.write(
            move |tx| {
                let more = super::retirement::drain(tx)?;
                let (removed, next) = blobs::gc_batch(tx, cutoff, cursor, 64)?;
                let receipts = crate::vfs::reap_receipts(tx, mygo_base::utc::now_ms())?;
                Ok((more || removed >= 64 || receipts == 64, next))
            },
            |_, result| Ok(result),
        )
        .await
    }
}
