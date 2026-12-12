use super::Db;
use crate::{Result, blobs};

impl Db {
    pub async fn reap_batch(
        &self,
        cutoff: i64,
        cursor: (i64, i64),
    ) -> Result<(bool, Option<(i64, i64)>)> {
        self.write(
            move |tx| {
                let expired_plans = crate::plans::expire_staged(tx, mygo_base::utc::now_ms(), 8)?;
                let (removed, next) = blobs::gc_batch(tx, cutoff, cursor, 64)?;
                let receipts = crate::vfs::reap_receipts(tx, mygo_base::utc::now_ms())?;
                Ok((expired_plans == 8 || removed >= 64 || receipts == 64, next))
            },
            |_, result| Ok(result),
        )
        .await
    }
}
