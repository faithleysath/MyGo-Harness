pub mod blob_state;
pub mod config_records;
pub mod dialogue;
pub mod index;
mod mcp_state;
pub mod metadata;
pub mod reconcile;

use crate::{Result, store::Db};
use mygo_types::id::BranchId;
// The SQLite job and the data frame must agree on a bounded read size.
pub const MAX_CHUNK_BYTES: usize = 2 * 1024 * 1024;

impl Db {
    pub async fn check_sync_peer(&self, peer: &str, mgen: i64) -> Result<()> {
        self.check_control_peer(mgen, peer.to_owned()).await
    }
    pub async fn require_sync_branch(&self, bid: BranchId) -> Result<()> {
        self.call(move |s| {
            s.conn
                .prepare_cached("SELECT 1 FROM branches WHERE id=?1 AND deleted=0")?
                .query_row([bid], |_| Ok(()))?;
            Ok(())
        })
        .await
    }
}
