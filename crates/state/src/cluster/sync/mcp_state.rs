use crate::{
    Error, Result,
    cluster::{
        gov,
        ledger::{McpChange, McpServerWire, merge_mcp_server_wire},
    },
    store::{Db, Store},
};
use mygo_types::id::McpServerId;
use serde_json::json;

impl Db {
    pub async fn check_oauth_peer(&self, peer: &str, mgen: i64, id: McpServerId) -> Result<()> {
        let peer = peer.to_owned();
        self.call(move |s| authorize_oauth_peer(&s.conn, &peer, mgen, id))
            .await
    }

    pub async fn reserve_mcp_grant(
        &self,
        peer: String,
        mgen: i64,
        id: McpServerId,
        stamp: [u8; 32],
    ) -> Result<Option<tokio::sync::OwnedMutexGuard<()>>> {
        self.call(move |s| {
            gov::authorize(&s.conn, &peer, mgen)?;
            crate::store::mcp::oauth::reserve_grant(&s.conn, &mut s.runtime.mcp, id, stamp)
        })
        .await
    }

    pub async fn merge_oauth_mcp(
        &self,
        peer: &str,
        mgen: i64,
        server_id: McpServerId,
        wire: McpServerWire,
    ) -> Result<bool> {
        if wire.id != server_id {
            return Err(Error::bad("OAuth server identity mismatch"));
        }
        let peer = peer.to_owned();
        self.call(move |s| {
            // The coordinator controls peer fanout. Presence and local invalidation still follow commit.
            let (changed, invalidation) = s.transaction_silent(|tx| {
                authorize_oauth_peer(tx, &peer, mgen, server_id)?;
                merge_mcp_server_wire(tx, wire)
            })?;
            if changed {
                s.publish_mcp_merge(server_id, invalidation);
            }
            Ok(changed)
        })
        .await
    }
}

impl Store {
    pub(super) fn publish_mcp_merge(&mut self, id: McpServerId, invalidation: Option<McpChange>) {
        if let Some(change) = invalidation {
            self.runtime.mcp.apply_sync_change(change);
        }
        self.publish_global("mcp.updated", json!({"id": id}));
    }
}

fn authorize_oauth_peer(
    conn: &rusqlite::Connection,
    peer: &str,
    mgen: i64,
    id: McpServerId,
) -> Result<()> {
    gov::authorize(conn, peer, mgen)?;
    if !conn.prepare_cached("SELECT 1 FROM sync_digests WHERE item_key=json_array('mcp_servers',?1) AND EXISTS(SELECT 1 FROM mcp_servers WHERE id=?1 AND shared=1 AND deleted=0)")?.exists([id])?
    {
        return Err(Error::forbidden("OAuth server unavailable"));
    }
    Ok(())
}
