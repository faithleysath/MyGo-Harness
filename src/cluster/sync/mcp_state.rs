use crate::{
    Error, Result,
    cluster::{
        gov,
        identity::assert_membership_gen,
        ledger::{McpChange, McpServerWire, merge_mcp_server_wire},
    },
    id::McpServerId,
    store::{Db, Store},
};
use serde_json::json;

impl Db {
    pub(super) async fn check_oauth_peer(
        &self,
        peer: &str,
        mgen: i64,
        id: McpServerId,
    ) -> Result<()> {
        let peer = peer.to_owned();
        self.call(move |s| authorize_oauth_peer(&s.conn, &peer, mgen, id, &s.ceiling))
            .await
    }

    pub(super) async fn merge_oauth_mcp(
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
                authorize_oauth_peer(tx, &peer, mgen, server_id, tx.ceiling)?;
                merge_mcp_server_wire(tx, &wire)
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
    ceiling: &gov::LocalCapCeiling,
) -> Result<()> {
    assert_membership_gen(conn, mgen)?;
    let (local, remote) = catalog_scopes(conn, peer, ceiling)?;
    if !(local.secrets_read && local.secrets_write && remote.secrets_read && remote.secrets_write && conn.prepare_cached("SELECT 1 FROM sync_digests WHERE scope='secrets' AND item_key=json_array('mcp_servers',?1) AND EXISTS(SELECT 1 FROM mcp_servers WHERE id=?1 AND shared=1 AND deleted=0)")?.exists([id])?) {
        return Err(Error::forbidden("OAuth coordination outside shared secrets scope"));
    }
    Ok(())
}

pub(super) fn catalog_scopes(
    conn: &rusqlite::Connection,
    peer: &str,
    ceiling: &gov::LocalCapCeiling,
) -> Result<(gov::DataScopes, gov::DataScopes)> {
    let local = gov::self_effective_acl(conn, ceiling)?.data;
    let remote = gov::active_peer(conn, peer)?.acl.data;
    Ok((local, remote))
}
