use super::{Access, Fingerprint, Leaf, Scope, catalog_scopes, config_records, dialogue, metadata};
use crate::{
    Error, Result, blobs,
    cluster::{gov, identity::assert_membership_gen, ledger::McpChange, records},
    id::{EntryId, RevisionId},
    store::{Db, DbTx},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};

const DEPENDENCY_PENDING: &str = "record dependency pending";

impl Scope {
    pub(super) fn authorize(
        self,
        conn: &Connection,
        peer: &str,
        mgen: i64,
        ceiling: &gov::LocalCapCeiling,
        access: Access,
    ) -> Result<()> {
        assert_membership_gen(conn, mgen)?;
        let (local, remote) = catalog_scopes(conn, peer, ceiling)?;
        let allowed = match access {
            Access::Pull => self.permits(&local, &remote),
            Access::Serve => self.permits(&remote, &local),
        };
        if !allowed {
            return Err(Error::forbidden("record outside authorized data scope"));
        }
        Ok(())
    }
}

pub(super) fn fingerprint(
    conn: &Connection,
    scope: Scope,
    key: &Fingerprint,
) -> Result<Option<Fingerprint>> {
    Ok(conn
        .prepare_cached("SELECT state_hash FROM sync_digests WHERE scope=? AND path=?")?
        .query_row((scope.name(), key), |r| r.get(0))
        .optional()?)
}

fn excluded(conn: &Connection, scope: Scope, item_key: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT 1 FROM sync_excluded WHERE scope=? AND item_key=?")?
        .exists((scope.name(), item_key))?)
}

// Keep the checked source and digest together across any out-of-transaction content fetch.
pub(super) struct RecordPull {
    peer: String,
    mgen: i64,
    scope: Scope,
    leaf: Leaf,
    item_key: String,
    catalog_id: Option<Value>,
}

impl RecordPull {
    pub(super) async fn begin(
        db: &Db,
        peer: &str,
        mgen: i64,
        scope: Scope,
        leaf: Leaf,
        kind: &str,
        value: &Value,
    ) -> Result<Option<Self>> {
        let item_key = records::item_key(scope.name(), kind, value)?;
        let peer = peer.to_owned();
        let (key, hash) = leaf;
        let ready = db
            .call(move |s| {
                scope.authorize(&s.conn, &peer, mgen, &s.ceiling, Access::Pull)?;
                if excluded(&s.conn, scope, &item_key)?
                    || fingerprint(&s.conn, scope, &key)? == Some(hash)
                {
                    return Ok(None);
                }
                Ok(Some((peer, item_key)))
            })
            .await?;
        Ok(ready.map(|(peer, item_key)| Self {
            peer,
            mgen,
            scope,
            leaf,
            item_key,
            catalog_id: matches!(kind, "provider.upsert" | "model.upsert" | "mcp.upsert")
                .then(|| value["id"].clone()),
        }))
    }

    pub(super) async fn commit(self, db: &Db, change: Change) -> Result<Option<bool>> {
        let Self {
            peer,
            mgen,
            scope,
            leaf: (key, hash),
            item_key,
            catalog_id,
        } = self;
        db.call(move |s| {
            let mcp = match &change {
                Change::Config(config) => match config.as_ref() {
                    config_records::ConfigRecord::Mcp(m) => Some(m.id),
                    _ => None,
                },
                _ => None,
            };
            let changed = s.transaction(|tx| {
                scope.authorize(tx, &peer, mgen, tx.ceiling, Access::Pull)?;
                if excluded(tx, scope, &item_key)? {
                    return Ok(false);
                }
                let before = fingerprint(tx, scope, &key)?;
                if before == Some(hash) {
                    return Ok(false);
                }
                if !change.apply(tx, &peer, tx.ceiling)? {
                    return Err(Error::conflict(DEPENDENCY_PENDING));
                }
                records::flush(tx)?;
                let changed = before != fingerprint(tx, scope, &key)?;
                if changed {
                    match scope {
                        Scope::Workspace | Scope::Calls => tx.stage_graph(),
                        Scope::Catalog | Scope::Secrets => tx.stage_catalog(),
                    }
                }
                Ok(changed)
            });
            let changed = match changed {
                Err(e) if e.1 == DEPENDENCY_PENDING => return Ok(None),
                result => result?,
            };
            if changed {
                // A new reconciled digest always retires the entire server, unlike OAuth refresh.
                if let Some(id) = mcp {
                    s.publish_mcp_merge(
                        id,
                        Some(McpChange {
                            id,
                            cancel_login: true,
                            evict_pool: true,
                        }),
                    );
                }
                if let Some(id) = catalog_id {
                    s.publish_global("catalog.updated", json!({"op":"sync","id":id}));
                }
            }
            Ok(Some(changed))
        })
        .await
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Entry {
    id: EntryId,
    kind: String,
    parent_id: Option<EntryId>,
    name: String,
    place_ts: String,
    mime_type: String,
    meta_json: String,
    meta_ts: String,
    created_at: i64,
    updated_at: i64,
    deleted: i64,
    deleted_ts: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Revision {
    id: RevisionId,
    entry_id: EntryId,
    parent_ids_json: String,
    pub(super) blob_hash: Option<String>,
    byte_len: i64,
    mime_type: String,
    payload_json: String,
    author_principal: String,
    created_at: i64,
}
impl Revision {
    fn parents(&self) -> Result<Vec<RevisionId>> {
        let p: Vec<RevisionId> = serde_json::from_str(&self.parent_ids_json)
            .map_err(|_| Error::bad("invalid revision parents"))?;
        if p.len() > 64
            || p.contains(&self.id)
            || !(0..=blobs::MAX_BLOB_BYTES as i64).contains(&self.byte_len)
            || self.payload_json.len() > 65536
            || self.author_principal.len() > 1024
            || self.mime_type.len() > 255
            || p.windows(2).any(|pair| pair[0] >= pair[1])
            || serde_json::to_string(&p).map_err(|e| Error::bad(e.to_string()))?
                != self.parent_ids_json
        {
            return Err(Error::bad("invalid revision"));
        }
        Ok(p)
    }
}
pub(super) enum Change {
    Metadata(metadata::RowChange),
    Reference(metadata::Reference, blobs::PreparedBlob),
    Config(Box<config_records::ConfigRecord>),
    Branch(dialogue::BranchRecord),
    Head(dialogue::HeadChange, bool),
    Message(dialogue::MessageRecord, String),
    Inbox(dialogue::InboxRecord),
    Settled(crate::id::MessageId),
    Entry(Entry),
    Revision(Revision, Option<[u8; 32]>),
}
impl Change {
    fn apply(
        self,
        tx: &mut DbTx<'_>,
        writer: &str,
        ceiling: &gov::LocalCapCeiling,
    ) -> Result<bool> {
        match self {
            Self::Metadata(r) => return r.apply(tx, writer, ceiling),
            Self::Reference(r, b) => return r.apply(tx, b),
            Self::Config(c) => return c.apply(tx),
            Self::Branch(b) => return b.apply(tx),
            Self::Head(h, removed) => return h.apply(tx, removed),
            Self::Message(m, raw) => return m.apply(tx, raw, ceiling),
            Self::Inbox(i) => return i.apply(tx, writer, ceiling),
            Self::Settled(id) => {
                if !dialogue::requires_message(tx, id)? {
                    return Ok(false);
                }
                tx.execute("INSERT INTO turn_settled(message_id) VALUES(?) ON CONFLICT(message_id) DO NOTHING",[id])?;
            }
            Self::Entry(e) => {
                crate::vfs::validate_name(&e.name)?;
                if !matches!(e.kind.as_str(), "dir" | "file")
                    || e.meta_json.len() > 65536
                    || e.mime_type.len() > 255
                    || !matches!(e.deleted, 0 | 1)
                    || e.place_ts.is_empty()
                {
                    return Err(Error::bad("invalid entry metadata"));
                }
                for ts in [&e.place_ts, &e.meta_ts, &e.deleted_ts] {
                    tx.observe_hlc(ts)?;
                }
                // Directory placement already projects missing parents and cycles. Requiring
                // the current parent here would deadlock two concurrently moved directories.
                let kind: Option<String> = tx
                    .prepare_cached("SELECT kind FROM entries WHERE id=?")?
                    .query_row([e.id], |r| r.get(0))
                    .optional()?;
                if kind.is_some_and(|k| k != e.kind) {
                    return Err(Error::conflict("entry identity changed kind"));
                }
                tx.execute("INSERT INTO entries(id,kind,parent_id,name,place_ts,mime_type,meta_json,meta_ts,created_at,updated_at,deleted,deleted_ts) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12) ON CONFLICT(id) DO UPDATE SET parent_id=CASE WHEN excluded.place_ts>place_ts THEN excluded.parent_id ELSE parent_id END,name=CASE WHEN excluded.place_ts>place_ts THEN excluded.name ELSE name END,place_ts=max(place_ts,excluded.place_ts),mime_type=CASE WHEN excluded.meta_ts>meta_ts THEN excluded.mime_type ELSE mime_type END,meta_json=CASE WHEN excluded.meta_ts>meta_ts THEN excluded.meta_json ELSE meta_json END,meta_ts=max(meta_ts,excluded.meta_ts),updated_at=max(updated_at,excluded.updated_at),deleted=max(deleted,excluded.deleted),deleted_ts=max(deleted_ts,excluded.deleted_ts)",params![e.id,e.kind,e.parent_id,e.name,e.place_ts,e.mime_type,e.meta_json,e.meta_ts,e.created_at,e.updated_at,e.deleted,e.deleted_ts])?;
            }
            Self::Revision(r, hash) => {
                let parents = r.parents()?;
                let entry: Option<(String, String)> = tx
                    .prepare_cached("SELECT kind,name FROM entries WHERE id=?")?
                    .query_row([r.entry_id], |row| Ok((row.get(0)?, row.get(1)?)))
                    .optional()?;
                let Some((kind, name)) = entry else {
                    return Ok(false);
                };
                let mut parent_exists =
                    tx.prepare_cached("SELECT 1 FROM entry_revisions WHERE id=? AND entry_id=?")?;
                for parent in &parents {
                    if !parent_exists.exists((parent, r.entry_id))? {
                        return Ok(false);
                    }
                }
                drop(parent_exists);
                if (kind == "file") != hash.is_some() || kind == "dir" {
                    return Err(Error::bad("revision kind differs from entry"));
                }
                if tx
                    .prepare_cached("SELECT 1 FROM entry_revisions WHERE id=?")?
                    .exists([r.id])?
                {
                    let same=tx.prepare_cached("SELECT 1 FROM entry_revisions WHERE id=? AND entry_id=? AND parent_ids_json=? AND blob_hash IS ? AND byte_len=? AND mime_type=? AND payload_json=? AND author_principal=? AND created_at=?")?.exists(params![r.id,r.entry_id,r.parent_ids_json,hash,r.byte_len,r.mime_type,r.payload_json,r.author_principal,r.created_at])?;
                    if same {
                        return Ok(true);
                    }
                    return Err(Error::conflict("immutable revision ID is already bound"));
                }
                crate::vfs::RevisionRow {
                    id: r.id,
                    entry: r.entry_id,
                    parents: &parents,
                    hash: hash.as_ref(),
                    byte_len: r.byte_len,
                    mime: &r.mime_type,
                    payload: &r.payload_json,
                    author: &r.author_principal,
                    created_at: r.created_at,
                }
                .append(tx)?;
                if let Some(hash) = hash {
                    tx.execute("INSERT INTO pending_revision_bytes(revision_id,source_node_id,blob_hash,byte_len,mime_type,filename) VALUES(?,?,?,?,?,?)",params![r.id,writer,hash,r.byte_len,r.mime_type,name])?;
                    tx.staged.attachment_presence_changed = true;
                }
            }
        }
        Ok(true)
    }
}
