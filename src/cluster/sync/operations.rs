use super::*;
mod epochs;
mod recovery;
use crate::{
    blobs,
    cluster::gov::DataScopes,
    id::{EntryId, RevisionId},
    store::DbTx,
};
pub(super) use epochs::EpochManifest;
use rusqlite::Connection;
use serde_json::Value;

const PAGE_ROWS: usize = 64;
const PAGE_BYTES: usize = 2 * 1024 * 1024;
const STAGED_ROWS: i64 = 4096;
const STAGED_BYTES: i64 = 16 * 1024 * 1024;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(super) enum Scope {
    Workspace,
    Catalog,
    Secrets,
    Calls,
}
impl Scope {
    fn name(self) -> &'static str {
        match self {
            Self::Workspace => "workspace",
            Self::Catalog => "catalog",
            Self::Secrets => "secrets",
            Self::Calls => "calls",
        }
    }
    fn can_read(self, d: &DataScopes) -> bool {
        match self {
            Self::Workspace | Self::Calls => d.sessions_read,
            Self::Catalog => d.catalog_read,
            Self::Secrets => d.secrets_read,
        }
    }
    fn can_write(self, d: &DataScopes) -> bool {
        match self {
            Self::Workspace | Self::Calls => d.sessions_write,
            Self::Catalog => d.catalog_write,
            Self::Secrets => d.secrets_write,
        }
    }
    fn epoch(self, conn: &Connection) -> Result<i64> {
        Ok(conn
            .prepare_cached("SELECT coalesce(max(epoch),1) FROM sync_epochs WHERE scope=?1")?
            .query_row([self.name()], |r| r.get(0))?)
    }
    fn watermark(self, conn: &Connection, epoch: i64, writer: &str) -> Result<i64> {
        Ok(conn
            .prepare_cached(
                "SELECT applied_seq FROM sync_watermarks WHERE scope=? AND epoch=? AND writer_id=?",
            )?
            .query_row(params![self.name(), epoch, writer], |r| r.get(0))
            .optional()?
            .unwrap_or(0))
    }
    fn accepts(self, kind: &str) -> bool {
        match self {
            Self::Workspace => matches!(
                kind,
                "entry.upsert"
                    | "entry.revision"
                    | "placement.upsert"
                    | "link.upsert"
                    | "comment.upsert"
                    | "branch.upsert"
                    | "message.append"
                    | "branch.head_set"
                    | "turn.settled"
                    | "blob.ref"
                    | "plan.upsert"
                    | "snapshot.create"
                    | "inbox.upsert"
                    | "inbox.consume"
                    | "inbox.withdraw"
                    | "subscription.upsert"
                    | "baseline.import"
            ),
            Self::Catalog => matches!(
                kind,
                "provider.upsert"
                    | "model.upsert"
                    | "ext.upsert"
                    | "ext.file"
                    | "ext.kv"
                    | "baseline.import"
            ),
            Self::Secrets => matches!(
                kind,
                "provider.upsert" | "mcp.upsert" | "mcp.oauth" | "ext.upsert" | "baseline.import"
            ),
            Self::Calls => matches!(kind, "run.receipt" | "baseline.import"),
        }
    }
}
#[derive(Serialize, Deserialize)]
pub(super) struct Operation {
    seq: i64,
    id: String,
    kind: String,
    payload: String,
}
impl Operation {
    fn row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            seq: r.get(0)?,
            id: r.get(1)?,
            kind: r.get(2)?,
            payload: r.get(3)?,
        })
    }
    fn bytes(&self) -> usize {
        self.id.len() + self.kind.len() + self.payload.len()
    }
}

impl SyncEngine {
    pub(super) async fn journal_status(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
    ) -> Result<RpcResp> {
        let peer = peer.to_owned();
        let ceiling = self.net.local_cap_ceiling().clone();
        self.db.call(move |s|{
            assert_membership_gen(&s.conn,mgen)?;
            let (local,remote)=catalog_scopes(&s.conn,&peer,&ceiling)?;
            if !scope.can_read(&local) || !scope.can_read(&remote) {return Err(Error::forbidden("journal status outside data scope"));}
            let epoch=scope.epoch(&s.conn)?;
            let tip=scope.watermark(&s.conn,epoch,&s.local_node_id)?;
            let applied=scope.watermark(&s.conn,epoch,&peer)?;
            let baseline=s.conn.prepare_cached("SELECT e.snapshot_blob_hash FROM sync_epochs e JOIN blobs b ON b.content_hash=e.snapshot_blob_hash WHERE scope=? AND epoch=? AND b.byte_len>2")?.query_row((scope.name(),epoch),|r|r.get(0)).optional()?;
            Ok(RpcResp::JournalStatus{epoch,tip,applied,baseline})
        }).await
    }
    pub(super) async fn check_peer_journals(&self, peer: &str, mgen: i64) -> Result<()> {
        let (local, remote) = self.load_peer_sync_scopes(peer, mgen).await?;
        for scope in [
            Scope::Workspace,
            Scope::Catalog,
            Scope::Secrets,
            Scope::Calls,
        ] {
            if !scope.can_read(&local) || !scope.can_read(&remote) {
                continue;
            }
            let (
                RpcResp::JournalStatus {
                    epoch,
                    tip,
                    applied,
                    baseline,
                },
                body,
            ) = self
                .rpc(
                    peer,
                    mgen,
                    &RpcReq::JournalStatus { scope },
                    RPC_TIMEOUT_SHORT,
                )
                .await?
            else {
                return Err(Error::bad("expected scoped journal status"));
            };
            let RpcResp::JournalStatus {
                epoch: ours,
                tip: our_tip,
                applied: our_applied,
                baseline: our_base,
            } = self.journal_status(peer, mgen, scope).await?
            else {
                unreachable!()
            };
            if !body.is_empty() || tip < 0 || applied < 0 {
                return Err(Error::bad("invalid journal status"));
            }
            if epoch != ours
                || baseline != our_base
                || scope.can_write(&remote) && our_applied != tip
                || scope.can_write(&local) && applied != our_tip
            {
                return Err(Error::conflict(format!(
                    "{} replication has pending operations or a different baseline",
                    scope.name()
                )));
            }
        }
        Ok(())
    }
    pub(super) async fn serve_ops(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        epoch: i64,
        after: i64,
    ) -> Result<Vec<Operation>> {
        if after < 0 {
            return Err(Error::bad("invalid replication cursor"));
        }
        let peer = peer.to_owned();
        let ceiling = self.net.local_cap_ceiling().clone();
        self.db.call(move|s|{
            assert_membership_gen(&s.conn,mgen)?;
            let (local,remote)=catalog_scopes(&s.conn,&peer,&ceiling)?;
            if !scope.can_read(&remote) || !scope.can_write(&local) || !scope.can_read(&local) {return Err(Error::forbidden("operation scope unavailable"));}
            if scope.epoch(&s.conn)?!=epoch {return Err(Error::conflict("different replication epoch"));}
            let mut stmt=s.conn.prepare_cached("SELECT seq,op_id,op_type,payload_json,length(CAST(payload_json AS BLOB)) FROM ops WHERE scope=?1 AND epoch=?2 AND writer_id=?3 AND seq>?4 ORDER BY seq LIMIT ?5")?;
            let mut rows=stmt.query(params![scope.name(),epoch,s.local_node_id,after,PAGE_ROWS as i64])?;
            let mut page=Vec::new();let mut bytes=0;
            while let Some(row)=rows.next()? {
                let len:usize=row.get::<_,i64>(4)?.try_into().map_err(|_|Error::bad("invalid op length"))?;
                if len>PAGE_BYTES {return Err(Error::conflict("operation exceeds transfer budget"));}
                if !page.is_empty() && bytes+len+128>PAGE_BYTES {break;}
                let op=Operation::row(row)?;bytes+=op.bytes()+32;page.push(op);
            }
            Ok(page)
        }).await
    }

    pub(super) async fn pull_ops(&self, peer: &str, mgen: i64) -> Result<(usize, bool)> {
        let mut error = None;
        let mut updated = 0;
        let mut workspace = false;
        let (local, remote) = self.load_peer_sync_scopes(peer, mgen).await?;
        for scope in [
            Scope::Catalog,
            Scope::Secrets,
            Scope::Workspace,
            Scope::Calls,
        ] {
            if !scope.can_read(&local) || !scope.can_write(&remote) || !scope.can_read(&remote) {
                continue;
            }
            match self.pull_scope(peer, mgen, scope).await {
                Ok(n) if matches!(scope, Scope::Workspace) => workspace = n > 0,
                Ok(n) if matches!(scope, Scope::Catalog | Scope::Secrets) => updated += n,
                Ok(_) => (),
                Err(e) => {
                    error.get_or_insert(e);
                }
            }
        }
        if let Some(err) = error {
            return Err(err);
        }
        Ok((updated, workspace))
    }

    async fn pull_scope(&self, peer: &str, mgen: i64, scope: Scope) -> Result<usize> {
        let mut applied = 0;
        self.receive_baseline(peer, mgen, scope).await?;
        let writer = peer.to_owned();
        let (epoch, mut after) = self
            .db
            .call(move |s| {
                let epoch = scope.epoch(&s.conn)?;
                Ok((epoch, scope.watermark(&s.conn, epoch, &writer)?))
            })
            .await?;
        for _ in 0..64 {
            let (resp, body) = self
                .rpc(
                    peer,
                    mgen,
                    &RpcReq::ReadOps {
                        scope,
                        epoch,
                        after,
                    },
                    RPC_TIMEOUT_DATA,
                )
                .await?;
            let RpcResp::Operations(page) = resp else {
                return Err(Error::bad("unexpected operations response"));
            };
            if !body.is_empty()
                || page.len() > PAGE_ROWS
                || page.iter().map(Operation::bytes).sum::<usize>() > PAGE_BYTES + 128
            {
                return Err(Error::bad("invalid operation page"));
            }
            if page.is_empty() {
                break;
            }
            let writer = peer.to_owned();
            let ceiling = self.net.local_cap_ceiling().clone();
            let rejected = self
                .db
                .call(move |s| {
                    assert_membership_gen(&s.conn, mgen)?;
                    let (local, remote) = catalog_scopes(&s.conn, &writer, &ceiling)?;
                    if !scope.can_read(&local)
                        || !scope.can_write(&remote)
                        || scope.epoch(&s.conn)? != epoch
                    {
                        return Err(Error::forbidden("operation permissions or epoch changed"));
                    }
                    s.transaction_silent(|tx| stage(tx, scope, epoch, &writer, page))
                })
                .await?;
            let start = after;
            for _ in 0..PAGE_ROWS {
                let writer = peer.to_owned();
                let next=self.db.call(move|s|{let pos=scope.watermark(&s.conn,epoch,&writer)?;
                        Ok(s.conn.prepare_cached("SELECT seq,op_id,op_type,payload_json FROM op_staging WHERE scope=? AND epoch=? AND writer_id=? AND seq=?")?.query_row(params![scope.name(),epoch,writer,pos.checked_add(1).ok_or_else(||Error::conflict("sequence exhausted"))?],Operation::row).optional()?)
                    }).await?;
                let Some(op) = next else {
                    break;
                };
                let seq = op.seq;
                if !self.apply_operation(peer, mgen, scope, epoch, op).await? {
                    break;
                }
                after = seq;
                applied += 1;
            }
            if let Some(err) = rejected {
                return Err(err);
            }
            if start == after {
                break;
            }
        }
        Ok(applied)
    }
    #[allow(
        clippy::too_many_arguments,
        reason = "baseline rows and live operations share decoding and authorization"
    )]
    async fn prepare_change(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        kind: &str,
        value: Value,
        frozen_body: Option<String>,
        snapshot: bool,
    ) -> Result<Option<Change>> {
        let change = match (scope, kind) {
            (Scope::Catalog | Scope::Secrets, _) => {
                let Some(config) =
                    config_records::ConfigRecord::decode(self, peer, mgen, scope, kind, value)
                        .await?
                else {
                    return Ok(None);
                };
                Change::Config(Box::new(config))
            }
            (Scope::Workspace, "branch.upsert") => Change::Branch(decode(value)?),
            (Scope::Workspace, "branch.head_set") => Change::Head(decode(value)?),
            (Scope::Workspace, "message.append") => {
                let m = decode(value)?;
                let raw = match frozen_body {
                    Some(raw) => raw,
                    None => self.fetch_message(peer, mgen, &m).await?,
                };
                Change::Message(m, raw)
            }
            (Scope::Workspace, "inbox.upsert") => Change::Inbox(decode(value)?),
            (Scope::Workspace, "turn.settled") => {
                Change::Settled(decode(value["message_id"].clone())?)
            }
            (Scope::Workspace, "inbox.consume" | "inbox.withdraw") => Change::Consume {
                bid: decode(value["branch_id"].clone())?,
                id: decode(value["id"].clone())?,
                message: decode(value["message_id"].clone())?,
            },
            (Scope::Workspace, "entry.upsert") => Change::Entry(
                serde_json::from_value(value).map_err(|_| Error::bad("invalid entry operation"))?,
            ),
            (Scope::Workspace, "entry.revision") => {
                let r: Revision = serde_json::from_value(value)
                    .map_err(|_| Error::bad("invalid revision operation"))?;
                let parents = r.parents()?;
                let id = r.entry_id;
                if !snapshot {
                    let ready = self
                        .db
                        .call(move |s| {
                            if !s
                                .conn
                                .prepare_cached("SELECT 1 FROM entries WHERE id=?")?
                                .exists([id])?
                            {
                                return Ok(false);
                            }
                            let mut check = s.conn.prepare_cached(
                                "SELECT 1 FROM entry_revisions WHERE id=? AND entry_id=?",
                            )?;
                            for p in parents {
                                if !check.exists((p, id))? {
                                    return Ok(false);
                                }
                            }
                            Ok(true)
                        })
                        .await?;
                    if !ready {
                        return Ok(None);
                    }
                }
                let hash = r
                    .blob_hash
                    .as_deref()
                    .map(blobs::hex_decode_32)
                    .transpose()?;
                Change::Revision(r, hash)
            }
            (Scope::Workspace, "blob.ref") => {
                let r: metadata::Reference = decode(value)?;
                let (r, b) = r.prepare(self, peer, mgen).await?;
                Change::Reference(r, b)
            }
            _ => {
                let Some(row) = metadata::RowChange::decode(kind, value, scope)? else {
                    return Ok(None);
                };
                Change::Metadata(row)
            }
        };
        Ok(Some(change))
    }
    async fn apply_operation(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        epoch: i64,
        op: Operation,
    ) -> Result<bool> {
        let value: Value =
            serde_json::from_str(&op.payload).map_err(|_| Error::bad("invalid operation JSON"))?;
        let config_event = match op.kind.as_str() {
            "ext.upsert" => Some(("extension.updated", value["id"].clone())),
            "ext.file" | "ext.kv" => Some(("extension.updated", value["ext_id"].clone())),
            "provider.upsert" | "model.upsert" | "mcp.upsert" => {
                Some(("catalog.updated", value["id"].clone()))
            }
            _ => None,
        };
        let change = if op.kind == "baseline.import" {
            let hash =
                blobs::hex_decode_32(value["snapshot_blob_hash"].as_str().unwrap_or_default())?;
            let size = value["byte_len"]
                .as_i64()
                .ok_or_else(|| Error::bad("missing import length"))?;
            if value["writer_id"] != peer {
                return Err(Error::forbidden("wrong import writer"));
            }
            let (_, changes) = self
                .prepare_baseline(peer, mgen, scope, (hash, size), true, false)
                .await?;
            Change::Batch(changes)
        } else {
            let Some(c) = self
                .prepare_change(peer, mgen, scope, &op.kind, value, None, false)
                .await?
            else {
                return Ok(false);
            };
            c
        };
        let writer = peer.to_owned();
        let ceiling = self.net.local_cap_ceiling().clone();
        self.db.call(move |s| {
            assert_membership_gen(&s.conn, mgen)?;
            let (local, remote) = catalog_scopes(&s.conn, &writer, &ceiling)?;
            if !scope.can_read(&local) || !scope.can_write(&remote) || scope.epoch(&s.conn)? != epoch {
                return Err(Error::forbidden("replication authorization changed"));
            }
            let mcp_change = if let Change::Config(config) = &change && let config_records::ConfigRecord::Mcp(m) = config.as_ref() {
                Some(crate::cluster::ledger::McpChange {id: m.id, cancel_login: true, evict_pool: true})
            } else { None };
            let (applied, fresh) = s.transaction_silent(|tx| {
                let at = scope.watermark(tx, epoch, &writer)?;
                if at >= op.seq {return Ok((true, false));}
                if at.checked_add(1) != Some(op.seq) {return Ok((false, false));}
                if tx.prepare_cached("SELECT 1 FROM epoch_barriers WHERE scope=?")?.exists([scope.name()])? {
                    return Err(Error::conflict("epoch barrier pending"));
                }
                if !change.apply(tx, &writer, &ceiling)? {return Ok((false, false));}
                tx.execute("INSERT INTO ops(scope,epoch,writer_id,seq,op_id,op_type,payload_json,created_at)
                            VALUES(?,?,?,?,?,?,?,?)",
                    params![scope.name(),epoch,writer,op.seq,op.id,op.kind,op.payload,crate::utc::now_ms()])?;
                let cursor = params![scope.name(), epoch, writer, op.seq];
                tx.execute("INSERT INTO sync_watermarks(scope,epoch,writer_id,applied_seq) VALUES(?,?,?,?)
                            ON CONFLICT(scope,epoch,writer_id) DO UPDATE SET applied_seq=excluded.applied_seq",cursor)?;
                tx.execute("DELETE FROM op_staging WHERE scope=? AND epoch=? AND writer_id=? AND seq=?",cursor)?;
                Ok((true, true))
            })?;
            if fresh {
                if let Some(c) = mcp_change {s.mcp.apply_sync_change(c);s.publish_global("mcp.updated", json!({"id":c.id}));}
                if let Some((name, id)) = config_event {
                    s.publish_global(name, json!({"op":"sync","id":id}));
                }
            }
            Ok(applied)
        }).await
    }
}

fn decode<T: DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value)
        .map_err(|e| Error::bad(format!("invalid replication record: {e}")))
}

fn stage(
    tx: &mut DbTx<'_>,
    scope: Scope,
    epoch: i64,
    writer: &str,
    page: Vec<Operation>,
) -> Result<Option<Error>> {
    let (mut count,mut bytes):(i64,i64)=tx.prepare_cached("SELECT count(*),coalesce(sum(length(CAST(payload_json AS BLOB))+length(op_type)+length(op_id)),0) FROM op_staging WHERE scope=?")?.query_row([scope.name()],|r|Ok((r.get(0)?,r.get(1)?)))?;
    let at = scope.watermark(tx, epoch, writer)?;
    for op in page {
        if op.seq <= 0
            || op.seq > at.saturating_add(STAGED_ROWS)
            || op.id.len() != 32
            || !op.id.bytes().all(|b| b.is_ascii_hexdigit())
            || !scope.accepts(&op.kind)
            || op.bytes() > PAGE_BYTES
            || !serde_json::from_str::<&serde_json::value::RawValue>(&op.payload)
                .is_ok_and(|v| v.get().starts_with('{'))
        {
            return Ok(Some(Error::bad("invalid operation envelope")));
        }
        let existing:Option<bool>=if op.seq<=at {tx.prepare_cached("SELECT op_id=?5 AND op_type=?6 AND payload_json=?7 FROM ops WHERE scope=?1 AND epoch=?2 AND writer_id=?3 AND seq=?4")?}else{tx.prepare_cached("SELECT op_id=?5 AND op_type=?6 AND payload_json=?7 FROM op_staging WHERE scope=?1 AND epoch=?2 AND writer_id=?3 AND seq=?4")?}.query_row(params![scope.name(),epoch,writer,op.seq,op.id,op.kind,op.payload],|r|r.get(0)).optional()?;
        match existing {
            Some(true) => continue,
            Some(false) => return Ok(Some(Error::conflict("writer equivocated at this sequence"))),
            None if op.seq <= at => {
                return Ok(Some(Error::conflict("missing committed operation")));
            }
            None => {}
        }
        count += 1;
        bytes += op.bytes() as i64;
        if count > STAGED_ROWS || bytes > STAGED_BYTES {
            return Ok(Some(Error::conflict(
                "operation staging capacity exhausted",
            )));
        }
        tx.prepare_cached("INSERT INTO op_staging(scope,epoch,writer_id,seq,op_id,op_type,payload_json,received_at) VALUES(?,?,?,?,?,?,?,?)")?.execute(params![scope.name(),epoch,writer,op.seq,op.id,op.kind,op.payload,crate::utc::now_ms()])?;
    }
    Ok(None)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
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
struct Revision {
    id: RevisionId,
    entry_id: EntryId,
    parent_ids_json: String,
    blob_hash: Option<String>,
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
            || p.iter().collect::<HashSet<_>>().len() != p.len()
        {
            return Err(Error::bad("invalid revision"));
        }
        Ok(p)
    }
}
enum Change {
    Batch(Vec<Change>),
    CertifiedMetadata(metadata::RowChange),
    Metadata(metadata::RowChange),
    Reference(metadata::Reference, blobs::PreparedBlob),
    Config(Box<config_records::ConfigRecord>),
    Branch(dialogue::BranchRecord),
    Head(dialogue::HeadChange),
    Message(dialogue::MessageRecord, String),
    Inbox(dialogue::InboxRecord),
    Settled(crate::id::MessageId),
    Consume {
        bid: BranchId,
        id: crate::id::InboxId,
        message: Option<crate::id::MessageId>,
    },
    BaselineEntry(Entry),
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
        let baseline_entry = matches!(self, Self::BaselineEntry(_));
        match self {
            Self::Batch(changes) => {
                for c in changes {
                    if !c.apply(tx, writer, ceiling)? {
                        return Err(Error::conflict("baseline dependency missing"));
                    }
                }
            }
            Self::Metadata(r) => return r.apply(tx, writer, false),
            Self::CertifiedMetadata(r) => return r.apply(tx, writer, true),
            Self::Reference(r, b) => return r.apply(tx, b),
            Self::Config(c) => return c.apply(tx),
            Self::Branch(b) => return b.apply(tx),
            Self::Head(h) => return h.apply(tx),
            Self::Message(m, raw) => return m.apply(tx, writer, raw),
            Self::Inbox(i) => return i.apply(tx, writer, ceiling),
            Self::Settled(id) => {
                if !dialogue::requires_message(tx, id)? {
                    return Ok(false);
                }
                tx.execute("INSERT INTO turn_settled(message_id) VALUES(?) ON CONFLICT(message_id) DO NOTHING",[id])?;
            }
            Self::Consume { bid, id, message } => {
                if !tx
                    .prepare_cached("SELECT 1 FROM inbox WHERE branch_id=? AND id=?")?
                    .exists((bid, id))?
                {
                    return Ok(false);
                }
                if let Some(m) = message {
                    if !dialogue::requires_message(tx, m)? {
                        return Ok(false);
                    }
                    tx.execute(
                        "UPDATE inbox SET consumed_by_message_id=? WHERE id=? AND branch_id=?",
                        (m, id, bid),
                    )?;
                } else {
                    tx.execute("DELETE FROM inbox WHERE id=? AND branch_id=? AND kind='user' AND consumed_by_message_id IS NULL",(id,bid))?;
                }
            }
            Self::Entry(e) | Self::BaselineEntry(e) => {
                crate::vfs::validate_name(&e.name)?;
                if !matches!(e.kind.as_str(), "dir" | "file" | "ext")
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
                if !baseline_entry
                    && let Some(p) = e.parent_id
                    && !tx
                        .prepare_cached("SELECT 1 FROM entries WHERE id=? AND kind='dir'")?
                        .exists([p])?
                {
                    return Ok(false);
                }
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
                let (kind, name): (String, String) = tx.query_row(
                    "SELECT kind,name FROM entries WHERE id=?",
                    [r.entry_id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )?;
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
                tx.execute("INSERT INTO entry_revisions(id,entry_id,parent_ids_json,blob_hash,byte_len,mime_type,payload_json,author_principal,created_at) VALUES(?,?,?,?,?,?,?,?,?)",params![r.id,r.entry_id,r.parent_ids_json,hash,r.byte_len,r.mime_type,r.payload_json,r.author_principal,r.created_at])?;
                if let Some(hash) = hash {
                    tx.execute("INSERT INTO pending_revision_bytes(revision_id,source_node_id,blob_hash,byte_len,mime_type,filename) VALUES(?,?,?,?,?,?)",params![r.id,writer,hash,r.byte_len,r.mime_type,name])?;
                    tx.staged.attachment_presence_changed = true;
                }
                for parent in parents {
                    tx.execute(
                        "DELETE FROM entry_heads WHERE entry_id=? AND revision_id=?",
                        (r.entry_id, parent),
                    )?;
                }
                tx.execute(
                    "INSERT INTO entry_heads(entry_id,revision_id) VALUES(?,?)",
                    (r.entry_id, r.id),
                )?;
                tx.execute(
                    "UPDATE entries SET updated_at=max(updated_at,?) WHERE id=?",
                    (r.created_at, r.entry_id),
                )?;
            }
        }
        Ok(true)
    }
}
