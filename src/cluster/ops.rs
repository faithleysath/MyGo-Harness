use crate::{Error, Result, store::DbTx};
use rusqlite::{Connection, OptionalExtension, params};
use std::cell::Cell;

/// Owned by the SQLite worker. Membership flips are transactional, so rollback invalidates the cache.
#[derive(Default)]
pub(crate) struct Journal {
    clustered: Cell<Option<bool>>,
}
impl Journal {
    pub fn invalidate(&self) {
        self.clustered.set(None);
    }
    fn enabled(&self, conn: &Connection) -> Result<bool> {
        if let Some(yes) = self.clustered.get() {
            return Ok(yes);
        }
        let yes = conn.query_row(
            "SELECT cluster_id<>'' FROM local_node WHERE id=1",
            [],
            |r| r.get(0),
        )?;
        self.clustered.set(Some(yes));
        Ok(yes)
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Record {
    Entry,
    Revision,
    Placement,
    Link,
    Comment,
    Branch,
    Message,
    Run,
    Provider,
    Model,
    Extension,
    ExtFile,
    ExtKv,
    Mcp,
    Plan,
    Snapshot,
    BlobRef,
    Inbox,
    Subscription,
    Settled,
}
impl Record {
    fn names(self) -> (&'static str, &'static str) {
        match self {
            Self::BlobRef => ("blob_refs", "blob.ref"),
            Self::Inbox => ("inbox", "inbox.upsert"),
            Self::Subscription => ("branch_subscriptions", "subscription.upsert"),
            Self::Settled => ("turn_settled", "turn.settled"),
            Self::Entry => ("entries", "entry.upsert"),
            Self::Revision => ("entry_revisions", "entry.revision"),
            Self::Placement => ("placements", "placement.upsert"),
            Self::Link => ("canvas_links", "link.upsert"),
            Self::Comment => ("comments", "comment.upsert"),
            Self::Branch => ("branches", "branch.upsert"),
            Self::Message => ("messages", "message.append"),
            Self::Run => ("runs", "run.receipt"),
            Self::Plan => ("input_plans", "plan.upsert"),
            Self::Snapshot => ("snapshots", "snapshot.create"),
            Self::Provider => ("llm_providers", "provider.upsert"),
            Self::Model => ("llm_models", "model.upsert"),
            Self::Extension => ("extensions", "ext.upsert"),
            Self::ExtFile => ("extension_files", "ext.file"),
            Self::ExtKv => ("ext_kv", "ext.kv"),
            Self::Mcp => ("mcp_servers", "mcp.upsert"),
        }
    }
}
impl DbTx<'_> {
    pub fn recording(&self) -> Result<bool> {
        self.journal.map_or(Ok(false), |j| j.enabled(self.conn))
    }
    pub fn record(&mut self, kind: Record, keys: &[&str]) -> Result<()> {
        if !self.recording()? {
            return Ok(());
        }
        if let Record::Mcp = kind {
            let id = keys[0].parse().map_err(Error::bad)?;
            if let Some(server) = crate::cluster::ledger::load_mcp_wire(self, id)? {
                let raw =
                    serde_json::to_string(&server).map_err(|e| Error::internal(e.to_string()))?;
                self.append_op("secrets", "mcp.upsert", &raw)?;
            }
            return Ok(());
        }
        let (table, name) = kind.names();
        for p in super::baseline::PROJECTIONS
            .iter()
            .filter(|p| p.table == table)
        {
            let Some(payload) = p.record(self, keys)? else {
                continue;
            };
            self.append_op(p.domain, name, &payload)?;
        }
        Ok(())
    }
    pub fn append_op(
        &mut self,
        scope: &str,
        kind: &str,
        payload: &impl rusqlite::ToSql,
    ) -> Result<()> {
        if !self.recording()? {
            return Ok(());
        }
        if self
            .prepare_cached("SELECT 1 FROM epoch_barriers WHERE scope=?1")?
            .exists([scope])?
        {
            return Err(Error::conflict(
                "writer acknowledged an epoch barrier; retry after the new baseline is installed",
            ));
        }
        let epoch: i64 = self
            .prepare_cached(
                "SELECT epoch FROM sync_epochs WHERE scope=? ORDER BY epoch DESC LIMIT 1",
            )?
            .query_row([scope], |r| r.get(0))
            .optional()?
            .unwrap_or(1);
        let previous:i64=self.prepare_cached("SELECT applied_seq FROM sync_watermarks WHERE scope=?1 AND epoch=?2 AND writer_id=?3")?.query_row(params![scope,epoch,self.node_id],|r|r.get(0)).optional()?.unwrap_or(0);
        let seq = previous
            .checked_add(1)
            .ok_or_else(|| Error::conflict("replication sequence exhausted"))?;
        self.prepare_cached("INSERT INTO ops(scope,epoch,writer_id,seq,op_id,op_type,payload_json,created_at) VALUES(?1,?2,?3,?4,lower(hex(randomblob(16))),?5,?6,?7)")?.execute(params![scope,epoch,self.node_id,seq,kind,payload,crate::utc::now_ms()])?;
        if matches!(kind, "entry.revision" | "blob.ref" | "ext.file") {
            // Historical operations may outlive an extension edit, plan expiry or file deletion.
            // Copy only the source grant: the single physical copy stays in the CAS.
            let root_sql = match kind {
                "ext.file" => {
                    "INSERT INTO blob_refs(owner_kind,owner_id,slot,blob_hash,byte_len,scope,created_at) SELECT 'op',o.op_id,json_array('ext_file',f.ext_id,f.path),f.content_hash,f.byte_len,'catalog',o.created_at FROM ops o JOIN extension_files f ON f.ext_id=json_extract(o.payload_json,'$.ext_id') AND f.path=json_extract(o.payload_json,'$.path') JOIN extensions e ON e.id=f.ext_id WHERE o.scope=? AND o.epoch=? AND o.writer_id=? AND o.seq=? AND e.scope='cluster' AND f.deleted=0"
                }
                "entry.revision" => {
                    "INSERT INTO blob_refs(owner_kind,owner_id,slot,blob_hash,byte_len,scope,created_at) SELECT 'op',o.op_id,json_array(r.owner_kind,r.owner_id,r.slot),r.blob_hash,r.byte_len,r.scope,o.created_at FROM ops o JOIN blob_refs r ON r.owner_kind='revision' AND r.owner_id=json_extract(o.payload_json,'$.id') AND r.slot='' WHERE o.scope=? AND o.epoch=? AND o.writer_id=? AND o.seq=? AND r.scope=o.scope"
                }
                _ => {
                    "INSERT INTO blob_refs(owner_kind,owner_id,slot,blob_hash,byte_len,scope,created_at) SELECT 'op',o.op_id,json_array(r.owner_kind,r.owner_id,r.slot),r.blob_hash,r.byte_len,r.scope,o.created_at FROM ops o JOIN blob_refs r ON r.owner_kind=json_extract(o.payload_json,'$.owner_kind') AND r.owner_id=json_extract(o.payload_json,'$.owner_id') AND r.slot=json_extract(o.payload_json,'$.slot') WHERE o.scope=? AND o.epoch=? AND o.writer_id=? AND o.seq=? AND r.scope=o.scope"
                }
            };
            self.prepare_cached(root_sql)?
                .execute(params![scope, epoch, self.node_id, seq])?;
        }
        self.prepare_cached("INSERT INTO sync_watermarks(scope,epoch,writer_id,applied_seq) VALUES(?1,?2,?3,?4) ON CONFLICT(scope,epoch,writer_id) DO UPDATE SET applied_seq=excluded.applied_seq")?.execute(params![scope,epoch,self.node_id,seq])?;
        if scope == "workspace" || scope == "calls" {
            self.stage_graph();
        } else {
            self.stage_catalog();
        }
        Ok(())
    }
}
