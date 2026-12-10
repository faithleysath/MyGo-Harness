use super::*;
use crate::{
    id::{InboxId, MessageId, ModelId},
    store::DbTx,
};
use rusqlite::Connection;
use serde_json::Value;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BranchRecord {
    id: BranchId,
    directory_id: String,
    directory_ts: String,
    title: String,
    title_ts: String,
    model_id: ModelId,
    reasoning_effort: Option<String>,
    cache_ttl: Option<String>,
    selection_ts: String,
    attached_extensions_json: String,
    attached_extensions_ts: String,
    status: String,
    last_error: String,
    status_ts: String,
    created_at: i64,
    updated_at: i64,
    deleted: i64,
    deleted_ts: String,
}
impl BranchRecord {
    pub fn apply(self, tx: &mut DbTx<'_>) -> Result<bool> {
        if self.title.len() > 4096
            || self.last_error.len() > 16384
            || self.attached_extensions_json.len() > 65536
            || !matches!(self.deleted, 0 | 1)
        {
            return Err(Error::bad("invalid branch operation"));
        }
        if !self.directory_id.is_empty()
            && !tx
                .prepare_cached("SELECT 1 FROM entries WHERE id=? AND kind='dir'")?
                .exists([&self.directory_id])?
        {
            return Ok(false);
        }
        if !tx
            .prepare_cached("SELECT 1 FROM llm_models WHERE id=?")?
            .exists([self.model_id])?
        {
            return Ok(false);
        }
        for ts in [
            &self.directory_ts,
            &self.title_ts,
            &self.selection_ts,
            &self.attached_extensions_ts,
            &self.status_ts,
            &self.deleted_ts,
        ] {
            tx.observe_hlc(ts)?;
        }
        tx.execute("INSERT INTO branches(id,directory_id,directory_ts,title,title_ts,model_id,reasoning_effort,cache_ttl,selection_ts,attached_extensions_json,attached_extensions_ts,status,last_error,status_ts,created_at,updated_at,deleted,deleted_ts) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET
        directory_id=CASE WHEN excluded.directory_ts>directory_ts THEN excluded.directory_id ELSE directory_id END,directory_ts=max(directory_ts,excluded.directory_ts),
        title=CASE WHEN excluded.title_ts>title_ts THEN excluded.title ELSE title END,title_ts=max(title_ts,excluded.title_ts),
        model_id=CASE WHEN excluded.selection_ts>selection_ts THEN excluded.model_id ELSE model_id END,reasoning_effort=CASE WHEN excluded.selection_ts>selection_ts THEN excluded.reasoning_effort ELSE reasoning_effort END,cache_ttl=CASE WHEN excluded.selection_ts>selection_ts THEN excluded.cache_ttl ELSE cache_ttl END,selection_ts=max(selection_ts,excluded.selection_ts),
        attached_extensions_json=CASE WHEN excluded.attached_extensions_ts>attached_extensions_ts THEN excluded.attached_extensions_json ELSE attached_extensions_json END,attached_extensions_ts=max(attached_extensions_ts,excluded.attached_extensions_ts),
        status=CASE WHEN excluded.status_ts>status_ts THEN excluded.status ELSE status END,last_error=CASE WHEN excluded.status_ts>status_ts THEN excluded.last_error ELSE last_error END,status_ts=max(status_ts,excluded.status_ts),updated_at=max(updated_at,excluded.updated_at),deleted=max(deleted,excluded.deleted),deleted_ts=max(deleted_ts,excluded.deleted_ts)",params![self.id,self.directory_id,self.directory_ts,self.title,self.title_ts,self.model_id,self.reasoning_effort,self.cache_ttl,self.selection_ts,self.attached_extensions_json,self.attached_extensions_ts,self.status,self.last_error,self.status_ts,self.created_at,self.updated_at,self.deleted,self.deleted_ts])?;
        tx.invalidate_validation(self.id);
        Ok(true)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MessageRecord {
    pub id: MessageId,
    parent_id: Option<MessageId>,
    pub(super) depth: i64,
    branch_origin_id: BranchId,
    kind: String,
    turn_id: Option<MessageId>,
    run_id: Option<crate::id::RunId>,
    pub payload_source: MessageId,
    pub payload_bytes: usize,
    observations_json: String,
    source_origin_ids_json: String,
    send_to_llm: i64,
    created_at: i64,
}
impl MessageRecord {
    pub fn apply(self, tx: &mut DbTx<'_>, writer: &str, raw: String) -> Result<bool> {
        if self.id != self.payload_source
            || self.payload_bytes != raw.len()
            || self.parent_id == Some(self.id)
            || !matches!(self.send_to_llm, 0 | 1)
        {
            return Err(Error::bad("invalid message metadata"));
        }
        if !tx
            .prepare_cached("SELECT 1 FROM branches WHERE id=?")?
            .exists([self.branch_origin_id])?
        {
            return Ok(false);
        }
        let depth = match self.parent_id {
            None => 0,
            Some(parent) => {
                let d: Option<i64> = tx
                    .prepare_cached("SELECT depth FROM messages WHERE id=?")?
                    .query_row([parent], |r| r.get(0))
                    .optional()?;
                let Some(d) = d else {
                    return Ok(false);
                };
                d.checked_add(1)
                    .ok_or_else(|| Error::bad("invalid message depth"))?
            }
        };
        if depth != self.depth {
            return Err(Error::bad("invalid message depth"));
        }
        let obs: Vec<crate::graph::Observation> = serde_json::from_str(&self.observations_json)
            .map_err(|_| Error::bad("invalid message observations"))?;
        crate::graph::encode_observations(&obs)?;
        let origins: Vec<MessageId> = serde_json::from_str(&self.source_origin_ids_json)
            .map_err(|_| Error::bad("invalid imported origins"))?;
        if origins.len() > 32768 {
            return Err(Error::bad("too many imported origins"));
        }
        if tx.prepare_cached("SELECT 1 FROM messages WHERE id=? AND parent_id IS ? AND depth=? AND branch_origin_id=? AND kind=? AND turn_id IS ? AND run_id IS ? AND payload_json=? AND observations_json=? AND source_origin_ids_json=? AND send_to_llm=? AND created_at=?")?.exists(params![self.id,self.parent_id,self.depth,self.branch_origin_id,self.kind,self.turn_id,self.run_id,raw,self.observations_json,self.source_origin_ids_json,self.send_to_llm,self.created_at])? {return Ok(true);}
        tx.execute("INSERT INTO messages(id,parent_id,depth,branch_origin_id,kind,turn_id,run_id,payload_json,observations_json,source_origin_ids_json,send_to_llm,created_at,replica_writer) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",params![self.id,self.parent_id,depth,self.branch_origin_id,self.kind,self.turn_id,self.run_id,raw,self.observations_json,self.source_origin_ids_json,self.send_to_llm,self.created_at,writer])?;
        Ok(true)
    }
}
impl SyncEngine {
    pub(super) async fn message_chunk(
        &self,
        peer: String,
        mgen: i64,
        id: MessageId,
        offset: u32,
        len: u32,
    ) -> Result<Vec<u8>> {
        if len == 0 || len as usize > RPC_BODY_MAX || u64::from(offset) + u64::from(len) > 8388608 {
            return Err(Error::bad("invalid message range"));
        }
        let ceiling = self.net.local_cap_ceiling().clone();
        self.db.call(move|s|{
            assert_membership_gen(&s.conn,mgen)?;let (local,remote)=catalog_scopes(&s.conn,&peer,&ceiling)?;
            if !(local.sessions_read && local.sessions_write && remote.sessions_read) {return Err(Error::forbidden("message outside workspace scope"));}
            Ok(s.conn.prepare_cached("SELECT substr(CAST(m.payload_json AS BLOB),?2+1,?3) FROM messages m JOIN branches b ON b.id=m.branch_origin_id WHERE m.id=?1 AND m.replica_writer='' AND b.deleted=0")?.query_row(params![id,offset,len],|r|r.get(0))?)
        }).await
    }
    pub(super) async fn fetch_message(
        &self,
        peer: &str,
        mgen: i64,
        m: &MessageRecord,
    ) -> Result<String> {
        if m.payload_source != m.id || m.payload_bytes > 8 * 1024 * 1024 {
            return Err(Error::bad("invalid message body descriptor"));
        }
        let units = m.payload_bytes.div_ceil(RPC_BYTE_UNIT).max(1) as u32;
        let _permit = self.acquire_staging_budget(units, "message").await?;
        let mut bytes = Vec::with_capacity(m.payload_bytes);
        while bytes.len() < m.payload_bytes {
            let len = (m.payload_bytes - bytes.len()).min(RPC_BODY_MAX);
            let (RpcResp::MessageChunk, body) = self
                .rpc(
                    peer,
                    mgen,
                    &RpcReq::MessageChunk {
                        id: m.id,
                        offset: bytes.len() as u32,
                        len: len as u32,
                    },
                    RPC_TIMEOUT_DATA,
                )
                .await?
            else {
                return Err(Error::bad("unexpected message response"));
            };
            if body.len() != len {
                return Err(Error::conflict("incomplete message body"));
            }
            bytes.extend_from_slice(&body);
        }
        let kind = m.kind.clone();
        let id = m.id;
        self.run_blocking(move || {
            let raw = String::from_utf8(bytes)
                .map_err(|_| Error::bad("invalid message body encoding"))?;
            let mut payload: Value =
                serde_json::from_str(&raw).map_err(|_| Error::bad("invalid message body"))?;
            crate::graph::validate_prepared_message(&kind, &payload)?;
            if let Some(parts) =
                crate::graph::message_parts_mut(&kind, &mut payload).and_then(|v| v.as_array())
            {
                for (i, p) in parts.iter().enumerate() {
                    if matches!(
                        p["type"].as_str(),
                        Some("image" | "video" | "file" | "audio")
                    ) && (p["source"]["owner_kind"] != "message_part"
                        || p["source"]["owner_id"] != id.as_str()
                        || p["source"]["slot"]
                            .as_str()
                            .and_then(|s| s.parse::<usize>().ok())
                            != Some(i))
                    {
                        return Err(Error::forbidden("message media lacks its own source"));
                    }
                }
            }
            Ok(raw)
        })
        .await?
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct HeadChange {
    branch_id: BranchId,
    remove: Option<MessageId>,
    add: Option<MessageId>,
}
impl HeadChange {
    pub fn apply(self, tx: &mut DbTx<'_>) -> Result<bool> {
        if !tx
            .prepare_cached("SELECT 1 FROM branches WHERE id=?")?
            .exists([self.branch_id])?
        {
            return Ok(false);
        }
        for id in self.add.into_iter().chain(self.remove) {
            if !tx
                .prepare_cached("SELECT 1 FROM messages WHERE id=?")?
                .exists([id])?
            {
                return Ok(false);
            }
        }
        crate::graph::apply_head_change(tx, self.branch_id, self.remove, self.add)?;
        Ok(true)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InboxRecord {
    id: InboxId,
    branch_id: BranchId,
    kind: String,
    idempotency_key: Option<String>,
    payload_json: String,
    observations_json: String,
    delegation_json: String,
    created_at: i64,
    consumed_by_message_id: Option<MessageId>,
}
impl InboxRecord {
    pub fn apply(
        self,
        tx: &mut DbTx<'_>,
        writer: &str,
        ceiling: &gov::LocalCapCeiling,
    ) -> Result<bool> {
        if !tx
            .prepare_cached("SELECT 1 FROM branches WHERE id=?")?
            .exists([self.branch_id])?
        {
            return Ok(false);
        }
        if self.payload_json.len() > 2 * 1024 * 1024
            || self.observations_json.len() > 1024 * 1024
            || self.delegation_json.len() > 65536
        {
            return Err(Error::bad("inbox record exceeds budget"));
        }
        if tx.prepare_cached("SELECT 1 FROM inbox WHERE id=? AND branch_id=? AND kind=? AND payload_json=? AND observations_json=? AND created_at=?")?.exists(params![self.id,self.branch_id,self.kind,self.payload_json,self.observations_json,self.created_at])? {return Ok(true);}
        let mut metadata: Value = serde_json::from_str(&self.delegation_json)
            .map_err(|_| Error::bad("invalid inbox metadata"))?;
        let mut ctx =
            crate::delegation::DelegationContext::remote(tx, writer, tx.node_id, ceiling)?;
        let mut requested: crate::delegation::DelegationContext =
            serde_json::from_value(metadata["context"].clone())
                .map_err(|_| Error::forbidden("missing inbox delegation"))?;
        if requested.target_node_id != writer {
            return Err(Error::forbidden("inbox delegation origin mismatch"));
        }
        requested.target_node_id = tx.node_id.to_owned();
        ctx.intersect(&requested)?;
        metadata["context"] = json!(ctx);
        metadata["principal"] = json!(format!("peer:{writer}"));
        let object = metadata
            .as_object_mut()
            .ok_or_else(|| Error::bad("invalid inbox"))?;
        object.remove("terminal_reserved");
        object.remove("task_context");
        tx.execute("INSERT INTO inbox(id,branch_id,kind,idempotency_key,payload_json,observations_json,delegation_json,created_at,consumed_by_message_id) VALUES(?,?,?,?,?,?,?,?,?)",params![self.id,self.branch_id,self.kind,self.idempotency_key,self.payload_json,self.observations_json,metadata,self.created_at,self.consumed_by_message_id])?;
        Ok(true)
    }
}
pub(super) fn requires_message(conn: &Connection, id: MessageId) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT 1 FROM messages WHERE id=?")?
        .exists([id])?)
}
