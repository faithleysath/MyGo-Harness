use super::*;
use crate::{
    cluster::proofs::{self, Proof},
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
        if !serde_json::from_str::<Vec<Value>>(&self.attached_extensions_json)
            .is_ok_and(|entries| entries.iter().all(|ext| ext.get("config").is_none()))
        {
            return Err(Error::bad("branch config outside secrets scope"));
        }
        if !self.directory_id.is_empty()
            && !tx
                .prepare_cached("SELECT 1 FROM entries WHERE id=? AND kind='dir'")?
                .exists([&self.directory_id])?
        {
            return Ok(false);
        }
        // Workspace readers can retain the selection even when they cannot read the model catalog.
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
    inbox_id: Option<InboxId>,
    origin_node_id: String,
    origin_sig: String,
    pub payload_hash: String,
    pub payload_source: MessageId,
    pub payload_bytes: usize,
    observations_json: String,
    source_origin_ids_json: String,
    send_to_llm: i64,
    created_at: i64,
}
impl MessageRecord {
    pub fn ready(&self, conn: &Connection) -> Result<bool> {
        Ok(conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM branches WHERE id=?1) AND (?2 IS NULL OR EXISTS(SELECT 1 FROM messages WHERE id=?2)) AND (?3 IS NULL OR EXISTS(SELECT 1 FROM inbox WHERE id=?3))")?.query_row(params![self.branch_origin_id,self.parent_id,self.inbox_id], |r|r.get(0))?)
    }
    pub fn apply(
        self,
        tx: &mut DbTx<'_>,
        raw: String,
        ceiling: &gov::LocalCapCeiling,
    ) -> Result<bool> {
        tx.savepoint("signed_message", |tx| self.merge(tx, raw, ceiling))
    }
    fn merge(self, tx: &mut DbTx<'_>, raw: String, ceiling: &gov::LocalCapCeiling) -> Result<bool> {
        if self.id != self.payload_source
            || self.payload_bytes != raw.len()
            || self.payload_bytes > 8 * 1024 * 1024
            || self.payload_hash != blake3::hash(raw.as_bytes()).to_hex().as_str()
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
        if let Some(inbox) = self.inbox_id {
            if !tx
                .prepare_cached("SELECT 1 FROM inbox WHERE id=?")?
                .exists([inbox])?
            {
                return Ok(false);
            }
            self.check_consumption(tx, inbox, &raw, ceiling)?;
        }
        let added = tx.prepare_cached("INSERT INTO messages(id,parent_id,depth,branch_origin_id,kind,turn_id,run_id,payload_json,observations_json,source_origin_ids_json,send_to_llm,created_at,inbox_id,origin_node_id,origin_sig) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING")?.execute(params![self.id,self.parent_id,depth,self.branch_origin_id,self.kind,self.turn_id,self.run_id,raw,self.observations_json,self.source_origin_ids_json,self.send_to_llm,self.created_at,self.inbox_id,self.origin_node_id,self.origin_sig])?;
        if added == 0 && !tx.prepare_cached("SELECT 1 FROM messages WHERE id=? AND parent_id IS ? AND depth=? AND branch_origin_id=? AND kind=? AND turn_id IS ? AND run_id IS ? AND payload_json=? AND observations_json=? AND source_origin_ids_json=? AND send_to_llm=? AND created_at=? AND inbox_id IS ? AND origin_node_id=?")?.exists(params![self.id,self.parent_id,depth,self.branch_origin_id,self.kind,self.turn_id,self.run_id,raw,self.observations_json,self.source_origin_ids_json,self.send_to_llm,self.created_at,self.inbox_id,self.origin_node_id])? {
            return Err(Error::conflict("immutable message ID is already bound"));
        }
        Proof::Message.verify_signature(
            tx,
            self.id.as_str(),
            &self.origin_node_id,
            &self.origin_sig,
            ceiling,
        )?;
        if added == 0 {
            tx.prepare_cached("UPDATE messages SET origin_sig=?2 WHERE id=?1 AND (origin_sig>?2 OR substr(origin_sig,1,instr(origin_sig,'.'))<>substr(?2,1,instr(?2,'.')))")?.execute((self.id,&self.origin_sig))?;
        }
        if let Some(inbox) = self.inbox_id {
            // Concurrent consumers retain their own message on each branch head. The inbox API
            // exposes one stable representative; the messages themselves keep every consumption.
            tx.prepare_cached("UPDATE inbox SET consumed_by_message_id=?2,terminal_reserved=CASE WHEN json_extract(payload_json,'$.event')='completed' THEN 0 ELSE terminal_reserved END WHERE id=?1 AND (consumed_by_message_id IS NULL OR consumed_by_message_id>?2)")?.execute((inbox,self.id))?;
            crate::media::release_inbox_parts(tx, inbox)?;
        }
        Ok(true)
    }
    fn check_consumption(
        &self,
        tx: &DbTx<'_>,
        inbox: InboxId,
        raw: &str,
        ceiling: &gov::LocalCapCeiling,
    ) -> Result<()> {
        let author = Proof::Inbox.verify(tx, inbox.as_str(), ceiling)?;
        let (bid, kind, mut payload, obs, metadata): (BranchId,String,Value,String,Value) = tx.prepare_cached("SELECT branch_id,kind,payload_json,observations_json,delegation_json FROM inbox WHERE id=?")?.query_row([inbox], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
        proofs::check_delegation(tx, &metadata, &author)?;
        let targets: gov::NodeSelector = serde_json::from_value(metadata["targets"].clone())
            .map_err(|_| Error::forbidden("invalid consumed input targets"))?;
        if author != self.origin_node_id {
            let issuer = gov::load_gov_node(tx, &author)?.filter(gov::GovNodeRecord::is_active);
            let consumer =
                gov::load_gov_node(tx, &self.origin_node_id)?.filter(gov::GovNodeRecord::is_active);
            if !issuer.is_some_and(|n| {
                n.acl.exec.control && n.acl.cap.invoke_targets.matches(&self.origin_node_id)
            }) || !consumer.is_some_and(|n| n.acl.exec.run)
            {
                return Err(Error::forbidden(
                    "delivery outside current origin or executor ACL",
                ));
            }
        }
        let message_kind = if kind == "user" {
            "user"
        } else if kind == "codemode_event" && payload["type"] == "function_call_output" {
            "tool_result"
        } else if payload["notify"] == true {
            "external_event"
        } else {
            return Err(Error::bad("input cannot be delivered"));
        };
        if bid != self.branch_origin_id
            || message_kind != self.kind
            || obs != self.observations_json
            || self.send_to_llm != 1
            || self.source_origin_ids_json != "[]"
            || (metadata["new_turn"] == true && self.turn_id != Some(self.id))
            || (self.run_id.is_some() != (self.kind == "tool_result"))
            || !targets.matches(&self.origin_node_id)
        {
            return Err(Error::forbidden(
                "message does not match the signed inbox delivery",
            ));
        }
        if let Some(run) = self.run_id {
            let call = payload["call_message_id"]
                .as_str()
                .ok_or_else(|| Error::bad("missing receipt call identity"))?;
            if !tx.prepare_cached("SELECT 1 FROM messages WHERE id=? AND run_id=? AND branch_origin_id=? AND kind='tool_call'")?.exists((call,run,bid))? {
                return Err(Error::forbidden("delivery names a different issuing attempt"));
            }
        }
        if let Some(parts) = crate::graph::message_parts_mut(message_kind, &mut payload)
            .and_then(Value::as_array_mut)
        {
            for (index, part) in parts.iter_mut().enumerate() {
                if matches!(
                    part["type"].as_str(),
                    Some("image" | "audio" | "video" | "file")
                ) {
                    part["source"] = json!(crate::blobs::BlobSource::message_part(self.id, index));
                }
            }
        }
        let body: Value =
            serde_json::from_str(raw).map_err(|_| Error::bad("invalid consumed message body"))?;
        if body != payload {
            return Err(Error::forbidden(
                "consumed message content differs from its signed input",
            ));
        }
        Ok(())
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
        let end = u64::from(offset) + u64::from(len);
        if len == 0 || len as usize > RPC_BODY_MAX || end > 8 * 1024 * 1024 {
            return Err(Error::bad("invalid message range"));
        }
        let ceiling = self.net.local_cap_ceiling().clone();
        self.db
            .call(move |s| {
                assert_membership_gen(&s.conn, mgen)?;
                let (local, remote) = catalog_scopes(&s.conn, &peer, &ceiling)?;
                if !Scope::Workspace.permits(&remote, &local) {
                    return Err(Error::forbidden("message outside workspace scope"));
                }
                let rowid = s
                    .conn
                    .prepare_cached(
                        "SELECT m.rowid FROM messages m JOIN sync_digests d
                   ON d.scope='workspace' AND d.item_key=json_array('messages',m.id)
                 JOIN branches b ON b.id=m.branch_origin_id
                 JOIN sync_digests owner ON owner.scope='workspace' AND owner.item_key=json_array('branches',b.id)
                 WHERE m.id=?1",
                    )?
                    .query_row([id], |r| r.get(0))
                    .optional()?
                    .ok_or_else(|| Error::forbidden("message source unavailable"))?;
                let blob =
                    s.conn
                        .blob_open(rusqlite::MAIN_DB, "messages", "payload_json", rowid, true)?;
                if end > blob.len() as u64 {
                    return Err(Error::bad("invalid message range"));
                }
                let mut bytes = vec![0; len as usize];
                blob.read_at_exact(&mut bytes, offset as usize)?;
                Ok(bytes)
            })
            .await
    }

    pub(super) async fn fetch_message(
        &self,
        peer: &str,
        mgen: i64,
        m: &MessageRecord,
    ) -> Result<String> {
        if m.payload_source != m.id || !(1..=8 * 1024 * 1024).contains(&m.payload_bytes) {
            return Err(Error::bad("invalid message body descriptor"));
        }
        let hash = crate::blobs::hex_decode_32(&m.payload_hash)?;
        let units =
            (m.payload_bytes + m.payload_bytes.min(RPC_BODY_MAX)).div_ceil(RPC_BYTE_UNIT) as u32;
        let _permit = self.acquire_staging_budget(units, "message").await?;
        let mut bytes = Vec::with_capacity(m.payload_bytes);
        while bytes.len() < m.payload_bytes {
            let (local, remote) = self.load_peer_sync_scopes(peer, mgen).await?;
            if !Scope::Workspace.permits(&local, &remote) {
                return Err(Error::forbidden("message outside workspace scope"));
            }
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
            if blake3::hash(&bytes).as_bytes() != &hash {
                return Err(Error::bad("message body differs from its declared digest"));
            }
            let raw = String::from_utf8(bytes)
                .map_err(|_| Error::bad("invalid message body encoding"))?;
            let payload: Value =
                serde_json::from_str(&raw).map_err(|_| Error::bad("invalid message body"))?;
            crate::graph::validate_prepared_message(&kind, &payload)?;
            let (kind, body) = crate::graph::replay_message(&kind, &payload)?;
            let field = if kind == "tool_result" {
                "output"
            } else {
                "content"
            };
            if let Some(parts) = body[field].as_array() {
                for (i, p) in parts.iter().enumerate() {
                    if matches!(
                        p["type"].as_str(),
                        Some("image" | "video" | "file" | "audio")
                    ) && (p["source"]["owner_kind"] != "message_part"
                        || p["source"]["owner_id"] != id.as_str()
                        || p["source"]["slot"].as_str() != Some(i.to_string().as_str()))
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
    message_id: MessageId,
    tag: String,
}
impl HeadChange {
    pub fn apply(self, tx: &mut DbTx<'_>, removed: bool) -> Result<bool> {
        if self.tag.is_empty() {
            return Err(Error::bad("empty branch head tag"));
        }
        if !removed
            && (!tx.prepare_cached("SELECT 1 FROM branches WHERE id=?")?.exists([self.branch_id])?
                || !requires_message(tx, self.message_id)?)
            && !tx.prepare_cached(
                "SELECT 1 FROM branch_head_removals WHERE branch_id=? AND message_id=? AND tag=?",
            )?.exists((self.branch_id, self.message_id, &self.tag))?
        {
            return Ok(false);
        }
        tx.observe_hlc(&self.tag)?;
        crate::graph::apply_head_tag(tx, self.branch_id, self.message_id, &self.tag, removed)?;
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
    origin_node_id: String,
    origin_sig: String,
    withdrawn: i64,
    withdrawn_by: Option<String>,
    withdrawal_sig: Option<String>,
}
impl InboxRecord {
    pub fn apply(
        self,
        tx: &mut DbTx<'_>,
        _peer: &str,
        ceiling: &gov::LocalCapCeiling,
    ) -> Result<bool> {
        tx.savepoint("signed_inbox", |tx| self.merge(tx, ceiling))
    }
    fn merge(self, tx: &mut DbTx<'_>, ceiling: &gov::LocalCapCeiling) -> Result<bool> {
        if !tx
            .prepare_cached("SELECT 1 FROM branches WHERE id=?")?
            .exists([self.branch_id])?
        {
            return Ok(false);
        }
        if self.payload_json.len() > 8 * 1024 * 1024
            || self.observations_json.len() > 1024 * 1024
            || self.delegation_json.len() > 65536
            || !matches!(self.withdrawn, 0 | 1)
            || self
                .idempotency_key
                .as_deref()
                .is_some_and(|k| k.is_empty() || k.len() > 256 || k.contains('\0'))
        {
            return Err(Error::bad("invalid inbox record"));
        }
        let metadata: Value = serde_json::from_str(&self.delegation_json)
            .map_err(|_| Error::bad("invalid inbox metadata"))?;
        proofs::check_delegation(tx, &metadata, &self.origin_node_id)?;
        if metadata["payload_bytes"].as_u64() != Some(self.payload_json.len() as u64)
            || metadata.get("terminal_reserved").is_some()
        {
            return Err(Error::bad("invalid inbox payload metadata"));
        }
        let obs: Vec<crate::graph::Observation> = serde_json::from_str(&self.observations_json)
            .map_err(|_| Error::bad("invalid inbox observations"))?;
        crate::graph::encode_observations(&obs)?;
        let mut payload: Value = serde_json::from_str(&self.payload_json)
            .map_err(|_| Error::bad("invalid inbox content"))?;
        let kind = match self.kind.as_str() {
            "user" => "user",
            "external_event" if payload.get("task_id").is_none() => "external_event",
            "codemode_event"
                if payload["origin_node_id"] == self.origin_node_id
                    && payload["type"] == "function_call_output" =>
            {
                "tool_result"
            }
            "codemode_event"
                if payload["origin_node_id"] == self.origin_node_id
                    && payload.get("task_id").is_some() =>
            {
                "external_event"
            }
            _ => return Err(Error::bad("invalid signed inbox kind or task origin")),
        };
        crate::graph::validate_prepared_message(kind, &payload)?;
        let reserved = self
            .idempotency_key
            .as_deref()
            .filter(|k| k.starts_with("cm:") || k.starts_with("tool:"));
        if self.kind == "codemode_event" {
            let call = if kind == "tool_result" {
                payload["call_message_id"]
                    .as_str()
                    .and_then(|s| s.parse::<MessageId>().ok())
            } else {
                payload["task_id"]
                    .as_str()
                    .and_then(|s| MessageId::from_task_id(s).ok())
            }
            .ok_or_else(|| Error::bad("invalid signed tool identity"))?;
            let issuing: Option<(String, String, crate::id::RunId, Value)> = tx.prepare_cached("SELECT m.origin_node_id,json_extract(m.payload_json,'$.call_id'),r.id,r.delegation_json FROM messages m JOIN runs r ON r.id=m.run_id AND r.origin_node_id=m.origin_node_id WHERE m.id=? AND m.branch_origin_id=? AND m.kind='tool_call'")?.query_row((call,self.branch_id), |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
            let Some((executor, wire_call, run, issuing)) = issuing else {
                return Ok(false);
            };
            Proof::Run.verify(tx, run.as_str(), ceiling)?;
            let allowed: gov::NodeSelector = serde_json::from_value(issuing["targets"].clone())
                .map_err(|_| Error::forbidden("invalid issuing run targets"))?;
            let requested: gov::NodeSelector = serde_json::from_value(metadata["targets"].clone())
                .map_err(|_| Error::forbidden("invalid receipt targets"))?;
            if executor != self.origin_node_id
                || metadata["context"] != issuing["context"]
                || requested.intersect(&allowed) != requested
                || (kind == "tool_result" && payload["call_id"] != wire_call)
            {
                return Err(Error::forbidden(
                    "tool receipt differs from its issuing run",
                ));
            }
            let key = if kind == "tool_result" {
                Some(format!("tool:{call}"))
            } else if payload["event"] == "completed" {
                Some(format!("cm:{}:completed", call.task_id()))
            } else {
                None
            };
            if metadata["principal"] != crate::codemode::media_principal(call)
                || key.as_deref() != reserved
            {
                return Err(Error::forbidden("invalid signed tool receipt"));
            }
        } else if reserved.is_some() {
            return Err(Error::forbidden("reserved inbox receipt namespace"));
        }
        let mut media = 0;
        if let Some(parts) =
            crate::graph::message_parts_mut(kind, &mut payload).and_then(|v| v.as_array())
        {
            for (i, p) in parts.iter().enumerate() {
                if !matches!(
                    p["type"].as_str(),
                    Some("image" | "audio" | "video" | "file")
                ) {
                    continue;
                }
                media += 1;
                if p["source"] != json!(crate::blobs::BlobSource::inbox_part(self.id, i))
                    || p["blob_hash"]
                        .as_str()
                        .is_none_or(|s| crate::blobs::hex_decode_32(s).is_err())
                    || p["byte_len"]
                        .as_i64()
                        .is_none_or(|n| !(0..=crate::blobs::MAX_BLOB_BYTES as i64).contains(&n))
                    || !p["filename"].is_string()
                    || !p["mime_type"].is_string()
                {
                    return Err(Error::forbidden(
                        "inbox media lacks a signed source binding",
                    ));
                }
            }
        }
        if metadata["media_parts"].as_i64() != Some(media) {
            return Err(Error::bad("invalid inbox attachment count"));
        }
        let added = tx.prepare_cached("INSERT INTO inbox(id,branch_id,kind,idempotency_key,payload_json,observations_json,delegation_json,created_at,origin_node_id,origin_sig) VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING")?.execute(params![self.id,self.branch_id,self.kind,self.idempotency_key,self.payload_json,self.observations_json,self.delegation_json,self.created_at,self.origin_node_id,self.origin_sig])?;
        if added == 0 && !tx.prepare_cached("SELECT 1 FROM inbox WHERE id=? AND branch_id=? AND kind=? AND idempotency_key IS ? AND payload_json=? AND observations_json=? AND delegation_json=? AND created_at=? AND origin_node_id=?")?.exists(params![self.id,self.branch_id,self.kind,self.idempotency_key,self.payload_json,self.observations_json,self.delegation_json,self.created_at,self.origin_node_id])? { return Err(Error::conflict("immutable inbox ID is already bound")); }
        Proof::Inbox.verify_signature(
            tx,
            self.id.as_str(),
            &self.origin_node_id,
            &self.origin_sig,
            ceiling,
        )?;
        if added == 0 {
            tx.prepare_cached("UPDATE inbox SET origin_sig=?2 WHERE id=?1 AND (origin_sig>?2 OR substr(origin_sig,1,instr(origin_sig,'.'))<>substr(?2,1,instr(?2,'.')))")?.execute((self.id,&self.origin_sig))?;
        }
        match (self.withdrawn, self.withdrawn_by, self.withdrawal_sig) {
            (0, None, None) => {}
            (1, Some(author), Some(sig))
                if self.kind == "user"
                    || (self.kind == "codemode_event"
                        && payload["event"] == "lease_warning"
                        && author == self.origin_node_id) =>
            {
                Proof::Withdrawal.verify_signature(tx, self.id.as_str(), &author, &sig, ceiling)?;
                tx.prepare_cached("UPDATE inbox SET withdrawn=1,withdrawn_by=?2,withdrawal_sig=?3,terminal_reserved=0 WHERE id=?1 AND (withdrawn=0 OR (withdrawn_by,withdrawal_sig)>(?2,?3) OR substr(withdrawal_sig,1,instr(withdrawal_sig,'.'))<>substr(?3,1,instr(?3,'.')))")?.execute(params![self.id,author,sig])?;
                crate::media::release_inbox_parts(tx, self.id)?;
            }
            _ => return Err(Error::bad("invalid inbox withdrawal")),
        }
        Ok(true)
    }
}
pub(super) fn requires_message(conn: &Connection, id: MessageId) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT 1 FROM messages WHERE id=?")?
        .exists([id])?)
}
