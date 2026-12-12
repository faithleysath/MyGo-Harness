use crate::principal::BlobOwnerKind;
use std::collections::BTreeMap;

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use super::{Call, media_principal};
use mygo_tools::output::Part;
type Parts<'a> = mygo_tools::output::Parts<'a, crate::blobs::PreparedBlob>;
use crate::{
    Error, Result,
    graph::{self, Observation},
    id::{BranchId, EntryId, HistoryId, InboxId, MessageId, RevisionId, RunId},
    media, resources,
    store::{self, Db, DbTx, Enqueued},
    vfs,
};

fn completion_key(origin: MessageId) -> String {
    format!("cm:{}:completed", origin.task_id())
}

fn receipt(
    conn: &Connection,
    bid: BranchId,
    origin: MessageId,
) -> Result<Option<(HistoryId, bool)>> {
    let staged = conn
        .prepare_cached(
            "SELECT coalesce(consumed_by_message_id,id), coalesce(json_extract(payload_json,'$.background'),0) FROM inbox
         WHERE branch_id=?1 AND idempotency_key=?2 AND kind='codemode_event'
           AND json_extract(payload_json,'$.type')='function_call_output'
           AND json_extract(payload_json,'$.call_message_id')=?3 AND withdrawn=0 ORDER BY origin_node_id=(SELECT node_id FROM local_node WHERE id=1) DESC,id LIMIT 1",
        )?
        .query_row(params![bid, format!("tool:{origin}"), origin], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .optional()?;
    if staged.is_some() {
        return Ok(staged);
    }
    Ok(conn.prepare_cached(
        "SELECT id, coalesce(json_extract(payload_json,'$.background'),0) FROM messages
         WHERE branch_origin_id=?1 AND kind='tool_result' AND json_extract(payload_json,'$.call_message_id')=?2 LIMIT 1",
    )?.query_row((bid, origin), |row| Ok((row.get(0)?, row.get(1)?))).optional()?)
}

pub(super) fn tool_id(
    conn: &Connection,
    bid: BranchId,
    origin: MessageId,
) -> Result<Option<HistoryId>> {
    Ok(receipt(conn, bid, origin)?.map(|(id, _)| id))
}

fn completed_id(conn: &Connection, bid: BranchId, origin: MessageId) -> Result<Option<HistoryId>> {
    let task_id = origin.task_id();
    let inbox: Option<HistoryId> = conn.prepare_cached(
        "SELECT coalesce(consumed_by_message_id,id) FROM inbox WHERE branch_id=?1 AND idempotency_key=?2 AND kind='codemode_event'
           AND json_extract(payload_json,'$.event')='completed' AND json_extract(payload_json,'$.task_id')=?3 AND withdrawn=0 ORDER BY origin_node_id=(SELECT node_id FROM local_node WHERE id=1) DESC,id LIMIT 1",
    )?.query_row(params![bid, completion_key(origin), task_id], |row| row.get(0)).optional()?;
    if let Some(id) = inbox {
        return Ok(Some(id));
    }
    Ok(conn.prepare_cached(
        "SELECT id FROM messages WHERE branch_origin_id=?1 AND kind='external_event'
           AND json_extract(payload_json,'$.task_id')=?2 AND json_extract(payload_json,'$.event')='completed' LIMIT 1",
    )?.query_row((bid, task_id), |row| row.get(0)).optional()?)
}

pub(super) fn save_tool(
    tx: &mut DbTx<'_>,
    call: &Call,
    output: &Value,
    background: bool,
    observations: &[Observation],
) -> Result<HistoryId> {
    tx.savepoint("codemode_tool", |tx| {
        if let Some(id) = tool_id(tx, call.bid, call.id)? {
            return Ok(id);
        }
        let mut payload =
            json!({"type":"function_call_output","call_id":call.call,"output":output});
        if !background {
            invalidate(tx, call.bid, call.id)?;
            if let Some(notice) =
                crate::graph::loop_guard::loop_reminder_for_pending(tx, call.bid, call.id, output)?
            {
                // A maximal media result already occupies all protocol slots.
                // Its first text part is the standard result summary.
                if output.as_array().is_some_and(|parts| parts.len() >= 1024) {
                    payload["output"][0]["text"] =
                        crate::graph::loop_guard::attach_harness_notice(&output[0]["text"], notice);
                } else {
                    payload["output"] =
                        crate::graph::loop_guard::attach_harness_notice(output, notice);
                }
            }
        }
        store::stage_tool_result(tx, call.bid, call.id, &payload, observations, background)
            .map(HistoryId::Inbox)
    })
}

pub(super) fn invalidate(tx: &mut DbTx<'_>, bid: BranchId, origin: MessageId) -> Result<()> {
    // Pending warnings carry only text. Delivered warnings have an immutable message.
    withdraw_warnings(tx, Some((bid, origin)))?;
    Ok(())
}

fn withdraw_warnings(tx: &mut DbTx<'_>, task: Option<(BranchId, MessageId)>) -> Result<()> {
    let sql = if task.is_some() {
        "SELECT id FROM inbox WHERE origin_node_id=?1 AND kind='codemode_event' AND withdrawn=0 AND consumed_by_message_id IS NULL AND json_extract(payload_json,'$.event')='lease_warning' AND branch_id=?2 AND json_extract(payload_json,'$.task_id')=?3 LIMIT 32"
    } else {
        "SELECT id FROM inbox WHERE origin_node_id=?1 AND kind='codemode_event' AND withdrawn=0 AND consumed_by_message_id IS NULL AND json_extract(payload_json,'$.event')='lease_warning' LIMIT 32"
    };
    loop {
        let ids = {
            let mut stmt = tx.prepare_cached(sql)?;
            let mut rows = match &task {
                Some((bid, call)) => stmt.query(params![tx.node_id, bid, call.task_id()])?,
                None => stmt.query([tx.node_id])?,
            };
            let mut ids = Vec::new();
            while let Some(row) = rows.next()? {
                ids.push(row.get::<_, InboxId>(0)?);
            }
            ids
        };
        if ids.is_empty() {
            break;
        }
        for id in ids {
            store::withdraw_pending(tx, id)?;
        }
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Event {
    Message,
    LeaseWarning,
    Completed,
}

pub(super) fn message(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    origin: MessageId,
    parts: Parts<'_>,
    reads: &[Observation],
) -> Result<HistoryId> {
    let (parts, observations) = materialize(tx, origin, parts, reads, 1024)?;
    event(
        tx,
        bid,
        origin,
        Event::Message,
        &Value::Array(parts),
        true,
        &observations,
    )
}

pub(super) fn event(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    origin: MessageId,
    event: Event,
    content: &Value,
    notify: bool,
    reads: &[Observation],
) -> Result<HistoryId> {
    if (!notify && event != Event::Completed) || !content.is_array() {
        return Err(Error::internal("invalid codemode event"));
    }
    let kind = match event {
        Event::Message => "message",
        Event::LeaseWarning => "lease_warning",
        Event::Completed => "completed",
    };
    tx.savepoint("codemode_event", |tx| {
        if let Some(id) = completed_id(tx, bid, origin)? {
            return if event == Event::Completed { Ok(id) } else { Err(Error::conflict("codemode task already completed")) };
        }
        if !tx.prepare_cached(
            "SELECT 1 FROM messages WHERE id=?1 AND branch_origin_id=?2 AND kind='tool_call'
               AND json_extract(payload_json,'$.name')='codemode'",
        )?.exists((origin, bid))? {
            return Err(Error::not_found("codemode call not found in branch"));
        }
        let background = receipt(tx, bid, origin)?.map(|(_, background)| background);
        if background == Some(false) || (event == Event::Completed && background.is_none()) {
            return Err(Error::conflict("codemode event conflicts with tool delivery"));
        }
        let task_id = origin.task_id();
        let sequence: i64 = tx.prepare_cached(
            "SELECT coalesce(max(json_extract(payload_json,'$.sequence')),0)+1 FROM inbox
             WHERE branch_id=?1 AND kind='codemode_event' AND json_extract(payload_json,'$.task_id')=?2",
        )?.query_row((bid, &task_id), |row| row.get(0))?;
        if event == Event::Completed { invalidate(tx, bid, origin)?; }
        let payload = json!({"event":kind,"task_id":task_id,"sequence":sequence,"notify":notify,"content":content,"origin_node_id":tx.node_id});
        let key = (event == Event::Completed).then(|| completion_key(origin));
        let saved = store::enqueue_input_as(tx, bid, "codemode_event", &payload, reads, key.as_deref(), &media_principal(origin))?;
        let (Enqueued::Created(id) | Enqueued::Existing(id)) = saved;
        Ok(HistoryId::Inbox(id))
    })
}

pub(super) fn starting_sibling(conn: &Connection, bid: BranchId, call: MessageId) -> Result<bool> {
    Ok(conn.prepare_cached(
        "SELECT 1 FROM messages c WHERE c.branch_origin_id=?1 AND c.id!=?2 AND c.kind='tool_call'
           AND c.run_id=(SELECT run_id FROM messages WHERE id=?2) AND json_extract(c.payload_json,'$.name')='codemode'
           AND NOT EXISTS(SELECT 1 FROM inbox i WHERE i.branch_id=?1 AND i.idempotency_key='tool:'||c.id
                 AND i.kind='codemode_event' AND json_extract(i.payload_json,'$.call_message_id')=c.id)
           AND NOT EXISTS(SELECT 1 FROM messages r WHERE r.branch_origin_id=?1 AND r.kind='tool_result'
                 AND json_extract(r.payload_json,'$.call_message_id')=c.id) LIMIT 1",
    )?.exists((bid, call))?)
}

pub(super) fn completed_status_view(id: MessageId, summary: &Value, content: &[Value]) -> Value {
    let mut info = json!({
        "id": id.task_id(),
        "state": "completed",
        "status": match summary["status"].as_str() {
            Some("error") | None => "failed",
            Some(status) => status,
        }
    });
    if let Some(duration_ms) = summary.get("duration_ms").filter(|v| v.is_number()) {
        info["duration_ms"] = duration_ms.clone();
    }
    if let Some(error) = summary.get("error") {
        info["error"] = error.clone();
    }
    if let Some(message) = summary.get("message") {
        info["message"] = message.clone();
    }
    if let Some(hint) = summary.get("hint") {
        info["hint"] = hint.clone();
    }
    let mut preview = String::new();
    let attachments = content.iter().filter(|part| part["type"] != "text").count();
    let mut truncated = false;
    let texts = summary["output"]
        .as_str()
        .into_iter()
        .chain(content.iter().filter_map(|part| part["text"].as_str()));
    for text in texts {
        const LIMIT: usize = 64 * 1024;
        if !preview.is_empty() && preview.len() < LIMIT {
            preview.push('\n');
        }
        let keep = text.floor_char_boundary(LIMIT - preview.len());
        preview.push_str(&text[..keep]);
        if keep < text.len() {
            truncated = true;
            break;
        }
    }
    info["output"] = Value::String(preview);
    info["output_truncated"] = json!(truncated);
    info["attachment_count"] = json!(attachments);
    info
}

pub(super) fn task_status(
    conn: &Connection,
    bid: BranchId,
    origin: MessageId,
    fold_queued: bool,
) -> Result<Value> {
    let id = origin.task_id();
    let known = conn.prepare_cached(
        "SELECT 1 FROM messages m JOIN branches b ON b.id=m.branch_origin_id
         WHERE b.id=?1 AND b.deleted=0 AND m.id=?2 AND m.kind='tool_call' AND json_extract(m.payload_json,'$.name')='codemode'",
    )?.exists((bid, origin))?;
    if !known {
        return Ok(
            json!({"id":id,"status":"not_found","error":"unknown codemode task in this branch"}),
        );
    }
    let (wire, queued) = if let Some(mid) = completed_id(conn, bid, origin)? {
        conn.prepare_cached(
            "SELECT CASE WHEN ?2 AND consumed_by_message_id IS NULL AND json_extract(payload_json,'$.notify')=1
                    THEN json_array(json_extract(payload_json,'$.content[0]')) ELSE json_extract(payload_json,'$.content') END,
                    (?2 AND consumed_by_message_id IS NULL AND json_extract(payload_json,'$.notify')=1)
             FROM inbox WHERE id=?1 AND withdrawn=0
             UNION ALL SELECT json_extract(payload_json,'$.content'),0 FROM messages WHERE id=?1 LIMIT 1",
        )?.query_row(params![mid.as_str(), fold_queued], |row| Ok((row.get::<_, Value>(0)?, row.get::<_, bool>(1)?)))?
    } else if let Some((mid, background)) = receipt(conn, bid, origin)? {
        if background {
            return Ok(json!({"id":id,"state":"running","delivery":"background"}));
        }
        let mut payload: Value = conn.prepare_cached(
            "SELECT payload_json FROM inbox WHERE id=?1 AND withdrawn=0 UNION ALL SELECT payload_json FROM messages WHERE id=?1 LIMIT 1",
        )?.query_row([mid.as_str()], |row| row.get(0))?;
        (payload["output"].take(), false)
    } else {
        return Ok(json!({"id":id,"state":"starting"}));
    };
    let parts = wire.as_array().map(Vec::as_slice).unwrap_or_default();
    let header = wire
        .as_str()
        .or_else(|| parts.first()?["text"].as_str())
        .unwrap_or_default();
    let summary: Value = serde_json::from_str(header)
        .unwrap_or_else(|_| json!({"status":"interrupted","error":header}));
    if queued {
        let mut info = json!({"id":id,"state":"completed","status":match summary["status"].as_str() {
            Some("error") | None => "failed", Some(status) => status,
        }});
        if let Some(duration_ms) = summary.get("duration_ms").filter(|v| v.is_number()) {
            info["duration_ms"] = duration_ms.clone();
        }
        if let Some(error) = summary["error"].as_str() {
            info["error"] = json!(&error[..error.floor_char_boundary(512)]);
        }
        info["delivery"] = json!("queued");
        info["message"] =
            json!("Completion event is already queued and will be delivered in the next step.");
        return Ok(info);
    }
    Ok(completed_status_view(
        origin,
        &summary,
        parts.get(1..).unwrap_or_default(),
    ))
}

pub(super) fn pending_messages(conn: &Connection, bid: BranchId) -> Result<i64> {
    Ok(conn.prepare_cached(
        "SELECT count(*) FROM (SELECT 1 FROM inbox WHERE branch_id=? AND kind='codemode_event'
           AND consumed_by_message_id IS NULL AND json_extract(payload_json,'$.event')='message' LIMIT 128)",
    )?.query_row([bid], |row| row.get(0))?)
}

/// Resolve every output in its receipt transaction. A failed block rolls back fresh
/// upload pins before the controller substitutes a terminal text-only error.
pub(super) fn materialize(
    tx: &mut DbTx<'_>,
    origin: MessageId,
    parts: Parts<'_>,
    reads: &[Observation],
    limit: usize,
) -> Result<(Vec<Value>, Vec<Observation>)> {
    if tx.is_autocommit() {
        return Err(Error::internal(
            "codemode output requires a delivery transaction",
        ));
    }
    let principal = media_principal(origin);
    let limit = if parts.has_text_file() { 1024 } else { limit };
    tx.savepoint("codemode_parts", |tx| {
        let mut content = Vec::new();
        let mut file_reads = BTreeMap::new();
        for part in parts.iter() {
            if content.len() >= limit {
                return Err(Error::bad("too many content parts for tool delivery"));
            }
            let block = match part {
                Part::Text(text) => {
                    content.push(json!({"type":"text","text":text}));
                    continue;
                }
                Part::Upload { kind, id } => json!({"type":kind,"upload_id":id}),
                Part::VfsRef { kind, vfs_path } => {
                    let info = vfs::stat(tx, vfs_path)?
                        .ok_or_else(|| Error::not_found("VFS file not found"))?;
                    let entry = info.entry_id.ok_or_else(|| Error::bad("expected a file"))?;
                    let rev = info
                        .revision_id
                        .filter(|_| info.heads.len() == 1)
                        .ok_or_else(|| Error::conflict("select a single file revision"))?;
                    file_reads.insert(entry, rev);
                    json!({"type":kind,"entry_id":entry,"revision_id":rev})
                }
                Part::EntryRef {
                    kind,
                    entry_id,
                    revision_id,
                } => {
                    let rev = match revision_id {
                        Some(rev) => *rev,
                        None => {
                            let info = vfs::stat_by_id(tx, *entry_id)?
                                .ok_or_else(|| Error::not_found("entry not found"))?;
                            info.revision_id
                                .filter(|_| info.heads.len() == 1)
                                .ok_or_else(|| Error::conflict("select a single file revision"))?
                        }
                    };
                    file_reads.insert(*entry_id, rev);
                    json!({"type":kind,"entry_id":entry_id,"revision_id":rev})
                }
                Part::BlobRef {
                    kind,
                    owner_kind,
                    owner_id,
                    slot,
                    blob_hash,
                    mime,
                    filename,
                } => {
                    let mut p = json!({
                        "type": kind,
                        "source": {"owner_kind": owner_kind, "owner_id": owner_id, "slot": slot},
                    });
                    if let Some(h) = blob_hash {
                        p["blob_hash"] = json!(h);
                    }
                    if let Some(m) = mime {
                        p["mime_type"] = json!(m);
                    }
                    if let Some(f) = filename {
                        p["filename"] = json!(f);
                    }
                    if *owner_kind == BlobOwnerKind::Revision {
                        let rev: RevisionId = owner_id.parse().map_err(Error::bad)?;
                        let entry: EntryId = tx
                            .prepare_cached("SELECT entry_id FROM entry_revisions WHERE id=?")?
                            .query_row([rev], |r| r.get(0))
                            .optional()?
                            .ok_or_else(|| Error::not_found("output revision not found"))?;
                        file_reads.insert(entry, rev);
                    }
                    p
                }
                Part::Bytes {
                    kind,
                    mime,
                    filename,
                    blob,
                } => {
                    let id = media::save_prepared_upload(tx, blob, mime, filename, &principal)?;
                    json!({"type":kind,"upload_id":id})
                }
            };
            media::resolve_part(tx, &block, &principal)?;
            content.push(block);
        }
        let mut observations = reads.to_vec();
        for obs in &mut observations {
            if obs.target_kind == "entry"
                && let Ok(id) = obs.target_id.parse::<EntryId>()
                && let Some(rev) = file_reads.remove(&id)
                && obs.seen_revision_id != rev.as_str()
            {
                *obs = resources::file_read_observation(id, rev, &[rev], false);
            }
        }
        for (id, rev) in file_reads {
            observations.push(resources::file_read_observation(id, rev, &[rev], false));
        }
        graph::encode_observations(&observations)?;
        Ok((content, observations))
    })
}

pub(in crate::store) fn recover(tx: &mut DbTx<'_>) -> Result<()> {
    withdraw_warnings(tx, None)?;
    // A committed detach receipt always has a durable inbox row, even after it is
    // promoted to a message. Iterate a bounded page while each completion removes
    // one candidate, so a restart cannot materialize an entire task history.
    loop {
        let missing = tx.prepare_cached("SELECT i.branch_id,json_extract(i.payload_json,'$.call_message_id') FROM inbox i JOIN branches b ON b.id=i.branch_id
            WHERE b.deleted=0 AND i.kind='codemode_event' AND json_extract(i.payload_json,'$.background')=1
            AND json_extract(i.payload_json,'$.origin_node_id')=?
            AND NOT EXISTS(SELECT 1 FROM inbox done WHERE done.branch_id=i.branch_id AND done.idempotency_key='cm:cm_'||substr(json_extract(i.payload_json,'$.call_message_id'),5)||':completed')
            AND NOT EXISTS(SELECT 1 FROM messages done WHERE done.branch_origin_id=i.branch_id AND done.kind='external_event' AND json_extract(done.payload_json,'$.task_id')='cm_'||substr(json_extract(i.payload_json,'$.call_message_id'),5) AND json_extract(done.payload_json,'$.event')='completed') LIMIT 64")?
            .query_map([tx.node_id],|r| Ok((r.get::<_,BranchId>(0)?,r.get::<_,MessageId>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
        if missing.is_empty() {
            break;
        }
        for (bid, origin) in missing {
            let summary = json!({"id":origin.task_id(),"status":"interrupted","error":"Daemon restarted; result unknown."});
            let content = json!([{"type":"text","text":summary.to_string()}]);
            event(tx, bid, origin, Event::Completed, &content, true, &[])?;
            tx.set_branch_durable_status(bid, "paused", "daemon restarted", crate::utc::now_ms())?;
        }
    }
    loop {
        let branches = tx.prepare_cached("SELECT b.id FROM branches b WHERE b.deleted=0 AND coalesce(b.local_status,b.status)='idle'
            AND EXISTS(SELECT 1 FROM inbox i WHERE i.branch_id=b.id AND i.kind='codemode_event' AND i.withdrawn=0 AND i.consumed_by_message_id IS NULL AND json_extract(i.payload_json,'$.notify')=1 AND json_extract(i.payload_json,'$.origin_node_id')=?) LIMIT 64")?
            .query_map([tx.node_id],|r| r.get::<_,BranchId>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
        if branches.is_empty() {
            break;
        }
        for bid in branches {
            tx.set_branch_durable_status(
                bid,
                "paused",
                "daemon restarted with pending codemode events",
                crate::utc::now_ms(),
            )?;
        }
    }
    Ok(())
}

const TRUNCATED_TOOL_ERROR: &str = "Tool call arguments were truncated by max_output_tokens before completion and were NOT executed. Split the script or reduce output size and retry.";

fn call_id(item: &Value) -> Result<&str> {
    item["call_id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::internal("missing call_id"))
}

impl Db {
    pub(crate) async fn record_tool_call(
        &self,
        bid: BranchId,
        run_gen: u64,
        llm_call_id: RunId,
        expected_head: Option<MessageId>,
        item: Value,
    ) -> Result<Option<MessageId>> {
        self.write_for_run(
            bid,
            run_gen,
            move |conn| {
                store::check_head_commit(conn, bid, Some(expected_head))?;
                let sql = "SELECT payload_json FROM messages WHERE run_id=? AND kind='tool_call'
                           AND json_extract(payload_json,'$.call_id')=? LIMIT 1";
                let existing: Option<Value> = conn
                    .query_row(sql, (llm_call_id, call_id(&item)?), |r| r.get(0))
                    .optional()?;
                if let Some(saved) = existing {
                    if saved["name"] != item["name"] || saved["arguments"] != item["arguments"] {
                        return Err(Error::internal(
                            "model reused call_id for a different tool call",
                        ));
                    }
                    return Ok(None);
                }
                let (id, _) = store::add_context_item_at(
                    conn,
                    bid,
                    "tool_call",
                    &item,
                    llm_call_id,
                    Some(expected_head),
                )?;
                Ok(Some(id))
            },
            move |s, id| {
                if let Some(id) = id {
                    s.item_saved(bid, id)?;
                }
                Ok(id)
            },
        )
        .await
    }
    pub(crate) async fn settle_truncated_tool(
        &self,
        bid: BranchId,
        run_gen: u64,
        llm_call_id: RunId,
        expected_head: Option<MessageId>,
        item: Value,
    ) -> Result<Option<MessageId>> {
        let call = call_id(&item)?.to_owned();
        self.write_for_run(
            bid,
            run_gen,
            move |conn| {
                store::check_head_commit(conn, bid, Some(expected_head))?;
                let existing: Option<MessageId> = conn
                    .query_row(
                        "SELECT id FROM messages WHERE run_id=? AND kind='tool_call'
                             AND json_extract(payload_json,'$.call_id')=? LIMIT 1",
                        (llm_call_id, &call),
                        |r| r.get(0),
                    )
                    .optional()?;
                let (call_item_id, created_call) = if let Some(id) = existing {
                    (id, false)
                } else {
                    let (id, _) = store::add_context_item_at(
                        conn,
                        bid,
                        "tool_call",
                        &item,
                        llm_call_id,
                        Some(expected_head),
                    )?;
                    (id, true)
                };
                let err_output = Value::String(
                    json!({"status": "error", "error": TRUNCATED_TOOL_ERROR}).to_string(),
                );
                let origin = Call {
                    delegation: crate::delegation::current()?,
                    bid,
                    id: call_item_id,
                    call,
                };
                let out_id = origin.save(conn, &err_output, false, &[])?;
                Ok((call_item_id, created_call, out_id))
            },
            move |s, (id, created, out_id)| {
                if created {
                    s.item_saved(bid, id)?;
                }
                s.item_saved(bid, out_id)?;
                Ok(if created { Some(id) } else { expected_head })
            },
        )
        .await
    }
}
