use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use super::output::{Part, Parts};
use crate::{
    Error, Result,
    cluster::ledger::{next_origin_seq, on_item_inserted, session_scope},
    id::{ItemId, SessionId},
    media,
    store::DbTx,
};

pub fn tool_id(conn: &Connection, sid: SessionId, original: ItemId) -> Result<Option<ItemId>> {
    Ok(conn
        .prepare_cached(
            "SELECT id FROM items INDEXED BY items_by_target WHERE session_id=? AND kind='function_call_output' AND target_id=? ORDER BY id LIMIT 1",
        )?
        .query_row((sid, original), |r| r.get(0))
        .optional()?)
}

pub fn completed_id(conn: &Connection, sid: SessionId, origin: ItemId) -> Result<Option<ItemId>> {
    Ok(conn
        .prepare_cached(
            "SELECT id FROM items WHERE session_id=? AND kind='codemode_event'
         AND codemode_call_item_id=? AND json_extract(payload,'$.event')='completed'",
        )?
        .query_row((sid, origin), |r| r.get(0))
        .optional()?)
}

// All writes for one delivery share the caller's transaction. The controller publishes
// the returned item ID only after that transaction commits.
pub fn tool(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    original: ItemId,
    call: &str,
    output: &Value,
    background: bool,
) -> Result<ItemId> {
    let delivery = if background { Delivery::Background } else { Delivery::Foreground };
    write_tool(tx, sid, original, call, output, delivery)
}

enum Delivery {
    Foreground,
    Background,
    PendingForeground,
}

pub(super) fn finish_pending(tx: &mut DbTx<'_>, call: &super::Call, output: &Value) -> Result<ItemId> {
    write_tool(tx, call.sid, call.id, &call.call, output, Delivery::PendingForeground)
}

fn write_tool(tx: &mut DbTx<'_>, sid: SessionId, original: ItemId, call: &str, output: &Value, delivery: Delivery) -> Result<ItemId> {
    let background = matches!(delivery, Delivery::Background);
    tx.savepoint("codemode_tool", |tx| {
        if matches!(delivery, Delivery::PendingForeground) {
            // Completion has checked tool_id. Preserve the tombstone's origin
            // sequence before the result, including for cluster replay.
            invalidate_only(tx, sid, original)?;
        } else if let Some(id) = tool_id(tx, sid, original)? {
            return Ok(id);
        }
        let id = ItemId::new()?;
        let final_output = if !background
            && let Some(notice) = crate::store::loop_reminder_for_pending(tx, sid, original, output)?
        {
            std::borrow::Cow::Owned(crate::store::attach_harness_notice(output, notice))
        } else {
            std::borrow::Cow::Borrowed(output)
        };
        let payload =
            json!({"type":"function_call_output","call_id":call,"output":final_output.as_ref()});
        let origin_seq = next_origin_seq(tx, &session_scope(sid), tx.node_id)?;
        let inserted: ItemId = tx
            .prepare_cached(
                "INSERT INTO items(id,session_id,kind,payload,target_id,codemode_call_item_id,origin_node_id,origin_seq)
                 SELECT ?6,session_id,'function_call_output',?4,id,?5,?7,?8 FROM items
                 WHERE session_id=?1 AND id=?2 AND kind='function_call' AND json_extract(payload,'$.call_id')=?3
                 RETURNING id",
            )?
            .query_row(
                params![
                    sid,
                    original,
                    call,
                    payload,
                    background.then_some(original),
                    id,
                    tx.node_id,
                    origin_seq
                ],
                |r| r.get(0),
            )?;
        on_item_inserted(
            tx,
            sid,
            inserted,
            "function_call_output",
            &payload,
            Some(original),
        )?;
        if matches!(delivery, Delivery::Foreground) {
            invalidate_only(tx, sid, original)?;
        }
        tx.stage_session(sid);
        Ok(inserted)
    })
}

fn invalidate_warning_ids(tx: &mut DbTx<'_>, items: &[(SessionId, ItemId)]) -> Result<usize> {
    if items.is_empty() {
        return Ok(0);
    }
    let mut exists_stmt = tx.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM invalidated_warnings WHERE item_id=?1)",
    )?;
    let mut ins_stmt = tx.prepare_cached(
        "INSERT INTO invalidated_warnings(item_id, session_id, origin_node_id, origin_seq)
         VALUES(?1, ?2, ?3, ?4)
         ON CONFLICT(item_id, origin_node_id) DO NOTHING",
    )?;
    let mut del_stmt =
        tx.prepare_cached("DELETE FROM pending_inputs WHERE session_id=?1 AND item_id=?2")?;
    let mut inserted = 0usize;
    let mut touched = Vec::new();
    for &(sid, item_id) in items {
        let already: bool = exists_stmt.query_row([item_id], |r| r.get(0))?;
        del_stmt.execute(params![sid, item_id])?;
        if !already {
            let origin_seq = next_origin_seq(tx, &session_scope(sid), tx.node_id)?;
            if ins_stmt.execute(params![item_id, sid, tx.node_id, origin_seq])? > 0 {
                inserted += 1;
                if touched.last() != Some(&sid) {
                    touched.push(sid);
                }
            }
        }
    }
    drop((exists_stmt, ins_stmt, del_stmt));
    for sid in touched {
        tx.stage_session(sid);
    }
    Ok(inserted)
}

fn invalidate_only(tx: &mut DbTx<'_>, sid: SessionId, origin: ItemId) -> Result<usize> {
    let items = {
        let mut stmt = tx.prepare_cached(
            "SELECT i.id FROM pending_inputs p
             JOIN items i ON i.id=p.item_id
             WHERE p.session_id=?1 AND p.kind='codemode_event'
               AND i.codemode_call_item_id=?2 AND json_extract(i.payload,'$.event')='lease_warning'
             ORDER BY i.id",
        )?;
        stmt.query_map(params![sid, origin], |r| Ok((sid, r.get::<_, ItemId>(0)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    invalidate_warning_ids(tx, &items)
}

pub fn invalidate(tx: &mut DbTx<'_>, sid: SessionId, origin: ItemId) -> Result<()> {
    tx.savepoint("codemode_invalidate", |tx| {
        invalidate_only(tx, sid, origin)?;
        Ok(())
    })
}

pub(super) enum Event<'a> {
    Message(&'a Value),
    LeaseWarning,
    Completed,
}

pub(super) fn message(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    origin: ItemId,
    parts: Parts<'_>,
) -> Result<ItemId> {
    let (content, modalities) = materialize_checked(tx, sid, parts)?;
    event(tx, sid, origin, Event::Message(&modalities), &content, true)
}

pub(super) fn event(
    tx: &mut DbTx<'_>,
    sid: SessionId,
    origin: ItemId,
    event: Event<'_>,
    content: &Value,
    notify: bool,
) -> Result<ItemId> {
    let kind = match event {
        Event::Message(_) => "message",
        Event::LeaseWarning => "lease_warning",
        Event::Completed => "completed",
    };
    if (!notify && kind != "completed") || !content.is_array() {
        return Err(Error::internal("invalid codemode event"));
    }
    tx.savepoint("codemode_event", |tx| {
        if matches!(event, Event::Completed) {
            invalidate_only(tx, sid, origin)?;
        }
        if let Some(id) = completed_id(tx, sid, origin)? {
            if kind != "completed" {
                return Err(Error::conflict("codemode task already completed"));
            }
            return Ok(id);
        }
        let background: Option<bool> = tx
            .prepare_cached(
                "SELECT codemode_call_item_id IS NOT NULL FROM items
             WHERE session_id=? AND kind='function_call_output' AND target_id=?",
            )?
            .query_row((sid, origin), |row| row.get(0))
            .optional()?;
        if background == Some(false) || (kind == "completed" && background.is_none()) {
            return Err(Error::conflict(
                "codemode event conflicts with tool delivery",
            ));
        }
        if let Event::Message(modalities) = event {
            // The event envelope adds a text block to the already checked content.
            media::require(modalities, "text")?;
        }
        let sequence: i64 = tx
            .prepare_cached(
                "SELECT coalesce(max(json_extract(payload,'$.sequence')),0)+1 FROM items
             WHERE codemode_call_item_id=? AND kind='codemode_event'",
            )?
            .query_row([origin], |r| r.get(0))?;
        let id = ItemId::new()?;
        let payload = json!({"event":kind,"task_id":origin.task_id(),"sequence":sequence,"notify":notify,"content":content});
        let origin_seq = next_origin_seq(tx, &session_scope(sid), tx.node_id)?;
        let inserted: ItemId = tx
            .prepare_cached(
                "INSERT INTO items(id,session_id,kind,payload,codemode_call_item_id,origin_node_id,origin_seq)
                 SELECT ?4,session_id,'codemode_event',?3,id,?5,?6 FROM items
                 WHERE session_id=?1 AND id=?2 AND kind='function_call' AND json_extract(payload,'$.name')='codemode'
                 RETURNING id",
            )?
            .query_row(
                params![sid, origin, payload, id, tx.node_id, origin_seq],
                |r| r.get(0),
            )?;
        on_item_inserted(tx, sid, inserted, "codemode_event", &payload, None)?;
        tx.stage_session(sid);
        Ok(inserted)
    })
}

pub fn starting_sibling(conn: &Connection, sid: SessionId, call: ItemId) -> Result<bool> {
    Ok(conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM items c INDEXED BY items_by_llm_call WHERE c.session_id=?1 AND c.id!=?2
         AND c.llm_call_id=(SELECT llm_call_id FROM items WHERE id=?2)
         AND c.kind='function_call' AND json_extract(c.payload,'$.name')='codemode'
         AND NOT EXISTS(SELECT 1 FROM items r INDEXED BY items_by_target WHERE r.kind='function_call_output' AND r.target_id=c.id))",
    )?.query_row((sid, call), |r| r.get(0))?)
}

pub fn completed_status_view(id: ItemId, summary: &Value, content: &[Value]) -> Value {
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

pub fn task_status(conn: &Connection, sid: SessionId, origin: ItemId, fold_queued: bool) -> Result<Value> {
    let id = origin.task_id();
    let row: Option<(Option<Value>, Option<Value>, bool)> = conn.prepare_cached(
        "WITH result AS (
           SELECT r.payload AS receipt, e.payload AS event,
                  (?3 AND e.id IS NOT NULL AND EXISTS(
                      SELECT 1 FROM pending_inputs p WHERE p.session_id=c.session_id AND p.item_id=e.id
                  )) AS queued
           FROM items c JOIN sessions s ON s.id=c.session_id
           LEFT JOIN items r ON r.kind='function_call_output' AND r.target_id=c.id AND r.codemode_call_item_id IS NULL
           LEFT JOIN items e ON e.kind='codemode_event' AND e.codemode_call_item_id=c.id AND json_extract(e.payload,'$.event')='completed'
           WHERE c.session_id=?1 AND c.id=?2 AND s.deleted=0 AND c.kind='function_call' AND json_extract(c.payload,'$.name')='codemode'
         ) SELECT receipt, CASE WHEN queued THEN json_array(json_extract(event,'$.content[0]'))
                                ELSE json_extract(event,'$.content') END, coalesce(queued,0) FROM result",
    )?.query_row((sid, origin, fold_queued), |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).optional()?;
    let Some((receipt, content, queued)) = row else {
        return Ok(
            json!({"id":id,"status":"not_found","error":"unknown codemode task in this session"}),
        );
    };
    let wire = match (receipt, content) {
        (Some(mut receipt), _) => receipt["output"].take(),
        (None, Some(content)) => content,
        (None, None) => return Ok(json!({"id":id,"state":"starting"})),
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
    Ok(completed_status_view(origin, &summary, parts.get(1..).unwrap_or_default()))
}

// Pre-existing records can come from older importers. Only remember positive proofs:
// a reused rowid is either a checked new message or is excluded by the partial indexes.
#[derive(Default)]
pub struct PendingMessageCache {
    legacy_end: i64,
    verified: std::collections::HashSet<i64>,
}

impl PendingMessageCache {
    pub fn open(conn: &Connection) -> Result<Self> {
        Ok(Self {
            legacy_end: conn
                .query_row("SELECT coalesce(max(rowid),0) FROM items", [], |r| r.get(0))?,
            verified: Default::default(),
        })
    }
}

pub fn pending_messages(
    conn: &Connection,
    sid: SessionId,
    cache: &mut PendingMessageCache,
) -> Result<usize> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT i.rowid FROM pending_inputs p
             JOIN items i ON i.id=p.item_id
             WHERE p.session_id=?1 AND p.kind='codemode_event'
               AND CASE WHEN i.kind='codemode_event' AND i.codemode_call_item_id IS NOT NULL
                             AND i.session_id=p.session_id AND i.target_id IS NULL THEN
                   NOT EXISTS (SELECT 1 FROM items e INDEXED BY codemode_completed
                               WHERE e.kind='codemode_event' AND json_extract(e.payload,'$.event')='completed'
                                 AND e.codemode_call_item_id=i.codemode_call_item_id AND e.rowid=i.rowid)
                   AND NOT EXISTS (SELECT 1 FROM items w INDEXED BY codemode_warnings
                                   WHERE w.kind='codemode_event' AND json_extract(w.payload,'$.event')='lease_warning'
                                     AND w.codemode_call_item_id=i.codemode_call_item_id AND w.id=i.id)
                 ELSE json_extract(i.payload,'$.event')='message' END",
        )?;
    let mut rows = stmt.query([sid])?;
    let mut count = 0;
    let mut check = conn.prepare_cached(
        "SELECT json_extract(payload,'$.event') IS 'message' FROM items WHERE rowid=?",
    )?;
    while let Some(row) = rows.next()? {
        let id = row.get(0)?;
        if id <= cache.legacy_end && !cache.verified.contains(&id) {
            if !check.query_row([id], |r| r.get::<_, bool>(0))? {
                continue;
            }
            if cache.verified.len() == 2048 {
                cache.verified.clear();
            }
            cache.verified.insert(id);
        }
        count += 1;
    }
    Ok(count)
}

// An archived model still has a declared input shape. Its queued output survives until
// a user selects an available model; that selection checks the pending content again.
fn modalities_and_protocol(
    conn: &Connection,
    sid: SessionId,
) -> Result<(Value, crate::model::Protocol)> {
    Ok(conn
        .prepare_cached(
            "SELECT m.input_modalities, p.protocol
             FROM sessions s
             JOIN llm_models m ON m.id=s.model_id
             JOIN llm_providers p ON p.id=m.provider_id
             WHERE s.id=?",
        )?
        .query_row([sid], |r| Ok((r.get(0)?, r.get(1)?)))?)
}

pub(super) fn materialize(conn: &Connection, sid: SessionId, parts: Parts<'_>) -> Result<Value> {
    Ok(materialize_checked(conn, sid, parts)?.0)
}

fn materialize_checked(
    conn: &Connection,
    sid: SessionId,
    parts_in: Parts<'_>,
) -> Result<(Value, Value)> {
    if conn.is_autocommit() {
        return Err(Error::internal(
            "codemode output requires a delivery transaction",
        ));
    }
    // A client error can be converted to a text-only terminal status in the same
    // outer transaction. Roll back any attachments created before that error.
    conn.execute_batch("SAVEPOINT codemode_blocks")?;
    let result = (|| {
        let iter = parts_in.iter();
        let mut parts = Vec::with_capacity(iter.size_hint().1.unwrap_or(0));
        for part in iter {
            let block = match part {
                Part::Text(text) => json!({"type":"text","text":text}),
                Part::Attachment { kind, id } => json!({"type":kind,"attachment_id":id}),
                Part::Bytes {
                    kind,
                    mime,
                    data,
                    hash,
                } => {
                    let mime = media::attachment_mime(mime)?;
                    if mime.type_().as_str() != kind {
                        return Err(Error::bad(format!(
                            "{kind} block cannot contain MIME {mime}"
                        )));
                    }
                    let id = media::save_attachment(conn, &mime, data, hash)?;
                    json!({"type":kind,"attachment_id":id})
                }
            };
            parts.push(block);
        }
        let content = Value::Array(parts);
        let (modalities, protocol) = modalities_and_protocol(conn, sid)?;
        media::check_parts(conn, &content, protocol, &modalities)?;
        Ok((content, modalities))
    })();
    if result.is_err() {
        conn.execute_batch("ROLLBACK TO codemode_blocks")?;
    }
    conn.execute_batch("RELEASE codemode_blocks")?;
    result
}

pub fn recover(tx: &mut DbTx<'_>) -> Result<()> {
    let local_node_id = tx.node_id.to_owned();
    // Foreground tasks may have emitted lease warnings too. No lease survives a restart.
    let warning_candidates = {
        let mut stmt = tx.prepare(
            "SELECT p.session_id, p.item_id
             FROM pending_inputs p
             JOIN items i ON i.id=p.item_id
             JOIN sessions s ON s.id=p.session_id
             WHERE s.deleted=0
               AND p.kind='codemode_event'
               AND json_extract(i.payload,'$.event')='lease_warning'
               AND coalesce(i.origin_node_id, ?1) = ?1
             ORDER BY p.session_id, p.item_id",
        )?;
        stmt.query_map([&local_node_id], |r| {
            Ok((r.get::<_, SessionId>(0)?, r.get::<_, ItemId>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?
    };
    if !warning_candidates.is_empty() {
        tx.savepoint("recover_warnings", |tx| {
            invalidate_warning_ids(tx, &warning_candidates)?;
            Ok(())
        })?;
    }

    let missing = {
        let mut receipts = tx.prepare(
            "SELECT r.session_id, r.codemode_call_item_id
             FROM items r INDEXED BY codemode_receipts
             JOIN sessions s ON s.id=r.session_id
             WHERE s.deleted=0
               AND r.kind='function_call_output'
               AND r.codemode_call_item_id IS NOT NULL
               AND NOT EXISTS (SELECT 1 FROM items e WHERE e.kind='codemode_event'
                               AND e.codemode_call_item_id=r.codemode_call_item_id
                               AND json_extract(e.payload,'$.event')='completed')
               AND coalesce(r.origin_node_id, ?1) = ?1
             ORDER BY r.id",
        )?;
        receipts
            .query_map([&local_node_id], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<Vec<(SessionId, ItemId)>>>()?
    };
    for (sid, origin) in missing {
        tx.savepoint("recover_receipt", |tx| {
            let status = json!({"id":origin.task_id(),"status":"interrupted","error":"Daemon restarted; result unknown."});
            let content = json!([{"type":"text","text":status.to_string()}]);
            event(tx, sid, origin, Event::Completed, &content, true)?;
            let now = chrono::Utc::now().timestamp_millis();
            tx.set_session_durable_status(sid, "paused", "daemon restarted", now)?;
            Ok(())
        })?;
    }

    // A crash after committing an event can precede the idle worker's wake-up.
    let pending_sids = {
        let mut stmt = tx.prepare(
            "SELECT id FROM sessions WHERE coalesce(local_status, status)='idle' AND deleted=0 AND EXISTS (
                 SELECT 1 FROM pending_inputs p JOIN items i ON i.id=p.item_id
                 WHERE p.session_id=sessions.id AND p.kind='codemode_event'
                   AND coalesce(i.origin_node_id, ?1) = ?1
             )",
        )?;
        stmt.query_map([&local_node_id], |r| r.get::<_, SessionId>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for sid in pending_sids {
        tx.savepoint("recover_pending", |tx| {
            let now = chrono::Utc::now().timestamp_millis();
            tx.set_session_durable_status(
                sid,
                "paused",
                "daemon restarted with pending codemode events",
                now,
            )?;
            Ok(())
        })?;
    }
    Ok(())
}
