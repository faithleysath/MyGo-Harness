use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use super::output::{Part, Parts};
use crate::{
    Error, Result,
    cluster::ledger::{GRAPH_SCOPE, next_origin_seq, on_item_inserted, touch_branch_body},
    id::{BranchId, ItemId},
    media,
    store::DbTx,
};

pub fn tool_id(conn: &Connection, bid: BranchId, original: ItemId) -> Result<Option<ItemId>> {
    Ok(conn
        .prepare_cached(
            "SELECT id FROM items INDEXED BY items_by_target WHERE branch_id=? AND kind='function_call_output' AND target_id=? ORDER BY id LIMIT 1",
        )?
        .query_row((bid, original), |r| r.get(0))
        .optional()?)
}

pub fn completed_id(conn: &Connection, bid: BranchId, origin: ItemId) -> Result<Option<ItemId>> {
    Ok(conn
        .prepare_cached(
            "SELECT id FROM items WHERE branch_id=? AND kind='codemode_event'
         AND codemode_call_item_id=? AND json_extract(payload,'$.event')='completed'",
        )?
        .query_row((bid, origin), |r| r.get(0))
        .optional()?)
}

// All writes for one delivery share the caller's transaction. The controller publishes
// the returned item ID only after that transaction commits.
pub fn tool(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    original: ItemId,
    call: &str,
    output: &Value,
    background: bool,
) -> Result<ItemId> {
    let delivery = if background {
        Delivery::Background
    } else {
        Delivery::Foreground
    };
    write_tool(tx, bid, original, call, output, delivery)
}

enum Delivery {
    Foreground,
    Background,
    PendingForeground,
}

pub(super) fn finish_pending(
    tx: &mut DbTx<'_>,
    call: &super::Call,
    output: &Value,
) -> Result<ItemId> {
    write_tool(
        tx,
        call.bid,
        call.id,
        &call.call,
        output,
        Delivery::PendingForeground,
    )
}

fn write_tool(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    original: ItemId,
    call: &str,
    output: &Value,
    delivery: Delivery,
) -> Result<ItemId> {
    let background = matches!(delivery, Delivery::Background);
    tx.savepoint("codemode_tool", |tx| {
        if matches!(delivery, Delivery::PendingForeground) {
            // Completion has checked tool_id. Preserve the tombstone's origin
            // sequence before the result, including for cluster replay.
            invalidate_only(tx, bid, original)?;
        } else if let Some(id) = tool_id(tx, bid, original)? {
            return Ok(id);
        }
        let id = ItemId::new()?;
        let final_output = if !background
            && let Some(notice) = crate::store::loop_reminder_for_pending(tx, bid, original, output)?
        {
            std::borrow::Cow::Owned(crate::store::attach_harness_notice(output, notice))
        } else {
            std::borrow::Cow::Borrowed(output)
        };
        let payload =
            json!({"type":"function_call_output","call_id":call,"output":final_output.as_ref()});
        let origin_seq = next_origin_seq(tx, GRAPH_SCOPE, tx.node_id)?;
        let inserted: ItemId = tx
            .prepare_cached(
                "INSERT INTO items(id,branch_id,kind,payload,target_id,codemode_call_item_id,origin_node_id,origin_seq)
                 SELECT ?6,branch_id,'function_call_output',?4,id,?5,?7,?8 FROM items
                 WHERE branch_id=?1 AND id=?2 AND kind='function_call' AND json_extract(payload,'$.call_id')=?3
                 RETURNING id",
            )?
            .query_row(
                params![
                    bid,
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
            bid,
            inserted,
            "function_call_output",
            &payload,
            Some(original),
        )?;
        if matches!(delivery, Delivery::Foreground) {
            invalidate_only(tx, bid, original)?;
        }
        touch_branch_body(tx, bid)?;
        tx.stage_graph();
        Ok(inserted)
    })
}

fn invalidate_warning_ids(tx: &mut DbTx<'_>, items: &[(BranchId, ItemId)]) -> Result<usize> {
    if items.is_empty() {
        return Ok(0);
    }
    let mut exists_stmt =
        tx.prepare_cached("SELECT EXISTS(SELECT 1 FROM invalidated_warnings WHERE item_id=?1)")?;
    let mut ins_stmt = tx.prepare_cached(
        "INSERT INTO invalidated_warnings(item_id, origin_node_id, origin_seq)
         VALUES(?1, ?2, ?3)
         ON CONFLICT(item_id, origin_node_id) DO NOTHING",
    )?;
    let mut del_stmt =
        tx.prepare_cached("DELETE FROM pending_inputs WHERE branch_id=?1 AND item_id=?2")?;
    let mut inserted = 0usize;
    let mut touched = Vec::new();
    for &(bid, item_id) in items {
        let already: bool = exists_stmt.query_row([item_id], |r| r.get(0))?;
        del_stmt.execute(params![bid, item_id])?;
        if !already {
            let origin_seq = next_origin_seq(tx, GRAPH_SCOPE, tx.node_id)?;
            if ins_stmt.execute(params![item_id, tx.node_id, origin_seq])? > 0 {
                inserted += 1;
                if touched.last() != Some(&bid) {
                    touched.push(bid);
                }
            }
        }
    }
    drop((exists_stmt, ins_stmt, del_stmt));
    for bid in touched {
        touch_branch_body(tx, bid)?;
        tx.stage_graph();
    }
    Ok(inserted)
}

fn invalidate_only(tx: &mut DbTx<'_>, bid: BranchId, origin: ItemId) -> Result<usize> {
    let items = {
        let mut stmt = tx.prepare_cached(
            "SELECT i.id FROM pending_inputs p
             JOIN items i ON i.id=p.item_id
             WHERE p.branch_id=?1 AND p.kind='codemode_event'
               AND i.codemode_call_item_id=?2 AND json_extract(i.payload,'$.event')='lease_warning'
             ORDER BY p.item_id",
        )?;
        stmt.query_map(params![bid, origin], |r| Ok((bid, r.get::<_, ItemId>(0)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    invalidate_warning_ids(tx, &items)
}

pub fn invalidate(tx: &mut DbTx<'_>, bid: BranchId, origin: ItemId) -> Result<()> {
    tx.savepoint("codemode_invalidate", |tx| {
        invalidate_only(tx, bid, origin)?;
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
    bid: BranchId,
    origin: ItemId,
    parts: Parts<'_>,
) -> Result<ItemId> {
    let (content, modalities) = materialize_checked(tx, bid, parts)?;
    event(tx, bid, origin, Event::Message(&modalities), &content, true)
}

pub(super) fn event(
    tx: &mut DbTx<'_>,
    bid: BranchId,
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
            invalidate_only(tx, bid, origin)?;
        }
        if let Some(id) = completed_id(tx, bid, origin)? {
            if kind != "completed" {
                return Err(Error::conflict("codemode task already completed"));
            }
            return Ok(id);
        }
        let background: Option<bool> = tx
            .prepare_cached(
                "SELECT codemode_call_item_id IS NOT NULL FROM items
             WHERE branch_id=? AND kind='function_call_output' AND target_id=?",
            )?
            .query_row((bid, origin), |row| row.get(0))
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
        let origin_seq = next_origin_seq(tx, GRAPH_SCOPE, tx.node_id)?;
        let inserted: ItemId = tx
            .prepare_cached(
                "INSERT INTO items(id,branch_id,kind,payload,codemode_call_item_id,origin_node_id,origin_seq)
                 SELECT ?4,branch_id,'codemode_event',?3,id,?5,?6 FROM items
                 WHERE branch_id=?1 AND id=?2 AND kind='function_call' AND json_extract(payload,'$.name')='codemode'
                 RETURNING id",
            )?
            .query_row(
                params![bid, origin, payload, id, tx.node_id, origin_seq],
                |r| r.get(0),
            )?;
        on_item_inserted(tx, bid, inserted, "codemode_event", &payload, None)?;
        touch_branch_body(tx, bid)?;
        tx.stage_graph();
        Ok(inserted)
    })
}

pub fn starting_sibling(conn: &Connection, bid: BranchId, call: ItemId) -> Result<bool> {
    Ok(conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM items c INDEXED BY items_by_llm_call WHERE c.branch_id=?1 AND c.id!=?2
         AND c.llm_call_id=(SELECT llm_call_id FROM items WHERE id=?2)
         AND c.kind='function_call' AND json_extract(c.payload,'$.name')='codemode'
         AND NOT EXISTS(SELECT 1 FROM items r INDEXED BY items_by_target WHERE r.kind='function_call_output' AND r.target_id=c.id))",
    )?.query_row((bid, call), |r| r.get(0))?)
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

pub fn task_status(
    conn: &Connection,
    bid: BranchId,
    origin: ItemId,
    fold_queued: bool,
) -> Result<Value> {
    let id = origin.task_id();
    let row: Option<(Option<Value>, Option<Value>, bool)> = conn.prepare_cached(
        "WITH result AS (
           SELECT r.payload AS receipt, e.payload AS event,
                  (?3 AND e.id IS NOT NULL AND EXISTS(
                      SELECT 1 FROM pending_inputs p WHERE p.branch_id=c.branch_id AND p.item_id=e.id
                  )) AS queued
           FROM items c JOIN branches b ON b.id=c.branch_id
           LEFT JOIN items r ON r.kind='function_call_output' AND r.target_id=c.id AND r.codemode_call_item_id IS NULL
           LEFT JOIN items e ON e.kind='codemode_event' AND e.codemode_call_item_id=c.id AND json_extract(e.payload,'$.event')='completed'
           WHERE c.branch_id=?1 AND c.id=?2 AND b.deleted=0 AND c.kind='function_call' AND json_extract(c.payload,'$.name')='codemode'
         ) SELECT receipt, CASE WHEN queued THEN json_array(json_extract(event,'$.content[0]'))
                                ELSE json_extract(event,'$.content') END, coalesce(queued,0) FROM result",
    )?.query_row((bid, origin, fold_queued), |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).optional()?;
    let Some((receipt, content, queued)) = row else {
        return Ok(
            json!({"id":id,"status":"not_found","error":"unknown codemode task in this branch"}),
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
    Ok(completed_status_view(
        origin,
        &summary,
        parts.get(1..).unwrap_or_default(),
    ))
}

pub fn pending_messages(conn: &Connection, bid: BranchId) -> Result<i64> {
    Ok(conn
        .prepare_cached(
            "SELECT count(*) FROM pending_inputs p
             WHERE p.branch_id=?1 AND p.kind='codemode_event'
               AND EXISTS (
                   SELECT 1 FROM items i INDEXED BY codemode_messages
                   WHERE i.id=p.item_id
                     AND i.kind='codemode_event'
                     AND json_extract(i.payload,'$.event')='message'
               )",
        )?
        .query_row([bid], |r| r.get(0))?)
}

// An archived model still has a declared input shape. Its queued output survives until
// a user selects an available model; that selection checks the pending content again.
fn modalities_and_protocol(
    conn: &Connection,
    bid: BranchId,
) -> Result<(Value, crate::model::Protocol)> {
    Ok(conn
        .prepare_cached(
            "SELECT m.input_modalities, p.protocol
             FROM branches b
             JOIN llm_models m ON m.id=b.model_id
             JOIN llm_providers p ON p.id=m.provider_id
             WHERE b.id=?",
        )?
        .query_row([bid], |r| Ok((r.get(0)?, r.get(1)?)))?)
}

pub(super) fn materialize(tx: &mut DbTx<'_>, bid: BranchId, parts: Parts<'_>) -> Result<Value> {
    Ok(materialize_checked(tx, bid, parts)?.0)
}

fn materialize_checked(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    parts_in: Parts<'_>,
) -> Result<(Value, Value)> {
    if tx.is_autocommit() {
        return Err(Error::internal(
            "codemode output requires a delivery transaction",
        ));
    }
    // A client error can be converted to a text-only terminal status in the same
    // outer transaction. Roll back any attachments created before that error.
    tx.savepoint("codemode_blocks", |tx| {
        let iter = parts_in.iter();
        let mut parts = Vec::with_capacity(iter.size_hint().1.unwrap_or(0));
        for part in iter {
            let block = match part {
                Part::Text(text) => json!({"type":"text","text":text}),
                Part::Attachment { kind, id } => json!({"type":kind,"attachment_id":id}),
                Part::VfsRef { kind, vfs_path } => {
                    let norm = crate::vfs::normalize_path(vfs_path)?;
                    let row: Option<(Vec<u8>, String, i64)> = tx
                        .prepare_cached(
                            "SELECT content_hash, mime_type, byte_len FROM vfs_entries
                             WHERE path=?1 AND entry_type='file' AND deleted=0 AND content_hash IS NOT NULL",
                        )?
                        .query_row([&norm], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                        .optional()?;
                    let Some((hash_vec, mime, byte_len)) = row else {
                        return Err(Error::not_found(format!("VFS file not found: {norm}")));
                    };
                    let hash: [u8; 32] = hash_vec
                        .as_slice()
                        .try_into()
                        .map_err(|_| Error::internal("corrupt VFS content_hash"))?;
                    let fname = crate::vfs::base_name(&norm);
                    let id = media::save_attachment_from_hash(
                        tx,
                        &mime,
                        &fname,
                        Some(&norm),
                        &hash,
                        byte_len,
                    )?;
                    json!({
                        "type": kind,
                        "attachment_id": id,
                        "blob_hash": crate::blobs::hex_encode(&hash),
                        "mime_type": mime,
                        "filename": fname,
                        "vfs_path": norm,
                    })
                }
                Part::BlockRef { kind, block_id } => {
                    let blk = crate::blocks::get_block(tx.conn, *block_id)?;
                    // Prefer live VFS file over cached `blk.blob_hash` (matches read_file_block_bytes).
                    let live_vfs_row: Option<(Vec<u8>, String, i64, String)> =
                        if let Some(ref vp) = blk.vfs_path {
                            tx.prepare_cached(
                                "SELECT content_hash, mime_type, byte_len FROM vfs_entries
                                 WHERE path=?1 AND entry_type='file' AND deleted=0 AND content_hash IS NOT NULL",
                            )?
                            .query_row([vp], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                            .optional()?
                            .map(|(hv, mime, len)| (hv, mime, len, vp.clone()))
                        } else {
                            None
                        };
                    let (hash, byte_len, mime, fname, vp) =
                        if let Some((hv, mime, len, vp_str)) = live_vfs_row {
                            let h: [u8; 32] = hv
                                .as_slice()
                                .try_into()
                                .map_err(|_| Error::internal("corrupt VFS content_hash"))?;
                            let fname = blk
                                .props
                                .get("filename")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                                .map(str::to_owned)
                                .unwrap_or_else(|| crate::vfs::base_name(&vp_str));
                            (h, len, mime, fname, Some(vp_str))
                        } else if let Some(ref hex) = blk.blob_hash {
                            let h = crate::blobs::hex_decode_32(hex)?;
                            let len = blk
                                .props
                                .get("byte_len")
                                .and_then(Value::as_i64)
                                .or_else(|| {
                                    crate::blobs::lookup_blob_meta(tx.conn, &h)
                                        .ok()
                                        .flatten()
                                        .map(|(_, l)| l as i64)
                                })
                                .unwrap_or(0);
                            let mime = blk
                                .props
                                .get("mime_type")
                                .and_then(Value::as_str)
                                .unwrap_or("application/octet-stream")
                                .to_owned();
                            let fname = blk
                                .props
                                .get("filename")
                                .and_then(Value::as_str)
                                .unwrap_or(&blk.title)
                                .to_owned();
                            (h, len, mime, fname, blk.vfs_path.clone())
                        } else {
                            return Err(Error::bad(format!(
                                "block {block_id} does not reference a binary blob or VFS file"
                            )));
                        };
                    let id = media::save_attachment_from_hash(
                        tx,
                        &mime,
                        &fname,
                        vp.as_deref(),
                        &hash,
                        byte_len,
                    )?;
                    json!({
                        "type": kind,
                        "attachment_id": id,
                        "blob_hash": crate::blobs::hex_encode(&hash),
                        "mime_type": mime,
                        "filename": fname,
                        "vfs_path": vp,
                    })
                }
                Part::BlobRef {
                    kind,
                    blob_hash,
                    mime,
                    filename,
                } => {
                    let hash = crate::blobs::hex_decode_32(blob_hash)?;
                    let Some((_, len)) = crate::blobs::lookup_blob_meta(tx.conn, &hash)? else {
                        return Err(Error::not_found(format!("blob not found: {blob_hash}")));
                    };
                    let mime_str = mime.clone().unwrap_or_else(|| match kind.as_str() {
                        "image" => "image/png".into(),
                        "audio" => "audio/mpeg".into(),
                        "video" => "video/mp4".into(),
                        _ => "application/octet-stream".into(),
                    });
                    let fname = filename.clone().unwrap_or_else(|| format!("blob_{}", &blob_hash[..8.min(blob_hash.len())]));
                    let id = media::save_attachment_from_hash(
                        tx,
                        &mime_str,
                        &fname,
                        None,
                        &hash,
                        len as i64,
                    )?;
                    json!({
                        "type": kind,
                        "attachment_id": id,
                        "blob_hash": crate::blobs::hex_encode(&hash),
                        "mime_type": mime_str,
                        "filename": fname,
                    })
                }
                Part::Bytes {
                    kind,
                    mime,
                    data,
                    hash,
                } => {
                    let mime = if kind == "file" {
                        media::any_concrete_mime(mime)?
                    } else {
                        let m = media::attachment_mime(mime)?;
                        if m.type_().as_str() != kind {
                            return Err(Error::bad(format!(
                                "{kind} block cannot contain MIME {m}"
                            )));
                        }
                        m
                    };
                    let id = media::save_attachment(tx, &mime, data, hash)?;
                    json!({
                        "type": kind,
                        "attachment_id": id,
                        "blob_hash": hash.to_hex().to_string(),
                        "mime_type": mime.essence_str(),
                    })
                }
            };
            parts.push(block);
        }
        let content = Value::Array(parts);
        let (modalities, protocol) = modalities_and_protocol(tx, bid)?;
        media::check_parts(tx, &content, protocol, &modalities)?;
        Ok((content, modalities))
    })
}

pub fn recover(tx: &mut DbTx<'_>) -> Result<()> {
    let local_node_id = tx.node_id.to_owned();
    // Foreground tasks may have emitted lease warnings too. No lease survives a restart.
    let warning_candidates = {
        let mut stmt = tx.prepare(
            "SELECT p.branch_id, p.item_id
             FROM pending_inputs p
             JOIN items i ON i.id=p.item_id
             JOIN branches b ON b.id=p.branch_id
             WHERE b.deleted=0
               AND p.kind='codemode_event'
               AND json_extract(i.payload,'$.event')='lease_warning'
               AND coalesce(i.origin_node_id, ?1) = ?1
             ORDER BY p.branch_id, p.item_id",
        )?;
        stmt.query_map([&local_node_id], |r| {
            Ok((r.get::<_, BranchId>(0)?, r.get::<_, ItemId>(1)?))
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
            "SELECT r.branch_id, r.codemode_call_item_id
             FROM items r INDEXED BY codemode_receipts
             JOIN branches b ON b.id=r.branch_id
             WHERE b.deleted=0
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
            .collect::<rusqlite::Result<Vec<(BranchId, ItemId)>>>()?
    };
    for (bid, origin) in missing {
        tx.savepoint("recover_receipt", |tx| {
            let status = json!({"id":origin.task_id(),"status":"interrupted","error":"Daemon restarted; result unknown."});
            let content = json!([{"type":"text","text":status.to_string()}]);
            event(tx, bid, origin, Event::Completed, &content, true)?;
            let now = crate::utc::now_ms();
            tx.set_branch_durable_status(bid, "paused", "daemon restarted", now)?;
            Ok(())
        })?;
    }

    // A crash after committing an event can precede the idle worker's wake-up.
    let pending_bids = {
        let mut stmt = tx.prepare(
            "SELECT id FROM branches WHERE coalesce(local_status, status)='idle' AND deleted=0 AND EXISTS (
                 SELECT 1 FROM pending_inputs p JOIN items i ON i.id=p.item_id
                 WHERE p.branch_id=branches.id AND p.kind='codemode_event'
                   AND coalesce(i.origin_node_id, ?1) = ?1
             )",
        )?;
        stmt.query_map([&local_node_id], |r| r.get::<_, BranchId>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for bid in pending_bids {
        tx.savepoint("recover_pending", |tx| {
            let now = crate::utc::now_ms();
            tx.set_branch_durable_status(
                bid,
                "paused",
                "daemon restarted with pending codemode events",
                now,
            )?;
            Ok(())
        })?;
    }
    Ok(())
}
