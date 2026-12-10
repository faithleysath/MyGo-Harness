use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use super::DbTx;
use crate::{
    Error, Result,
    graph::{self, NewMessage, Observation},
    id::{BranchId, InboxId, MessageId, ModelId, RunId},
    media,
};

const PENDING_LIMIT: usize = 128;
// Each accepted detach may ultimately need one notification, even after a daemon restart.
const TERMINAL_SLOTS_PER_BRANCH: i64 = 32;
const TERMINAL_SLOTS_PER_NODE: i64 = 256;
const PAYLOAD_LIMIT: usize = 8 * 1024 * 1024;
macro_rules! pending_sql {
    ($query:literal, $tail:literal) => { concat!($query," consumed_by_message_id IS NULL AND (kind='user' OR json_extract(payload_json,'$.notify')=1) ", $tail) };
}

pub enum Enqueued {
    Created(InboxId),
    Existing(InboxId),
}

pub fn inbox_message_id(id: InboxId) -> MessageId {
    format!("msg_{}", id.suffix())
        .parse()
        .expect("validated inbox suffix")
}
pub fn message_inbox_id(id: MessageId) -> InboxId {
    format!("inb_{}", id.suffix())
        .parse()
        .expect("validated message suffix")
}

pub fn pending_ids(conn: &Connection, bid: BranchId) -> Result<Vec<InboxId>> {
    let mut stmt = conn.prepare_cached(pending_sql!(
        "SELECT id,coalesce(json_extract(delegation_json,'$.payload_bytes'),length(CAST(payload_json AS BLOB)))
         FROM inbox WHERE branch_id=?1 AND",
        "ORDER BY created_at,id LIMIT ?2"
    ))?;
    let mut rows = stmt.query((bid, PENDING_LIMIT as i64))?;
    let mut ids = Vec::new();
    let mut remaining = crate::plans::MAX_INPUT_BYTES as i64;
    while let Some(row) = rows.next()? {
        let bytes: i64 = row.get(1)?;
        // Plans charge each serialized source row for its body and 128 bytes of metadata.
        if !(0..=PAYLOAD_LIMIT as i64).contains(&bytes) {
            return Err(Error::conflict("invalid stored inbox payload size"));
        }
        let cost = bytes + 128;
        if cost > remaining {
            break;
        }
        remaining -= cost;
        ids.push(row.get(0)?);
    }
    Ok(ids)
}

pub fn has_pending(conn: &Connection, bid: BranchId) -> Result<bool> {
    Ok(conn
        .prepare_cached(pending_sql!(
            "SELECT 1 FROM inbox WHERE branch_id=? AND",
            "LIMIT 1"
        ))?
        .exists([bid])?)
}

pub fn pending_reason(conn: &Connection, bid: BranchId) -> Result<Option<&'static str>> {
    let mut stmt = conn.prepare_cached(pending_sql!(
        "SELECT DISTINCT kind FROM inbox WHERE branch_id=? AND",
        "LIMIT 2"
    ))?;
    let mut rows = stmt.query([bid])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let reason = match row.get_ref(0)?.as_str().map_err(rusqlite::Error::from)? {
        "user" => "user_message",
        "codemode_event" => "task_event",
        _ => "external_event",
    };
    Ok(Some(if rows.next()?.is_some() {
        "pending_input"
    } else {
        reason
    }))
}

pub fn enqueue_input_as(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    kind: &str,
    payload: &Value,
    observations: &[Observation],
    key: Option<&str>,
    principal: &str,
) -> Result<Enqueued> {
    let message_kind = match kind {
        "user" => "user",
        "codemode_event" if payload.get("task_id").is_some() => "external_event",
        "external_event" if payload.get("task_id").is_none() => "external_event",
        _ => return Err(Error::bad("invalid inbox event kind")),
    };
    graph::validate_message(message_kind, payload)?;
    let delivery = if kind == "codemode_event" && payload["event"] == "completed" {
        let task = payload["task_id"]
            .as_str()
            .ok_or_else(|| Error::bad("missing task ID"))?;
        let call = MessageId::from_task_id(task).map_err(Error::bad)?;
        if principal != crate::codemode::media_principal(call)
            || key != Some(format!("cm:{task}:completed").as_str())
            || payload["origin_node_id"].as_str() != Some(tx.node_id)
        {
            return Err(Error::forbidden(
                "task completion requires the local task principal and receipt key",
            ));
        }
        Delivery::Completion(call)
    } else {
        if key.is_some_and(|k| k.starts_with("tool:") || k.starts_with("cm:")) {
            return Err(Error::bad(
                "idempotency key uses a reserved tool receipt namespace",
            ));
        }
        Delivery::Ordinary
    };
    insert_input(
        tx,
        Input {
            bid,
            kind,
            message_kind,
            payload,
            observations,
            key,
            principal,
            delivery,
        },
    )
}

#[derive(Clone, Copy)]
enum Delivery {
    Ordinary,
    Detach,
    Completion(MessageId),
}

struct Input<'a> {
    bid: BranchId,
    kind: &'a str,
    message_kind: &'a str,
    payload: &'a Value,
    observations: &'a [Observation],
    key: Option<&'a str>,
    principal: &'a str,
    delivery: Delivery,
}

fn insert_input(tx: &mut DbTx<'_>, input: Input<'_>) -> Result<Enqueued> {
    let Input {
        bid,
        kind,
        message_kind,
        payload,
        observations,
        key,
        principal,
        delivery,
    } = input;
    if principal.is_empty()
        || principal.len() > 1024
        || key.is_some_and(|s| s.is_empty() || s.len() > 256 || s.contains('\0'))
    {
        return Err(Error::bad("invalid inbox principal or idempotency key"));
    }
    let digest = if let Some(key) = key {
        let mut hash = blake3::Hasher::new();
        serde_json::to_writer(&mut hash, &(principal, kind, payload))
            .map_err(|e| Error::bad(e.to_string()))?;
        let digest = hash.finalize().to_hex().to_string();
        let existing: Option<(InboxId,Option<String>)> = tx.prepare_cached("SELECT id,json_extract(delegation_json,'$.payload_hash') FROM inbox WHERE branch_id=? AND idempotency_key=?")?.query_row((bid,key),|r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((id, saved)) = existing {
            if saved.as_ref() != Some(&digest) {
                return Err(Error::conflict(
                    "idempotency key reused for a different input",
                ));
            }
            return Ok(Enqueued::Existing(id));
        }
        Some(digest)
    } else {
        None
    };
    let model: ModelId = tx
        .prepare_cached("SELECT model_id FROM branches WHERE id=? AND deleted=0")?
        .query_row([bid], |r| r.get(0))?;
    let notify = payload["notify"].as_bool() == Some(true);
    let reserve = match delivery {
        Delivery::Detach => {
            let (branch_full, node_full): (bool, bool) = tx.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM inbox WHERE branch_id=?1 AND json_extract(delegation_json,'$.terminal_reserved')=1 LIMIT 1 OFFSET ?2),
                        EXISTS(SELECT 1 FROM inbox WHERE json_extract(delegation_json,'$.terminal_reserved')=1 LIMIT 1 OFFSET ?3)",
            )?.query_row((bid, TERMINAL_SLOTS_PER_BRANCH - 1, TERMINAL_SLOTS_PER_NODE - 1), |r| Ok((r.get(0)?,r.get(1)?)))?;
            if branch_full {
                return Err(Error::conflict(
                    "branch background completion slots are full",
                ));
            }
            // A deleted branch can never drain its inbox. Reuse one of its outstanding credits
            // only when the node is full. The live-credit index bounds this lookup to 256 rows.
            if node_full && tx.prepare_cached(
                "UPDATE inbox SET delegation_json=json_remove(delegation_json,'$.terminal_reserved')
                 WHERE id=(SELECT i.id FROM inbox i WHERE json_extract(i.delegation_json,'$.terminal_reserved')=1
                           AND NOT EXISTS(SELECT 1 FROM branches b WHERE b.id=i.branch_id AND b.deleted=0) LIMIT 1)",
            )?.execute([])? == 0 { return Err(Error::conflict("node background completion slots are full")); }
            true
        }
        Delivery::Completion(call) => {
            // A local detach receipt survives publication of its tool result. Normal completion
            // and restart recovery must claim the very same receipt, including for quiet kills.
            let changed = tx.prepare_cached(
                "UPDATE inbox SET delegation_json=json_remove(delegation_json,'$.terminal_reserved')
                 WHERE branch_id=?1 AND idempotency_key=?2 AND kind='codemode_event'
                   AND json_extract(payload_json,'$.type')='function_call_output'
                   AND json_extract(payload_json,'$.background')=1
                   AND json_extract(payload_json,'$.call_message_id')=?3
                   AND json_extract(payload_json,'$.origin_node_id')=?4",
            )?.execute(params![bid, format!("tool:{call}"), call, tx.node_id])?;
            if changed == 0 {
                return Err(Error::forbidden(
                    "missing local background receipt for completion",
                ));
            }
            notify
        }
        Delivery::Ordinary => {
            if kind == "user" || notify {
                let full = tx.prepare_cached(pending_sql!(
                    "SELECT 1 FROM inbox WHERE branch_id=?1 AND",
                    "AND json_extract(delegation_json,'$.terminal_reserved') IS NOT 1 LIMIT 1 OFFSET ?2"
                ))?.exists((bid, PENDING_LIMIT as i64 - 1))?;
                if full {
                    return Err(Error::conflict("branch inbox is full"));
                }
                let (modalities, _, _, _) = crate::catalog::available_capabilities(tx, model)?;
                media::require(&modalities, "text")?;
            }
            false
        }
    };
    let observations = graph::encode_observations(observations)?;
    let id = InboxId::new()?;
    let mut payload = payload.clone();
    if let Some(parts) = graph::message_parts_mut(message_kind, &mut payload) {
        media::bind_inbox_parts(tx, id, parts, principal)?;
    }
    let body = serde_json::to_string(&payload).map_err(|e| Error::bad(e.to_string()))?;
    if body.len() > PAYLOAD_LIMIT {
        return Err(Error::bad("inbox payload exceeds storage budget"));
    }
    let mut delegation =
        json!({"principal":principal,"payload_hash":digest,"payload_bytes":body.len()});
    if kind == "codemode_event"
        && let Some(id) = principal.strip_prefix("codemode:")
    {
        // A result resumes the model run that issued the tool, even after daemon restart.
        let raw: Option<String> = tx.query_row("SELECT json_extract(r.delegation_json,'$.context') FROM messages m JOIN runs r ON r.id=m.run_id WHERE m.id=?1 AND m.branch_origin_id=?2 AND m.kind='tool_call'", (id,bid), |row|row.get(0)).optional()?.flatten();
        if let Some(raw) = raw {
            delegation["context"] = serde_json::from_str(&raw)
                .map_err(|_| Error::forbidden("invalid issuing run delegation"))?;
        }
        if let Ok(ctx) = crate::delegation::current() {
            delegation["task_context"] = json!(&*ctx);
        }
    } else if let Ok(ctx) = crate::delegation::current() {
        delegation["context"] = json!(&*ctx);
    }
    if reserve {
        delegation["terminal_reserved"] = Value::Bool(true);
    }
    let now = crate::utc::now_ms();
    // Preserve FIFO if the wall clock steps backwards. Locally allocated IDs break ties.
    tx.prepare_cached(
        "INSERT INTO inbox(id,branch_id,kind,idempotency_key,payload_json,observations_json,delegation_json,created_at)
         VALUES(?1,?2,?3,?4,?5,?6,?7,max(?8,coalesce((SELECT max(created_at) FROM inbox WHERE branch_id=?2),?8)))",
    )?.execute(params![id,bid,kind,key,body,observations,delegation,now])?;
    tx.prepare_cached("UPDATE branches SET updated_at=max(updated_at,?2) WHERE id=?1")?
        .execute((bid, now))?;
    tx.record(crate::cluster::ops::Record::Inbox, &[id.as_str()])?;
    tx.stage_graph();
    Ok(Enqueued::Created(id))
}

pub fn consume_inbox(tx: &mut DbTx<'_>, bid: BranchId, ids: &[InboxId]) -> Result<()> {
    if ids.len() > PENDING_LIMIT {
        return Err(Error::bad("inbox batch exceeds delivery limit"));
    }
    if ids.is_empty() {
        return Ok(());
    }
    tx.savepoint("consume_inbox", |tx| {
        let mut head = graph::single_head(tx, bid)?;
        for &id in ids {
            head = Some(consume_one(tx, bid, id, head, None)?);
        }
        Ok(())
    })
}

pub(super) fn consume_one(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    id: InboxId,
    parent: Option<MessageId>,
    tool_run: Option<RunId>,
) -> Result<MessageId> {
    let (inbox_kind, mut payload, raw, new_turn): (String, Value, String, bool) = tx.prepare_cached(
        "SELECT kind,payload_json,observations_json,json_extract(delegation_json,'$.new_turn') IS 1
         FROM inbox WHERE id=?1 AND branch_id=?2 AND consumed_by_message_id IS NULL",
    )?.query_row((id,bid),|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))
        .optional()?.ok_or_else(|| Error::conflict("input was withdrawn or already consumed"))?;
    let kind = if tool_run.is_some() {
        if inbox_kind != "codemode_event" || payload["type"] != "function_call_output" {
            return Err(Error::conflict("expected pending tool result"));
        }
        "tool_result"
    } else if inbox_kind == "user" {
        "user"
    } else if payload["notify"].as_bool() == Some(true) {
        "external_event"
    } else {
        return Err(Error::conflict("input is not deliverable"));
    };
    let observations: Vec<Observation> =
        serde_json::from_str(&raw).map_err(|e| Error::internal(e.to_string()))?;
    if kind != "tool_result" {
        crate::graph::validate_transition(tx, parent, kind, &payload)?;
    }
    let mid = inbox_message_id(id);
    if let Some(parts) = graph::message_parts_mut(kind, &mut payload) {
        media::consume_inbox_parts(tx, id, mid, parts)?;
    }
    graph::append_prepared(
        tx,
        bid,
        parent,
        NewMessage {
            id: mid,
            kind,
            payload: &payload,
            observations: &observations,
            origins: &[],
            run_id: tool_run,
            turn_id: (kind == "user" && new_turn).then_some(mid),
            send_to_llm: true,
        },
    )?;
    tx.prepare_cached(
        "UPDATE inbox SET consumed_by_message_id=?2,delegation_json=CASE WHEN ?3
           THEN json_remove(delegation_json,'$.terminal_reserved') ELSE delegation_json END
         WHERE id=?1 AND consumed_by_message_id IS NULL",
    )?
    .execute((
        id,
        mid,
        kind == "external_event" && payload["event"] == "completed",
    ))?;
    if tx.recording()? {
        tx.append_op(
            "workspace",
            "inbox.consume",
            &json!({"id":id,"branch_id":bid,"message_id":mid}),
        )?;
    }
    Ok(mid)
}

pub fn withdraw_input(tx: &mut DbTx<'_>, bid: BranchId, id: InboxId) -> Result<()> {
    let changed = tx.prepare_cached("DELETE FROM inbox WHERE id=?1 AND branch_id=?2 AND consumed_by_message_id IS NULL AND kind='user'")?.execute((id,bid))?;
    if changed == 0 {
        return Err(Error::conflict("only pending user input can be withdrawn"));
    }
    media::release_inbox_parts(tx, id)?;
    if tx.recording()? {
        tx.append_op(
            "workspace",
            "inbox.withdraw",
            &json!({"id":id,"branch_id":bid}),
        )?;
    }
    tx.stage_graph();
    Ok(())
}

/// Result payload and observations stay together while parallel tools finish in any order.
pub fn stage_tool_result(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    call_message_id: MessageId,
    payload: &Value,
    observations: &[Observation],
    background: bool,
) -> Result<MessageId> {
    let call: String = tx.prepare_cached("SELECT json_extract(payload_json,'$.call_id') FROM messages WHERE id=? AND branch_origin_id=? AND kind='tool_call'")?.query_row((call_message_id,bid),|r| r.get(0))?;
    graph::validate_prepared_message("tool_result", payload)?;
    if payload["call_id"].as_str() != Some(&call) {
        return Err(Error::conflict("tool call ID does not match its result"));
    }
    let mut body = payload.clone();
    body["call_message_id"] = json!(call_message_id);
    body["background"] = json!(background);
    body["origin_node_id"] = json!(tx.node_id);
    if let Some(obj) = body.as_object_mut() {
        obj.remove("notify");
    }
    let key = format!("tool:{call_message_id}");
    let principal = crate::codemode::media_principal(call_message_id);
    let saved = insert_input(
        tx,
        Input {
            bid,
            kind: "codemode_event",
            message_kind: "tool_result",
            payload: &body,
            observations,
            key: Some(&key),
            principal: &principal,
            delivery: if background {
                Delivery::Detach
            } else {
                Delivery::Ordinary
            },
        },
    )?;
    let (Enqueued::Created(id) | Enqueued::Existing(id)) = saved;
    Ok(inbox_message_id(id))
}

#[derive(Clone)]
pub struct ExternalEventInput {
    pub source: String,
    pub event_type: String,
    pub group_key: Option<String>,
    pub notify: bool,
    pub metadata: Option<Value>,
    pub content: Value,
    pub idempotency_key: Option<String>,
}

pub fn insert_external_event_as(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    input: ExternalEventInput,
    principal: &str,
) -> Result<Enqueued> {
    for name in [&input.source, &input.event_type] {
        if name.trim().is_empty() || name.len() > 128 || name.contains('\0') {
            return Err(Error::bad("invalid external event source or type"));
        }
    }
    if input
        .group_key
        .as_ref()
        .is_some_and(|g| g.len() > 256 || g.contains('\0'))
    {
        return Err(Error::bad("invalid event group key"));
    }
    if input
        .metadata
        .as_ref()
        .is_some_and(|m| !m.is_object() || m.to_string().len() > 16 * 1024)
    {
        return Err(Error::bad(
            "event metadata must be an object of at most 16 KiB",
        ));
    }
    let content = match input.content {
        Value::String(s) => json!([{"type":"text","text":s}]),
        value => value,
    };
    let mut payload = json!({"source":input.source,"event_type":input.event_type,"notify":input.notify,"content":content});
    if let Some(group) = input.group_key.filter(|s| !s.is_empty()) {
        payload["group_key"] = group.into();
    }
    if let Some(meta) = input.metadata {
        payload["metadata"] = meta;
    }
    enqueue_input_as(
        tx,
        bid,
        "external_event",
        &payload,
        &[],
        input.idempotency_key.as_deref(),
        principal,
    )
}
