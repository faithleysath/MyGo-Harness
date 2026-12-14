use mygo_trust::acl::LocalCapCeiling;
use mygo_types::id::{BranchId, InboxId, MessageId, ModelId, RunId};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use super::DbTx;
use crate::{
    Error, Result,
    cluster::proofs::{self, Proof},
    graph::{self, NewMessage, Observation},
    media,
};

const PENDING_LIMIT: usize = 128;
// Each accepted detach may ultimately need one notification, even after a daemon restart.
const TERMINAL_SLOTS_PER_BRANCH: i64 = 32;
const TERMINAL_SLOTS_PER_NODE: i64 = 256;
const PAYLOAD_LIMIT: usize = 8 * 1024 * 1024;
macro_rules! pending_sql {
    ($query:literal, $tail:literal) => { concat!($query," withdrawn=0 AND consumed_by_message_id IS NULL AND (kind='user' OR json_extract(payload_json,'$.notify')=1) ", $tail) };
}

pub(crate) enum Enqueued {
    Created(InboxId),
    Existing(InboxId),
}

// A remote start anchor names the shared queue; a local executor selects from that queue under
// its own current permissions. A temporarily ineligible row is reconsidered on every attempt.
pub(crate) fn pending_ids(conn: &Connection, bid: BranchId) -> Result<Vec<InboxId>> {
    pending_batch(conn, bid, None, PENDING_LIMIT).map(|batch| batch.0)
}

pub(crate) fn eligible_ids(
    conn: &Connection,
    bid: BranchId,
    ceiling: &LocalCapCeiling,
) -> Result<Vec<InboxId>> {
    pending_batch(conn, bid, Some(ceiling), PENDING_LIMIT).map(|batch| batch.0)
}

fn pending_batch(
    conn: &Connection,
    bid: BranchId,
    ceiling: Option<&LocalCapCeiling>,
    limit: usize,
) -> Result<(Vec<InboxId>, Option<&'static str>)> {
    let mut stmt = conn.prepare_cached(pending_sql!(
        "SELECT id,kind,json_extract(delegation_json,'$.payload_bytes'),origin_node_id,delegation_json,substr(origin_sig,1,instr(origin_sig,'.')-1)=(SELECT cluster_id FROM local_node WHERE id=1) FROM inbox WHERE branch_id=? AND",
        "ORDER BY created_at,id"
    ))?;
    let mut rows = stmt.query([bid])?;
    let mut ids = Vec::new();
    let mut reason = None;
    let mut remaining = mygo_model::input::MAX_INPUT_BYTES as i64;
    while let Some(row) = rows.next()? {
        if let Some(ceiling) = ceiling {
            if !row.get::<_, bool>(5)? {
                continue;
            }
            let author = row.get_ref(3)?.as_str().map_err(rusqlite::Error::from)?;
            let metadata: Value = row.get(4)?;
            match proofs::effective_authority(conn, &metadata, author, ceiling) {
                Err(e) if e.is_forbidden() => continue,
                result => {
                    result?;
                }
            }
        }
        let bytes: i64 = row.get(2)?;
        if !(0..=PAYLOAD_LIMIT as i64).contains(&bytes) {
            return Err(Error::conflict("invalid stored inbox payload size"));
        }
        let cost = bytes + 128;
        if cost > remaining {
            break;
        }
        remaining -= cost;
        let kind = match row.get_ref(1)?.as_str().map_err(rusqlite::Error::from)? {
            "user" => "user_message",
            "codemode_event" => "task_event",
            _ => "external_event",
        };
        reason = Some(if reason.is_none_or(|previous| previous == kind) {
            kind
        } else {
            "pending_input"
        });
        ids.push(row.get(0)?);
        if ids.len() == limit {
            break;
        }
    }
    Ok((ids, reason))
}

pub(crate) fn has_pending(
    conn: &Connection,
    bid: BranchId,
    ceiling: &LocalCapCeiling,
) -> Result<bool> {
    Ok(!pending_batch(conn, bid, Some(ceiling), 1)?.0.is_empty())
}

pub(crate) fn pending_reason(
    conn: &Connection,
    bid: BranchId,
    ceiling: &LocalCapCeiling,
) -> Result<Option<&'static str>> {
    Ok(pending_batch(conn, bid, Some(ceiling), PENDING_LIMIT)?.1)
}

pub(crate) fn enqueue_input_as(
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
        if principal != crate::principal::task_media(call)
            || key != Some(format!("cm:{task}:completed").as_str())
            || payload["origin_node_id"].as_str() != Some(tx.node_id)
        {
            return Err(Error::forbidden(
                "task completion requires the local task principal and receipt key",
            ));
        }
        Delivery::Completion(call)
    } else {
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
            turn: None,
        },
    )
}

pub(super) struct UserDelivery<'a> {
    pub new_turn: bool,
    pub request_hash: Option<&'a str>,
    pub target: Option<&'a str>,
}

pub(super) fn enqueue_user_as(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    payload: &Value,
    observations: &[Observation],
    key: Option<&str>,
    principal: &str,
    turn: UserDelivery<'_>,
) -> Result<Enqueued> {
    graph::validate_message("user", payload)?;
    insert_input(
        tx,
        Input {
            bid,
            kind: "user",
            message_kind: "user",
            payload,
            observations,
            key,
            principal,
            delivery: Delivery::Ordinary,
            turn: Some(turn),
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
    turn: Option<UserDelivery<'a>>,
}

// Digest the original payload before resolving or consuming any source.
fn input_receipt(
    conn: &Connection,
    bid: BranchId,
    kind: &str,
    payload: &Value,
    key: Option<&str>,
    principal: &str,
) -> Result<(Option<String>, Option<InboxId>)> {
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
        let existing: Option<(InboxId,Option<String>)> = conn.prepare_cached("SELECT id,CASE WHEN withdrawn=0 THEN json_extract(delegation_json,'$.payload_hash') END FROM inbox WHERE branch_id=? AND idempotency_key=? ORDER BY origin_node_id=(SELECT node_id FROM local_node WHERE id=1) DESC,id LIMIT 1")?.query_row((bid,key),|r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        if let Some((id, saved)) = existing {
            if saved.as_ref() != Some(&digest) {
                return Err(Error::conflict(
                    "idempotency key reused for a different input",
                ));
            }
            return Ok((None, Some(id)));
        }
        Some(digest)
    } else {
        None
    };

    Ok((digest, None))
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
        turn,
    } = input;
    if matches!(delivery, Delivery::Ordinary)
        && message_kind != "tool_result"
        && key.is_some_and(|k| k.starts_with("tool:") || k.starts_with("cm:"))
    {
        return Err(Error::bad(
            "idempotency key uses a reserved tool receipt namespace",
        ));
    }
    let (digest, existing) = input_receipt(tx, bid, kind, payload, key, principal)?;
    if let Some(id) = existing {
        return Ok(Enqueued::Existing(id));
    }
    let model: ModelId = tx
        .prepare_cached("SELECT model_id FROM branches WHERE id=? AND deleted=0")?
        .query_row([bid], |r| r.get(0))?;
    let notify = payload["notify"].as_bool() == Some(true);
    let reserve = match delivery {
        Delivery::Detach => {
            let (branch_full, node_full): (bool, bool) = tx.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM inbox WHERE branch_id=?1 AND terminal_reserved=1 LIMIT 1 OFFSET ?2),
                        EXISTS(SELECT 1 FROM inbox WHERE terminal_reserved=1 LIMIT 1 OFFSET ?3)",
            )?.query_row((bid, TERMINAL_SLOTS_PER_BRANCH - 1, TERMINAL_SLOTS_PER_NODE - 1), |r| Ok((r.get(0)?,r.get(1)?)))?;
            if branch_full {
                return Err(Error::conflict(
                    "branch background completion slots are full",
                ));
            }
            // A deleted branch can never drain its inbox. Reuse one of its outstanding credits
            // only when the node is full. The live-credit index bounds this lookup to 256 rows.
            if node_full && tx.prepare_cached(
                "UPDATE inbox SET terminal_reserved=0
                 WHERE id=(SELECT i.id FROM inbox i WHERE i.terminal_reserved=1
                           AND NOT EXISTS(SELECT 1 FROM branches b WHERE b.id=i.branch_id AND b.deleted=0) LIMIT 1)",
            )?.execute([])? == 0 { return Err(Error::conflict("node background completion slots are full")); }
            true
        }
        Delivery::Completion(call) => {
            // A local detach receipt survives publication of its tool result. Normal completion
            // and restart recovery must claim the very same receipt, including for quiet kills.
            let changed = tx.prepare_cached(
                "UPDATE inbox SET terminal_reserved=0
                 WHERE branch_id=?1 AND idempotency_key=?2 AND kind='codemode_event' AND origin_node_id=?4 AND withdrawn=0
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
                let full = tx
                    .prepare_cached(pending_sql!(
                        "SELECT 1 FROM inbox WHERE branch_id=?1 AND",
                        "AND terminal_reserved=0 LIMIT 1 OFFSET ?2"
                    ))?
                    .exists((bid, PENDING_LIMIT as i64 - 1))?;
                if full {
                    return Err(Error::conflict("branch inbox is full"));
                }
                let (modalities, _, _, _) = crate::catalog::available_capabilities(tx, model)?;
                mygo_model::input::require(&modalities, "text")?;
            }
            false
        }
    };
    let observations = graph::encode_observations(observations)?;
    let id = InboxId::new()?;
    let mut payload = payload.clone();
    if let Some(parts) = graph::message_parts_mut(message_kind, &mut payload) {
        media::bind_parts(tx, parts, principal)?;
    }
    let attachments = media::attachments(message_kind, &payload)?;
    let media_parts = attachments.len();
    let body = serde_json::to_string(&payload).map_err(|e| Error::bad(e.to_string()))?;
    if body.len() > PAYLOAD_LIMIT {
        return Err(Error::bad("inbox payload exceeds storage budget"));
    }
    let mut delegation = json!({"principal":principal,"payload_hash":digest,"payload_bytes":body.len(),"media_parts":media_parts});
    let (ctx, issuing_targets, origin_cluster) = if kind == "codemode_event"
        && let Some(call) = principal.strip_prefix("codemode:")
    {
        // Only the original executor can issue a receipt for its task, including on restart.
        let (run, saved): (RunId,Value) = tx.prepare_cached("SELECT r.id,r.delegation_json FROM messages m JOIN runs r ON r.id=m.run_id WHERE m.id=?1 AND m.branch_origin_id=?2 AND m.kind='tool_call' AND m.origin_node_id=?3 AND r.origin_node_id=?3 AND r.replica_writer=''")?.query_row((call,bid,tx.node_id), |r| Ok((r.get(0)?,r.get(1)?))).optional()?.ok_or_else(|| Error::conflict("tool receipt requires its original executor"))?;
        let bound = proofs::local_run_binding(tx, run)?;
        if let Ok(active) = crate::delegation::current() {
            delegation["task_context"] = json!(&*active);
        }
        let ctx = serde_json::from_value(saved["context"].clone())
            .map_err(|_| Error::forbidden("invalid issuing run delegation"))?;
        let targets = serde_json::from_value(saved["targets"].clone())
            .map_err(|_| Error::forbidden("invalid issuing run targets"))?;
        (ctx, Some(targets), Some(bound))
    } else {
        ((*crate::delegation::current()?).clone(), None, None)
    };
    if ctx.target_node_id != tx.node_id {
        return Err(Error::forbidden(
            "queued delegation targets another executor",
        ));
    }
    let targets = proofs::targets(tx, &ctx, turn.as_ref().and_then(|t| t.target))?;
    delegation["targets"] = json!(
        issuing_targets
            .as_ref()
            .map_or_else(|| targets.clone(), |t| targets.intersect(t))
    );
    delegation["context"] = json!(ctx);
    if let Some(turn) = turn {
        delegation["request_hash"] = json!(turn.request_hash);
        delegation["new_turn"] = json!(turn.new_turn);
    }
    if serde_json::to_vec(&delegation)
        .map_err(|_| Error::bad("invalid inbox delegation"))?
        .len()
        > 65536
    {
        return Err(Error::bad("inbox delegation exceeds storage budget"));
    }
    let now = mygo_base::utc::now_ms();
    // Preserve FIFO if the wall clock steps backwards. Locally allocated IDs break ties.
    tx.prepare_cached(
        "INSERT INTO inbox(id,branch_id,kind,idempotency_key,payload_json,observations_json,delegation_json,created_at,origin_node_id,terminal_reserved)
         VALUES(?1,?2,?3,?4,?5,?6,?7,max(?8,coalesce((SELECT max(created_at) FROM inbox WHERE branch_id=?2),?8)),?9,?10)",
    )?.execute(params![id,bid,kind,key,body,observations,delegation,now,tx.node_id,reserve])?;
    if media_parts > 0 && media::inbox_holds(tx, id)? {
        media::acquire_parts(tx, &attachments)?;
    }
    Proof::Inbox.sign_bound(tx, id.as_str(), origin_cluster.as_deref())?;
    tx.prepare_cached("UPDATE branches SET updated_at=max(updated_at,?2) WHERE id=?1")?
        .execute((bid, now))?;
    tx.stage_graph();
    Ok(Enqueued::Created(id))
}

pub(crate) fn consume_inbox(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    ids: &[InboxId],
) -> Result<Vec<MessageId>> {
    if ids.len() > PENDING_LIMIT {
        return Err(Error::bad("inbox batch exceeds delivery limit"));
    }
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    tx.savepoint("consume_inbox", |tx| {
        let mut head = graph::single_head(tx, bid)?;
        let mut saved = Vec::with_capacity(ids.len());
        for &id in ids {
            let mid = consume_one(tx, bid, id, head, None)?;
            saved.push(mid);
            head = Some(mid);
        }
        Ok(saved)
    })
}

pub(super) fn consume_one(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    id: InboxId,
    parent: Option<MessageId>,
    tool_run: Option<RunId>,
) -> Result<MessageId> {
    let (inbox_kind, payload, raw, new_turn): (String, Value, String, bool) = tx.prepare_cached(
        "SELECT kind,payload_json,observations_json,json_extract(delegation_json,'$.new_turn') IS 1
         FROM inbox WHERE id=?1 AND branch_id=?2 AND withdrawn=0 AND consumed_by_message_id IS NULL",
    )?.query_row((id,bid),|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))
        .optional()?.ok_or_else(|| Error::conflict("input was withdrawn or already consumed"))?;
    // A tool receipt may be published through restart recovery before the next attempt starts.
    if tool_run.is_some() {
        proofs::authority(tx, Proof::Inbox, id.as_str(), tx.ceiling)?;
    }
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
    let mid = MessageId::new()?;
    if !media::inbox_holds(tx, id)? {
        return Err(Error::conflict("branch retired"));
    }
    graph::append_prepared(
        tx,
        bid,
        parent,
        NewMessage {
            id: mid,
            inbox_id: Some(id),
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
        "UPDATE inbox SET consumed_by_message_id=?2,terminal_reserved=CASE WHEN ?3 THEN 0 ELSE terminal_reserved END
         WHERE id=?1 AND consumed_by_message_id IS NULL",
    )?
    .execute((
        id,
        mid,
        kind == "external_event" && payload["event"] == "completed",
    ))?;
    Ok(mid)
}

pub(super) fn withdraw_input(tx: &mut DbTx<'_>, bid: BranchId, id: InboxId) -> Result<()> {
    if !tx
        .prepare_cached("SELECT 1 FROM inbox WHERE branch_id=? AND id=? AND kind='user'")?
        .exists((bid, id))?
    {
        return Err(Error::conflict("only pending user input can be withdrawn"));
    }
    withdraw_pending(tx, id)
}

pub(crate) fn withdraw_pending(tx: &mut DbTx<'_>, id: InboxId) -> Result<()> {
    let held = super::retirement::inbox_offset(tx, id)?;
    let changed = tx.prepare_cached("UPDATE inbox SET withdrawn=1,withdrawn_by=?2,terminal_reserved=0 WHERE id=?1 AND withdrawn=0 AND consumed_by_message_id IS NULL")?.execute((id,tx.node_id))?;
    if changed != 1 {
        return Err(Error::conflict("input was withdrawn or already consumed"));
    }
    Proof::Withdrawal.sign(tx, id.as_str())?;
    if let Some(start) = held {
        let (kind, payload): (String, Value) = tx
            .prepare_cached("SELECT kind,payload_json FROM inbox WHERE id=?")?
            .query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))?;
        let parts = media::attachments(&kind, &payload)?;
        media::release_parts(tx, &parts, start)?;
    }
    tx.stage_graph();
    Ok(())
}

/// Result payload and observations stay together while parallel tools finish in any order.
pub(crate) fn stage_tool_result(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    call_message_id: MessageId,
    payload: &Value,
    observations: &[Observation],
    background: bool,
) -> Result<InboxId> {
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
    let principal = crate::principal::task_media(call_message_id);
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
            turn: None,
            delivery: if background {
                Delivery::Detach
            } else {
                Delivery::Ordinary
            },
        },
    )?;
    let (Enqueued::Created(id) | Enqueued::Existing(id)) = saved;
    Ok(id)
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

pub(super) fn event_payload(input: ExternalEventInput) -> Result<Value> {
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
    graph::validate_message("external_event", &payload)?;
    Ok(payload)
}

pub(super) fn event_receipt(
    conn: &Connection,
    bid: BranchId,
    payload: &Value,
    key: Option<&str>,
    principal: &str,
) -> Result<Option<InboxId>> {
    if key.is_some_and(|k| k.starts_with("tool:") || k.starts_with("cm:")) {
        return Err(Error::bad(
            "idempotency key uses a reserved tool receipt namespace",
        ));
    }
    Ok(input_receipt(conn, bid, "external_event", payload, key, principal)?.1)
}
