use std::collections::{BTreeMap, HashSet};

use axum::{
    Router,
    extract::{Path, State},
    routing::{post, put},
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    MAX_PREFIX, NewMessage, Observation, append_prepared, message_parts_mut, prefix,
    replay_message, restore_projection, single_head,
};
use crate::{
    App, Error, Json, Result,
    cluster::exec::WriterTarget,
    id::{BranchId, MessageId, RunId},
    store::{BranchStatus, DbTx, branch},
};

const MAX_IMPORT_BYTES: usize = 16 * 1024 * 1024;

struct Record {
    id: MessageId,
    origins: Vec<MessageId>,
    turn: Option<MessageId>,
    run: Option<RunId>,
    kind: String,
    payload: Value,
    observations: Vec<Observation>,
    send: bool,
}

fn read_record(conn: &Connection, id: MessageId, remaining: &mut usize) -> Result<Record> {
    let mut stmt = conn.prepare_cached("SELECT kind,payload_json,observations_json,source_origin_ids_json,turn_id,run_id,send_to_llm FROM messages WHERE id=?")?;
    let mut rows = stmt.query([id])?;
    let r = rows
        .next()?
        .ok_or_else(|| Error::conflict("missing source message"))?;
    let raw = |idx| r.get_ref(idx)?.as_str().map_err(rusqlite::Error::from);
    let (body, obs, origins) = (raw(1)?, raw(2)?, raw(3)?);
    *remaining = remaining
        .checked_sub(body.len() + obs.len() + origins.len())
        .ok_or_else(|| Error::conflict("source history exceeds import byte budget"))?;
    let mut record = Record {
        id,
        kind: r.get(0)?,
        payload: serde_json::from_str(body).map_err(|e| Error::internal(e.to_string()))?,
        observations: serde_json::from_str(obs).map_err(|e| Error::internal(e.to_string()))?,
        origins: serde_json::from_str(origins).map_err(|e| Error::internal(e.to_string()))?,
        turn: r.get(4)?,
        run: r.get(5)?,
        send: r.get(6)?,
    };
    if record.kind != "merge_import" {
        record.origins.push(id);
    }
    if record.origins.is_empty() || record.origins.len() > MAX_PREFIX + 1 {
        return Err(Error::conflict("invalid message provenance"));
    }
    Ok(record)
}

fn origins_of(conn: &Connection, ids: &[MessageId]) -> Result<HashSet<MessageId>> {
    let mut set = HashSet::new();
    let mut remaining = MAX_IMPORT_BYTES;
    let mut stmt =
        conn.prepare_cached("SELECT kind,source_origin_ids_json FROM messages WHERE id=?")?;
    for id in ids {
        let (kind, encoded): (String, String) =
            stmt.query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))?;
        if kind != "merge_import" {
            set.insert(*id);
        }
        remaining = remaining
            .checked_sub(encoded.len())
            .ok_or_else(|| Error::conflict("origin metadata exceeds merge budget"))?;
        if encoded != "[]" {
            let origins: Vec<MessageId> =
                serde_json::from_str(&encoded).map_err(|e| Error::internal(e.to_string()))?;
            set.extend(origins);
        }
        if set.len() > MAX_PREFIX {
            return Err(Error::conflict("too many message origins"));
        }
    }
    Ok(set)
}

#[derive(Default)]
struct ToolPairs(HashSet<String>);

impl ToolPairs {
    fn visit(&mut self, kind: &str, call: Option<&str>) -> Result<()> {
        match kind {
            "tool_call" => {
                let call = call
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| Error::conflict("tool call has no ID"))?;
                if self.0.len() == 1024 {
                    return Err(Error::conflict(
                        "parallel tool interaction exceeds 1024 calls",
                    ));
                }
                if !self.0.insert(call.to_owned()) {
                    return Err(Error::conflict("duplicate open tool call"));
                }
            }
            "tool_result" => {
                if !call.is_some_and(|id| self.0.remove(id)) {
                    return Err(Error::conflict("tool result is missing its call"));
                }
            }
            "assistant" | "reasoning" => (),
            _ if !self.0.is_empty() => {
                return Err(Error::conflict("unfinished parallel tool interaction"));
            }
            _ => (),
        }
        Ok(())
    }
    fn finish(&self) -> Result<()> {
        if self.0.is_empty() {
            Ok(())
        } else {
            Err(Error::conflict("tool calls are missing results"))
        }
    }
}

pub(super) fn check_tool_pairs(conn: &Connection, ids: &[MessageId]) -> Result<()> {
    let mut pairs = ToolPairs::default();
    let mut stmt = conn.prepare_cached("SELECT CASE WHEN kind='merge_import' THEN json_extract(payload_json,'$.kind') ELSE kind END,
        CASE WHEN kind='merge_import' THEN json_extract(payload_json,'$.payload.call_id') WHEN kind IN ('tool_call','tool_result') THEN json_extract(payload_json,'$.call_id') END,
        send_to_llm FROM messages WHERE id=?")?;
    for id in ids {
        let (kind, call, send): (String, Option<String>, bool) =
            stmt.query_row([id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        if send {
            pairs.visit(&kind, call.as_deref())?;
        }
    }
    pairs.finish()
}

// Only a tail of tool interactions can be open. A regular user/event append normally
// examines just its parent. Never search the entire prefix on a regular append.
pub(crate) fn validate_transition(
    conn: &Connection,
    parent: Option<MessageId>,
    kind: &str,
    payload: &Value,
) -> Result<()> {
    let mut next = parent;
    let mut current_run = None;
    let mut stmt = conn.prepare_cached("SELECT parent_id,kind,send_to_llm,run_id,
        CASE WHEN kind IN ('tool_call','tool_result') THEN json_extract(payload_json,'$.call_id') END
        FROM messages WHERE id=?")?;
    let mut tail = Vec::new();
    for _ in 0..4097 {
        let Some(id) = next.take() else { break };
        let (parent, previous, send, run, call): (
            Option<MessageId>,
            String,
            bool,
            Option<RunId>,
            Option<String>,
        ) = stmt.query_row([id], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })?;
        if send {
            if !matches!(
                previous.as_str(),
                "assistant" | "reasoning" | "tool_call" | "tool_result"
            ) {
                break;
            }
            if current_run.is_some_and(|group| group != run) {
                break;
            }
            current_run = Some(run);
            if matches!(previous.as_str(), "tool_call" | "tool_result") {
                tail.push((previous, call));
            }
        }
        next = parent;
    }
    if next.is_some() {
        return Err(Error::bad("tool interaction exceeds the message limit"));
    }
    let mut pairs = ToolPairs::default();
    for (previous, call) in tail.iter().rev() {
        pairs.visit(previous, call.as_deref())?;
    }
    pairs.visit(kind, payload["call_id"].as_str())
}

/// Freeze one flat source record. Repeated imports retain the same original IDs and never nest.
fn append_copy(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    parent: Option<MessageId>,
    source_head: MessageId,
    record: Record,
    target_model: Option<(&str, &str, &str)>,
) -> Result<MessageId> {
    let original = if record.kind == "merge_import" {
        record.payload["source_message_id"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| Error::conflict("invalid import origin"))?
    } else {
        record.id
    };
    let (kind, body) = replay_message(&record.kind, &record.payload)?;
    let (kind, mut body) = if kind == "checkpoint" {
        (
            "context_delta",
            json!({"content":[{"type":"text","text":format!("[Checkpoint from {original}] {}",body["summary"].as_str().unwrap_or_default())}]}),
        )
    } else if kind == "reasoning"
        && target_model.is_some_and(|(protocol, provider, model)| {
            body["protocol"].as_str() != Some(protocol)
                || body["provider_id"].as_str() != Some(provider)
                || body["model_key"].as_str() != Some(model)
        })
    {
        let text = body["summary"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|p| p["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let text = if text.is_empty() {
            "Private reasoning unavailable for this model."
        } else {
            &text
        };
        (
            "assistant",
            json!({"role":"assistant", "content":[{"type":"output_text","text":format!("[Reasoning summary from {original}] {text}")}]}),
        )
    } else {
        (kind, body.clone())
    };
    let id = MessageId::new()?;
    if let Some(parts) = message_parts_mut(kind, &mut body) {
        crate::media::bind_message_parts(tx, id, parts, crate::principal::LOCAL_PRINCIPAL)?;
    }
    let payload =
        json!({"source_head":source_head,"source_message_id":original,"kind":kind,"payload":body});
    let id = append_prepared(
        tx,
        bid,
        parent,
        NewMessage {
            id,
            inbox_id: None,
            kind: "merge_import",
            payload: &payload,
            observations: &record.observations,
            origins: &record.origins,
            run_id: record.run,
            turn_id: record.turn,
            send_to_llm: record.send,
        },
    )?;
    tx.prepare_cached("INSERT INTO turn_settled(message_id) SELECT ?1 FROM turn_settled WHERE message_id=?2 ON CONFLICT(message_id) DO NOTHING")?.execute((id,record.id))?;
    tx.stage_graph();
    Ok(id)
}

#[derive(Serialize)]
pub struct Change {
    pub head_message_id: MessageId,
    pub appended: usize,
}

pub fn merge(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    target_head: Option<MessageId>,
    source_head: MessageId,
) -> Result<Change> {
    let branch = branch(tx, bid)?;
    if matches!(branch.status, BranchStatus::Running | BranchStatus::Pausing) {
        return Err(Error::conflict("pause the branch before merging"));
    }
    let target = match target_head {
        Some(id) if branch.heads.contains(&id) => Some(id),
        Some(_) => return Err(Error::conflict("target is no longer a branch head")),
        None => single_head(tx, bid)?,
    };
    let source = prefix(tx, source_head)?;
    let target_ids = target
        .map(|id| prefix(tx, id))
        .transpose()?
        .unwrap_or_default();
    check_tool_pairs(tx, &target_ids)?;
    check_tool_pairs(tx, &source)?;
    let mut included = origins_of(tx, &target_ids)?;
    if branch.heads.len() > 1 {
        restore_projection(tx, bid, &target_ids)?;
    }
    let (protocol, provider, model): (String, String, String) = tx
        .prepare_cached("SELECT protocol,provider_id,model_key FROM model_catalog WHERE id=?")?
        .query_row([branch.model_id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    let mut head = target;
    let mut appended = 0;
    let mut remaining = MAX_IMPORT_BYTES;
    let mut imported_tools = ToolPairs::default();
    for id in source {
        if included.contains(&id) {
            continue;
        }
        let record = read_record(tx, id, &mut remaining)?;
        if record.origins.iter().all(|id| included.contains(id)) {
            continue;
        }
        let (kind, body) = replay_message(&record.kind, &record.payload)?;
        if record.send {
            imported_tools.visit(kind, body["call_id"].as_str())?;
        }
        included.extend(record.origins.iter().copied());
        if included.len() > MAX_PREFIX {
            return Err(Error::conflict("merged origin budget exceeded"));
        }
        head = Some(append_copy(
            tx,
            bid,
            head,
            source_head,
            record,
            Some((&protocol, &provider, &model)),
        )?);
        appended += 1;
    }
    imported_tools.finish()?;
    let head = head.ok_or_else(|| Error::conflict("empty merge"))?;
    if source_head != head && branch.heads.contains(&source_head) {
        super::replace_head(tx, bid, Some(source_head), None)?;
    }
    if branch.heads.len() > 1 {
        super::refresh_head_projection(tx, bid)?;
    }
    Ok(Change {
        head_message_id: head,
        appended,
    })
}

pub fn checkpoint(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    summary: &str,
    keep_recent_turns: usize,
) -> Result<Change> {
    if summary.trim().is_empty() || summary.len() > 256 * 1024 {
        return Err(Error::bad(
            "checkpoint requires a summary of at most 256 KiB",
        ));
    }
    let head = single_head(tx, bid)?.ok_or_else(|| Error::bad("empty branch"))?;
    let ids = prefix(tx, head)?;
    let mut turns = Vec::new();
    let mut last = None;
    let mut stmt = tx.prepare_cached("SELECT coalesce(turn_id,id) FROM messages WHERE id=?")?;
    for (position, id) in ids.iter().enumerate() {
        let turn = stmt.query_row([id], |r| r.get::<_, MessageId>(0))?;
        if last != Some(turn) {
            turns.push(position);
            last = Some(turn);
        }
    }
    drop(stmt);
    if keep_recent_turns >= turns.len() {
        return Err(Error::bad("no complete turns to compact"));
    }
    let cut = if keep_recent_turns == 0 {
        ids.len()
    } else {
        turns[turns.len() - keep_recent_turns]
    };
    let (folded, kept) = ids.split_at(cut);
    check_tool_pairs(tx, folded)?;
    check_tool_pairs(tx, kept)?;
    let covered_head = folded[folded.len() - 1];
    let mut origins: Vec<_> = origins_of(tx, folded)?.into_iter().collect();
    origins.sort_unstable();
    let mut anchors = BTreeMap::new();
    let mut remaining = MAX_IMPORT_BYTES;
    let mut stmt = tx.prepare_cached("SELECT observations_json FROM messages WHERE id=?")?;
    for id in folded {
        let raw: String = stmt.query_row([id], |r| r.get(0))?;
        remaining = remaining
            .checked_sub(raw.len())
            .ok_or_else(|| Error::conflict("checkpoint observations exceed budget"))?;
        if raw != "[]" {
            let observations: Vec<Observation> =
                serde_json::from_str(&raw).map_err(|e| Error::internal(e.to_string()))?;
            for obs in observations {
                anchors.insert((obs.target_kind.clone(), obs.target_id.clone()), obs);
            }
        }
    }
    drop(stmt);
    let observations: Vec<_> = anchors.into_values().collect();
    let id = MessageId::new()?;
    let payload =
        json!({"summary":summary,"covered_head":covered_head,"covered_count":folded.len()});
    let mut next = append_prepared(
        tx,
        bid,
        Some(head),
        NewMessage {
            id,
            inbox_id: None,
            kind: "checkpoint",
            payload: &payload,
            observations: &observations,
            origins: &origins,
            run_id: None,
            turn_id: Some(id),
            send_to_llm: true,
        },
    )?;
    for &id in kept {
        let record = read_record(tx, id, &mut remaining)?;
        next = append_copy(tx, bid, Some(next), head, record, None)?;
    }
    if kept.is_empty() {
        tx.prepare_cached("INSERT INTO turn_settled(message_id) SELECT ? FROM turn_settled WHERE message_id=? ON CONFLICT(message_id) DO NOTHING")?.execute((next,head))?;
        tx.stage_graph();
    }
    Ok(Change {
        head_message_id: next,
        appended: 1 + kept.len(),
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MergeRequest {
    source_head: MessageId,
    target_head: Option<MessageId>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointRequest {
    summary: String,
    keep_recent_turns: Option<usize>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Subscription {
    target_kind: String,
    target_id: String,
    muted: bool,
}

pub fn routes() -> Router<App> {
    Router::new()
        .route("/branches/{bid}/merge", post(merge_route))
        .route("/branches/{bid}/checkpoint", post(checkpoint_route))
        .route("/branches/{bid}/subscriptions", put(subscription_route))
}

async fn change(
    app: App,
    bid: BranchId,
    apply: impl FnOnce(&mut DbTx<'_>) -> Result<Change> + Send + 'static,
) -> Result<Json<Change>> {
    if let WriterTarget::Remote(peer) = app.exec.resolve_branch_writer(bid, true).await? {
        return Err(Error::conflict(format!("branch is running on {peer}")));
    }
    app.db
        .write(apply, move |s, change| {
            s.bump_view_rev(bid);
            s.streams.publish_branch(bid, "branch.reset", json!({}));
            s.publish_global(
                "graph.changed",
                json!({"branch_id":bid,"head_message_id":change.head_message_id}),
            );
            Ok(Json(change))
        })
        .await
}
async fn merge_route(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Json(req): Json<MergeRequest>,
) -> Result<Json<Change>> {
    change(app, bid, move |tx| {
        merge(tx, bid, req.target_head, req.source_head)
    })
    .await
}
async fn checkpoint_route(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Json(req): Json<CheckpointRequest>,
) -> Result<Json<Change>> {
    change(app, bid, move |tx| {
        if matches!(
            branch(tx, bid)?.status,
            BranchStatus::Running | BranchStatus::Pausing
        ) {
            return Err(Error::conflict("pause the branch before checkpointing"));
        }
        checkpoint(tx, bid, &req.summary, req.keep_recent_turns.unwrap_or(1))
    })
    .await
}
async fn subscription_route(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Json(req): Json<Subscription>,
) -> Result<axum::http::StatusCode> {
    app.db.write(move |tx| {
        branch(tx,bid)?;
        match req.target_kind.as_str() {
            "entry" => {
                let id: crate::id::EntryId = req.target_id.parse().map_err(Error::bad)?;
                if !tx.prepare_cached("SELECT 1 FROM entries WHERE id=? AND deleted=0")?.exists([id])?
                    && !tx.prepare_cached("SELECT 1 FROM branch_observations WHERE branch_id=?1 AND target_kind='entry' AND target_id=?2")?.exists((bid,id))? {
                    return Err(Error::not_found("entry not found"));
                }
            }
            "skills_catalog" if req.target_id == "/skills" => (),
            _=>return Err(Error::bad("invalid subscription target")),
        }
        let ts=tx.tick_hlc()?;
        if !tx.prepare_cached("SELECT 1 FROM branch_subscriptions WHERE branch_id=? AND target_kind=? AND target_id=?")?.exists((bid,&req.target_kind,&req.target_id))?
            && tx.prepare_cached("SELECT 1 FROM branch_subscriptions WHERE branch_id=? LIMIT 1 OFFSET ?")?.exists((bid,super::MAX_BRANCH_SUBSCRIPTIONS as i64-1))? {
            return Err(Error::bad("branch subscription limit reached"));
        }
        let params = params![bid,req.target_kind,req.target_id,req.muted,ts];
        tx.prepare_cached("INSERT INTO branch_subscriptions(branch_id,target_kind,target_id,muted,hlc_ts) VALUES(?1,?2,?3,?4,?5)
            ON CONFLICT(branch_id,target_kind,target_id) DO UPDATE SET muted=excluded.muted,hlc_ts=excluded.hlc_ts")?.execute(params)?;
        tx.stage_graph();
        Ok(())
    },move |s,()| { s.bump_view_rev(bid); s.streams.publish_branch(bid,"branch.reset",json!({})); Ok(axum::http::StatusCode::NO_CONTENT) }).await
}
