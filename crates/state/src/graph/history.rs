use mygo_tools::ToolPairs;
use mygo_types::{
    BranchStatus,
    id::{BranchId, MessageId, RunId},
};
use std::collections::HashSet;

use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use serde_json::{Value, json};

use super::{
    MAX_PREFIX, NewMessage, Observation, append_prepared, prefix, replay_message,
    restore_projection, single_head,
};
use crate::{
    Error, Result,
    store::{Db, DbTx, branch},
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

pub(super) fn check_tool_pairs(conn: &Connection, ids: &[MessageId]) -> Result<()> {
    let mut pairs = ToolPairs::<String>::default();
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
    pairs.finish().map_err(Into::into)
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
    let mut pairs = ToolPairs::<&str>::default();
    for (previous, call) in tail.iter().rev() {
        pairs.visit(previous, call.as_deref())?;
    }
    pairs
        .visit(kind, payload["call_id"].as_str())
        .map_err(Into::into)
}

// A message can be a head on several forks. A historical head remains
// addressable after a branch advances, via its immutable add tag.
fn source_branch(
    conn: &Connection,
    head: MessageId,
    requested: Option<BranchId>,
) -> Result<BranchId> {
    if let Some(id) = requested {
        if !conn
            .prepare_cached("SELECT 1 FROM branch_head_adds WHERE branch_id=? AND message_id=?")?
            .exists((id, head))?
        {
            return Err(Error::conflict(
                "source head does not belong to the selected branch",
            ));
        }
        return Ok(id);
    }
    for sql in [
        "SELECT h.branch_id FROM branch_heads h JOIN branches b ON b.id=h.branch_id WHERE h.message_id=? AND b.deleted=0 LIMIT 2",
        "SELECT DISTINCT branch_id FROM branch_head_adds WHERE message_id=? LIMIT 2",
    ] {
        let mut stmt = conn.prepare_cached(sql)?;
        let mut rows = stmt.query([head])?;
        if let Some(row) = rows.next()? {
            let id = row.get(0)?;
            if rows.next()?.is_some() {
                return Err(Error::conflict(
                    "ambiguous source head, specify source_branch_id",
                ));
            }
            return Ok(id);
        }
    }
    Err(Error::conflict("source branch history has not arrived"))
}

/// Copy one flat source record. Repeated imports retain the same original IDs and never nest.
fn append_copy(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    parent: Option<MessageId>,
    source_head: MessageId,
    record: Record,
    target_model: Option<(&str, &str, &str)>,
    source_branch_id: BranchId,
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
    let (kind, body) = if kind == "reasoning"
        && target_model.is_some_and(|(protocol, provider, model)| {
            body["protocol"].as_str() != Some(protocol)
                || body["provider_id"].as_str() != Some(provider)
                || body["model_key"].as_str() != Some(model)
        }) {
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
    let payload = json!({"source_head":source_head,"source_message_id":original,
        "source_branch_id":source_branch_id,"kind":kind,"payload":body});
    append_prepared(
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
    )
}

#[derive(Serialize)]
pub struct Change {
    head_message_id: MessageId,
    appended: usize,
}

fn merge(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    target_head: Option<MessageId>,
    source_head: MessageId,
    source_branch_id: Option<BranchId>,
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
    let source_branch_id = source_branch(tx, source_head, source_branch_id)?;
    let mut head = target;
    let mut appended = 0;
    let mut remaining = MAX_IMPORT_BYTES;
    let mut imported_tools = ToolPairs::<String>::default();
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
            source_branch_id,
        )?);
        appended += 1;
    }
    imported_tools.finish()?;
    let head = head.ok_or_else(|| Error::conflict("empty merge"))?;
    if source_branch_id == bid && source_head != head && branch.heads.contains(&source_head) {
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

impl Db {
    pub async fn merge_history(
        &self,
        bid: BranchId,
        target_head: Option<MessageId>,
        source_head: MessageId,
        source_branch_id: Option<BranchId>,
    ) -> Result<Change> {
        self.write(
            move |tx| merge(tx, bid, target_head, source_head, source_branch_id),
            move |s, change| {
                s.bump_view_rev(bid);
                s.streams.publish_branch(bid, "branch.reset", json!({}));
                s.publish_global(
                    "graph.changed",
                    json!({"branch_id":bid,"head_message_id":change.head_message_id}),
                );
                Ok(change)
            },
        )
        .await
    }

    pub async fn set_branch_subscription(
        &self,
        bid: BranchId,
        target_kind: String,
        target_id: String,
        muted: bool,
    ) -> Result<()> {
        self.write(
            move |tx| {
                branch(tx, bid)?;
                let existing = tx.prepare_cached(
                    "SELECT muted FROM branch_subscriptions WHERE branch_id=? AND target_kind=? AND target_id=?",
                )?.query_row((bid, &target_kind, &target_id), |r| r.get::<_, bool>(0)).optional()?;
                match target_kind.as_str() {
                    "entry" => {
                        let id: mygo_types::id::EntryId = target_id.parse().map_err(Error::bad)?;
                        if (!muted || existing.is_none()) && !tx.prepare_cached("SELECT 1 FROM entries WHERE id=? AND deleted=0")?.exists([id])?
                            && !tx.prepare_cached(
                                "SELECT 1 FROM branch_observations WHERE branch_id=?1 AND target_kind='entry' AND target_id=?2",
                            )?.exists((bid, id))?
                            && (!muted || !tx.prepare_cached(
                                "SELECT 1 FROM inbox i, json_each(i.observations_json) o
                                 WHERE i.branch_id=?1 AND i.withdrawn=0 AND i.consumed_by_message_id IS NULL
                                   AND json_extract(o.value,'$.target_kind')='entry'
                                   AND json_extract(o.value,'$.target_id')=?2",
                            )?.exists((bid, id))?)
                        {
                            return Err(Error::not_found("entry not found"));
                        }
                    }
                    "skills_catalog" if target_id == "/skills" => (),
                    _ => return Err(Error::bad("invalid subscription target")),
                }
                let ts = tx.tick_hlc()?;
                if !muted && existing != Some(false)
                    && tx.prepare_cached(
                        "SELECT 1 FROM branch_subscriptions WHERE branch_id=? AND muted=0 LIMIT 1 OFFSET ?",
                    )?.exists((bid, super::MAX_BRANCH_SUBSCRIPTIONS as i64 - 1))?
                {
                    return Err(Error::bad("branch subscription limit reached"));
                }
                tx.prepare_cached(
                    "INSERT INTO branch_subscriptions(branch_id,target_kind,target_id,muted,hlc_ts) VALUES(?1,?2,?3,?4,?5)
                     ON CONFLICT(branch_id,target_kind,target_id) DO UPDATE SET muted=excluded.muted,hlc_ts=excluded.hlc_ts",
                )?.execute(params![bid, target_kind, target_id, muted, ts])?;
                tx.stage_graph();
                Ok(())
            },
            move |s, ()| {
                s.bump_view_rev(bid);
                s.streams.publish_branch(bid, "branch.reset", json!({}));
                Ok(())
            },
        )
        .await
    }
}
