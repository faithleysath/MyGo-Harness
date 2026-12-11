//! Immutable dialogue messages and the indexed active prefix of each branch.

mod history;
mod validation;

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    Error, Result,
    id::{BranchId, InboxId, MessageId, RunId},
    store::DbTx,
};

pub(crate) use history::validate_transition;
pub use history::{checkpoint, routes};
pub(crate) use validation::validate_prepared_message;
pub use validation::{replay_message, validate_message};

pub(crate) const MAX_BRANCH_SUBSCRIPTIONS: usize = 256;
const MAX_PREFIX: usize = 32_768;
const MAX_OBSERVATIONS: usize = 1024;
const MAX_MESSAGE_BYTES: usize = 8 * 1024 * 1024;
pub(crate) const TOOL_RESULT_TEXT_BYTES: usize = 256 * 1024;
const MAX_OBSERVATION_BYTES: usize = 512 * 1024;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub target_kind: String,
    pub target_id: String,
    pub seen_revision_id: String,
    #[serde(alias = "deps")]
    pub deps_json: Value,
    #[serde(default)]
    pub comments_hash: String,
}

pub(crate) fn encode_observations(observations: &[Observation]) -> Result<String> {
    if observations.len() > MAX_OBSERVATIONS {
        return Err(Error::bad("too many observations on one message"));
    }
    for obs in observations {
        if obs.target_kind.is_empty()
            || obs.target_kind.len() > 128
            || obs.target_id.len() > 4096
            || obs.seen_revision_id.len() > 256
            || obs.comments_hash.len() > 256
            || !obs.deps_json.is_array()
        {
            return Err(Error::bad("invalid observation target or dependencies"));
        }
    }
    let json = serde_json::to_string(observations).map_err(|e| Error::bad(e.to_string()))?;
    if json.len() > MAX_OBSERVATION_BYTES {
        return Err(Error::bad("message observations exceed the byte limit"));
    }
    Ok(json)
}

fn fold_observations(conn: &Connection, bid: BranchId, observations: &[Observation]) -> Result<()> {
    if observations.is_empty() {
        return Ok(());
    }
    let mut stmt = conn.prepare_cached(
        "INSERT INTO branch_observations(branch_id,target_kind,target_id,seen_revision_id,deps_json,comments_hash)
         VALUES(?1,?2,?3,?4,?5,?6)
         ON CONFLICT(branch_id,target_kind,target_id) DO UPDATE SET
           seen_revision_id=excluded.seen_revision_id,deps_json=excluded.deps_json,
           comments_hash=excluded.comments_hash",
    )?;
    for obs in observations {
        stmt.execute(params![
            bid,
            obs.target_kind,
            obs.target_id,
            obs.seen_revision_id,
            obs.deps_json,
            obs.comments_hash
        ])?;
    }
    Ok(())
}

/// Empty branches have no head. A writer must choose how to reconcile concurrent heads.
pub fn single_head(conn: &Connection, bid: BranchId) -> Result<Option<MessageId>> {
    let mut stmt = conn.prepare_cached(
        "SELECT h.message_id FROM branches b LEFT JOIN branch_heads h ON h.branch_id=b.id
         WHERE b.id=? AND b.deleted=0 LIMIT 2",
    )?;
    let mut rows = stmt.query([bid])?;
    let first = rows
        .next()?
        .ok_or_else(|| Error::not_found("branch not found"))?
        .get(0)?;
    if rows.next()?.is_some() {
        return Err(Error::conflict(
            "branch has concurrent heads; select heads to merge or fork",
        ));
    }
    Ok(first)
}

/// Only visits the specified prefix. A checkpoint carries its own observation and origin anchors.
pub fn prefix(conn: &Connection, head: MessageId) -> Result<Vec<MessageId>> {
    let mut stmt =
        conn.prepare_cached("SELECT parent_id,depth,kind='checkpoint' FROM messages WHERE id=?")?;
    let mut ids = Vec::new();
    let mut next = Some(head);
    let mut child_depth = None;
    while let Some(id) = next {
        if ids.len() == MAX_PREFIX {
            return Err(Error::conflict(
                "dialogue prefix exceeds the projection budget",
            ));
        }
        let (parent, depth, checkpoint): (Option<MessageId>, i64, bool) = stmt
            .query_row([id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .optional()?
            .ok_or_else(|| Error::conflict("incomplete message prefix"))?;
        if depth < 0
            || child_depth.is_some_and(|d| depth.checked_add(1) != Some(d))
            || (parent.is_none() && depth != 0)
        {
            return Err(Error::conflict("inconsistent message depth"));
        }
        ids.push(id);
        if checkpoint {
            break;
        }
        child_depth = Some(depth);
        next = parent;
    }
    ids.reverse();
    Ok(ids)
}

fn reset_projection(conn: &Connection, bid: BranchId) -> Result<()> {
    conn.prepare_cached("DELETE FROM branch_context WHERE branch_id=?")?
        .execute([bid])?;
    conn.prepare_cached("DELETE FROM branch_observations WHERE branch_id=?")?
        .execute([bid])?;
    Ok(())
}

fn restore_projection(tx: &mut DbTx<'_>, bid: BranchId, ids: &[MessageId]) -> Result<()> {
    reset_projection(tx, bid)?;
    let mut index = tx.prepare_cached(
        "INSERT INTO branch_context(branch_id,position,message_id) VALUES(?,?,?)",
    )?;
    let mut read = tx.prepare_cached("SELECT observations_json FROM messages WHERE id=?")?;
    let mut remaining = 16 * 1024 * 1024usize;
    for (i, id) in ids.iter().enumerate() {
        index.execute(params![bid, i as i64 + 1, id])?;
        let data: String = read.query_row([id], |r| r.get(0))?;
        if data != "[]" {
            remaining = remaining
                .checked_sub(data.len())
                .ok_or_else(|| Error::conflict("observation rebuild exceeds byte budget"))?;
            let obs: Vec<Observation> =
                serde_json::from_str(&data).map_err(|e| Error::internal(e.to_string()))?;
            fold_observations(tx, bid, &obs)?;
        }
    }
    drop((index, read));
    tx.invalidate_validation(bid);
    Ok(())
}

fn add_head_tag(tx: &DbTx<'_>, bid: BranchId, id: MessageId, tag: &str) -> Result<bool> {
    let key = (bid, id, tag);
    if tx.prepare_cached(
        "INSERT INTO branch_head_adds(branch_id,message_id,tag) VALUES(?,?,?) ON CONFLICT DO NOTHING",
    )?.execute(key)? == 0 {
        return Ok(false);
    }
    Ok(tx.prepare_cached(
        "INSERT INTO branch_heads(branch_id,message_id,live_tags) SELECT ?1,?2,1
         WHERE NOT EXISTS(SELECT 1 FROM branch_head_removals WHERE branch_id=?1 AND message_id=?2 AND tag=?3)
         ON CONFLICT(branch_id,message_id) DO UPDATE SET live_tags=live_tags+1 RETURNING live_tags=1",
    )?.query_row(key, |r| r.get(0)).optional()?.unwrap_or(false))
}

pub(crate) fn apply_head_tag(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    id: MessageId,
    tag: &str,
    removed: bool,
) -> Result<()> {
    let changed = if removed {
        let had_tag = tx.prepare_cached(
            "INSERT INTO branch_head_removals(branch_id,message_id,tag) VALUES(?1,?2,?3) ON CONFLICT DO NOTHING
             RETURNING EXISTS(SELECT 1 FROM branch_head_adds WHERE branch_id=?1 AND message_id=?2 AND tag=?3)",
        )?.query_row((bid, id, tag), |r| r.get::<_, bool>(0)).optional()?;
        if had_tag != Some(true) {
            return Ok(());
        }
        let last = tx
            .prepare_cached(
                "DELETE FROM branch_heads WHERE branch_id=? AND message_id=? AND live_tags=1",
            )?
            .execute((bid, id))?
            != 0;
        if !last {
            tx.prepare_cached(
                "UPDATE branch_heads SET live_tags=live_tags-1 WHERE branch_id=? AND message_id=?",
            )?
            .execute((bid, id))?;
        }
        last
    } else {
        add_head_tag(tx, bid, id, tag)?
    };
    if changed {
        refresh_head_projection(tx, bid)?;
    }
    Ok(())
}

fn refresh_head_projection(tx: &mut DbTx<'_>, bid: BranchId) -> Result<()> {
    let head = tx.prepare_cached(
        "SELECT min(message_id) FROM (SELECT message_id FROM branch_heads WHERE branch_id=? LIMIT 2)
         HAVING count(*)=1",
    )?.query_row([bid], |r| r.get::<_, MessageId>(0)).optional()?;
    if let Some(head) = head {
        let latest:Option<MessageId>=tx.prepare_cached("SELECT message_id FROM branch_context WHERE branch_id=? ORDER BY position DESC LIMIT 1")?.query_row([bid],|r|r.get(0)).optional()?;
        let (parent, kind, obs): (Option<MessageId>, String, String) = tx.query_row(
            "SELECT parent_id,kind,observations_json FROM messages WHERE id=?",
            [head],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        if latest == parent && kind != "checkpoint" {
            tx.execute("INSERT INTO branch_context(branch_id,position,message_id) SELECT ?1,coalesce(max(position),0)+1,?2 FROM branch_context WHERE branch_id=?1",(bid,head))?;
            let obs: Vec<Observation> =
                serde_json::from_str(&obs).map_err(|_| Error::bad("invalid observations"))?;
            fold_observations(tx, bid, &obs)?;
        } else if latest != Some(head) {
            let ids = prefix(tx, head)?;
            restore_projection(tx, bid, &ids)?;
        }
    } else {
        reset_projection(tx, bid)?;
    }
    tx.invalidate_validation(bid);
    Ok(())
}

pub fn set_head(tx: &mut DbTx<'_>, bid: BranchId, head: Option<MessageId>) -> Result<()> {
    let old = single_head(tx, bid)?;
    if old == head {
        return Ok(());
    }
    let ids = match head {
        Some(id) => {
            let ids = prefix(tx, id)?;
            history::check_tool_pairs(tx, &ids)?;
            ids
        }
        None => Vec::new(),
    };
    restore_projection(tx, bid, &ids)?;
    replace_head(tx, bid, old, head)
}

fn replace_head(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    parent: Option<MessageId>,
    head: Option<MessageId>,
) -> Result<()> {
    if let Some(old) = parent {
        // Only tags visible to this writer can be retired. A concurrent re-add keeps its own tag.
        tx.prepare_cached(
            "INSERT INTO branch_head_removals(branch_id,message_id,tag)
             SELECT branch_id,message_id,tag FROM branch_head_adds WHERE branch_id=? AND message_id=?
             ON CONFLICT DO NOTHING",
        )?.execute((bid, old))?;
        tx.prepare_cached("DELETE FROM branch_heads WHERE branch_id=? AND message_id=?")?
            .execute((bid, old))?;
    }
    if let Some(id) = head {
        let tag = tx.tick_hlc()?;
        add_head_tag(tx, bid, id, &tag)?;
    }
    tx.prepare_cached(
        "UPDATE branches SET updated_at=max(updated_at,?2) WHERE id=?1 AND deleted=0",
    )?
    .execute((bid, crate::utc::now_ms()))?;
    tx.stage_graph();
    Ok(())
}

pub(crate) struct NewMessage<'a> {
    pub id: MessageId,
    pub inbox_id: Option<InboxId>,
    pub kind: &'a str,
    pub payload: &'a Value,
    pub observations: &'a [Observation],
    pub origins: &'a [MessageId],
    pub run_id: Option<RunId>,
    pub turn_id: Option<MessageId>,
    pub send_to_llm: bool,
}

/// Caller owns the parent selection and media pins. The SQLite write transaction owns both.
pub(crate) fn append_prepared(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    parent: Option<MessageId>,
    msg: NewMessage<'_>,
) -> Result<MessageId> {
    validate_prepared_message(msg.kind, msg.payload)?;
    let payload = serde_json::to_string(msg.payload).map_err(|e| Error::bad(e.to_string()))?;
    if payload.len() > MAX_MESSAGE_BYTES || msg.origins.len() > MAX_PREFIX {
        return Err(Error::bad("message exceeds storage budget"));
    }
    let observations = encode_observations(msg.observations)?;
    let origins = serde_json::to_string(msg.origins).map_err(|e| Error::internal(e.to_string()))?;
    let (depth, inherited_turn): (i64, Option<MessageId>) = match parent {
        Some(id) => tx.prepare_cached(
            "SELECT depth+1,CASE WHEN NOT EXISTS(SELECT 1 FROM turn_settled WHERE message_id=?1)
                                THEN turn_id END
             FROM messages WHERE id=?1",
        )?.query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))?,
        None => (0, None),
    };
    let turn = msg.turn_id.or(inherited_turn).unwrap_or(msg.id);
    tx.prepare_cached(
        "INSERT INTO messages(id,parent_id,depth,branch_origin_id,kind,turn_id,run_id,payload_json,
                              observations_json,source_origin_ids_json,send_to_llm,created_at,inbox_id,origin_node_id)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
    )?
    .execute(params![
        msg.id,
        parent,
        depth,
        bid,
        msg.kind,
        turn,
        msg.run_id,
        payload,
        observations,
        origins,
        msg.send_to_llm,
        crate::utc::now_ms(),
        msg.inbox_id,
        tx.node_id,
    ])?;
    crate::cluster::proofs::Proof::Message.sign(tx, msg.id.as_str())?;
    tx.stage_graph();
    if msg.kind == "checkpoint" {
        reset_projection(tx, bid)?;
        tx.invalidate_validation(bid);
    }
    tx.prepare_cached(
        "INSERT INTO branch_context(branch_id,position,message_id)
         SELECT ?1,coalesce(max(position),0)+1,?2 FROM branch_context WHERE branch_id=?1",
    )?
    .execute((bid, msg.id))?;
    fold_observations(tx, bid, msg.observations)?;
    replace_head(tx, bid, parent, Some(msg.id))?;
    Ok(msg.id)
}

pub fn append_message(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    parent: Option<MessageId>,
    kind: &str,
    payload: &Value,
    observations: &[Observation],
    run_id: Option<RunId>,
) -> Result<MessageId> {
    append_message_as(
        tx,
        bid,
        parent,
        kind,
        payload,
        observations,
        run_id,
        crate::media::LOCAL_PRINCIPAL,
    )
}

#[allow(
    clippy::too_many_arguments,
    reason = "each append must carry the expected prefix, immutable facts and authenticated media principal"
)]
pub fn append_message_as(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    parent: Option<MessageId>,
    kind: &str,
    payload: &Value,
    observations: &[Observation],
    run_id: Option<RunId>,
    principal: &str,
) -> Result<MessageId> {
    if single_head(tx, bid)? != parent {
        return Err(Error::conflict("branch head changed"));
    }
    if matches!(kind, "merge_import" | "checkpoint") {
        return Err(Error::bad("use the merge or checkpoint operation"));
    }
    validate_message(kind, payload)?;
    if run_id.is_none() {
        validate_transition(tx, parent, kind, payload)?;
    }
    let id = MessageId::new()?;
    let mut payload = payload.clone();
    if let Some(parts) = message_parts_mut(kind, &mut payload) {
        crate::media::bind_message_parts(tx, id, parts, principal)?;
    }
    append_prepared(
        tx,
        bid,
        parent,
        NewMessage {
            id,
            inbox_id: None,
            kind,
            payload: &payload,
            observations,
            origins: &[],
            run_id,
            turn_id: None,
            send_to_llm: true,
        },
    )
}

pub fn append_marker(
    tx: &mut DbTx<'_>,
    bid: BranchId,
    parent: Option<MessageId>,
    payload: &Value,
) -> Result<MessageId> {
    if single_head(tx, bid)? != parent {
        return Err(Error::conflict("branch head changed"));
    }
    if payload["notify"] != false || !payload["content"].as_array().is_some_and(Vec::is_empty) {
        return Err(Error::bad(
            "a marker requires empty content and notify=false",
        ));
    }
    append_prepared(
        tx,
        bid,
        parent,
        NewMessage {
            id: MessageId::new()?,
            inbox_id: None,
            kind: "external_event",
            payload,
            observations: &[],
            origins: &[],
            run_id: None,
            turn_id: None,
            send_to_llm: false,
        },
    )
}

pub(crate) fn message_parts_mut<'a>(kind: &str, payload: &'a mut Value) -> Option<&'a mut Value> {
    let field = if kind == "tool_result" {
        "output"
    } else {
        "content"
    };
    payload.get_mut(field).filter(|v| v.is_array())
}
