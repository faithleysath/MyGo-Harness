use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    App, Error, Result, graph,
    id::{BranchId, MessageId, RunId},
};

const PAGE_BYTES: usize = 512 * 1024;
const ROW_BYTES: usize = 192 * 1024;
const MAX_ROWS: usize = 200;
const SCAN_ROWS: usize = 256;

#[derive(Deserialize, Default)]
pub(super) struct ReadOptions {
    head_message_id: Option<MessageId>,
    #[serde(default)]
    after_position: i64,
    cursor: Option<i64>,
    limit: Option<usize>,
    #[serde(default)]
    ids: Vec<MessageId>,
    #[serde(default)]
    kinds: Vec<String>,
    #[serde(default)]
    q: String,
    #[serde(default)]
    all_branches: bool,
    custom_type: Option<String>,
    #[serde(default)]
    pub latest: bool,
}

impl ReadOptions {
    pub fn parse(args: Value) -> Result<Self> {
        let opts: Self = serde_json::from_value(args)
            .map_err(|e| Error::bad(format!("invalid history options: {e}")))?;
        if opts.after_position < 0
            || opts.cursor.is_some_and(|n| n < 0)
            || opts.ids.len() > MAX_ROWS
            || opts.q.len() > 1024
            || opts.kinds.len() > 16
            || opts.kinds.iter().any(|k| k.len() > 32)
            || opts.custom_type.as_ref().is_some_and(|s| s.len() > 256)
        {
            return Err(Error::bad("extension history options exceed the limit"));
        }
        Ok(opts)
    }
    fn limit(&self) -> usize {
        self.limit.unwrap_or(64).clamp(1, MAX_ROWS)
    }
}

fn message(conn: &Connection, id: MessageId) -> Result<(Value, usize)> {
    let mut stmt = conn.prepare_cached("SELECT branch_origin_id,parent_id,turn_id,run_id,kind,send_to_llm,created_at,
        length(CAST(payload_json AS BLOB)), CASE WHEN length(CAST(payload_json AS BLOB))<=?2 THEN payload_json END
        FROM messages WHERE id=?1")?;
    let mut rows = stmt.query(params![id, ROW_BYTES as i64])?;
    let r = rows
        .next()?
        .ok_or_else(|| Error::conflict("missing message in branch history"))?;
    let payload_bytes = r.get::<_, u32>(7)? as usize;
    let mut value = json!({"id":id,"branch_id":r.get::<_,BranchId>(0)?,"parent_id":r.get::<_,Option<MessageId>>(1)?,
        "turn_id":r.get::<_,Option<MessageId>>(2)?,"run_id":r.get::<_,Option<RunId>>(3)?,"kind":r.get::<_,String>(4)?,
        "send_to_llm":r.get::<_,bool>(5)?,"created_at":r.get::<_,i64>(6)?,"payload_bytes":payload_bytes,
        "payload":r.get::<_,Option<Value>>(8)?});
    if payload_bytes > ROW_BYTES {
        value["omitted"] = json!("payload_exceeds_byte_limit");
    }
    let mut budget = if payload_bytes > ROW_BYTES {
        512
    } else {
        payload_bytes + 512
    };
    let mut parts = Vec::new();
    let mut refs = conn.prepare_cached("SELECT slot,mime_type,filename,byte_len FROM blob_refs
        WHERE owner_kind='message_part' AND owner_id=?1 AND scope='workspace' ORDER BY slot LIMIT 257")?;
    let mut rows = refs.query([id])?;
    while let Some(r) = rows.next()? {
        let slot: String = r.get(0)?;
        let mime: String = r.get(1)?;
        let filename: String = r.get(2)?;
        let cost = 256 + 6 * (slot.len() + mime.len() + filename.len());
        if parts.len() == 256 || budget.saturating_add(cost) > ROW_BYTES + 64 * 1024 {
            value["parts_truncated"] = Value::Bool(true);
            break;
        }
        budget += cost;
        parts.push(
            json!({"source":{"owner_kind":"message_part","owner_id":id,"slot":slot},
            "mime_type":mime,"filename":filename,"byte_len":r.get::<_,i64>(3)?}),
        );
    }
    value["parts"] = Value::Array(parts);
    Ok((value, budget))
}

fn marker_matches(row: &Value, source: &str, custom_type: Option<&str>) -> Result<bool> {
    let (kind, body) =
        graph::replay_message(row["kind"].as_str().unwrap_or_default(), &row["payload"])?;
    Ok(kind == "external_event"
        && body["event_type"] == "ext_marker"
        && body["source"] == source
        && custom_type.is_none_or(|want| body["metadata"]["custom_type"].as_str() == Some(want)))
}

// Scratch is empty after restart. Follow only the immutable parent chain, releasing the
// SQLite worker between batches. Imported markers carry their replay payload inline.
pub(super) async fn latest_marker(
    app: &App,
    bid: BranchId,
    opts: ReadOptions,
    source: String,
) -> Result<Value> {
    let head = app
        .db
        .call(move |s| graph::single_head(&s.conn, bid))
        .await?;
    if opts.head_message_id.is_some_and(|id| Some(id) != head) {
        return Err(Error::conflict("branch head changed"));
    }
    let mut next = head;
    let mut child_depth = i64::MAX;
    let mut found = None;
    for _ in 0..256 {
        if next.is_none() {
            break;
        }
        let source = source.clone();
        let kind = opts.custom_type.clone();
        let (cursor, depth, row) = app
            .db
            .call(move |s| {
                let mut stmt = s.conn.prepare_cached(
                    "SELECT depth,parent_id,send_to_llm FROM messages WHERE id=?1",
                )?;
                for _ in 0..128 {
                    let Some(id) = next else { break };
                    let (depth, parent, send): (i64, Option<MessageId>, bool) =
                        stmt.query_row([id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
                    if depth < 0 || depth >= child_depth {
                        return Err(Error::conflict("invalid message prefix"));
                    }
                    child_depth = depth;
                    next = parent;
                    if !send {
                        let (row, _) = message(&s.conn, id)?;
                        if marker_matches(&row, &source, kind.as_deref())? {
                            return Ok((None, depth, Some(row)));
                        }
                    }
                }
                Ok((next, child_depth, None))
            })
            .await?;
        next = cursor;
        child_depth = depth;
        if row.is_some() {
            found = row;
            break;
        }
    }
    if next.is_some() {
        return Err(Error::conflict("marker history exceeds the prefix budget"));
    }
    Ok(
        json!({"head_message_id":head,"messages":found.into_iter().collect::<Vec<_>>(),"next_position":null}),
    )
}

pub(super) fn read_messages(
    conn: &Connection,
    bid: BranchId,
    opts: ReadOptions,
    marker_source: Option<&str>,
) -> Result<Value> {
    let head = graph::single_head(conn, bid)?;
    if opts.head_message_id.is_some_and(|id| Some(id) != head) {
        return Err(Error::conflict("branch head changed"));
    }
    let mut out = Vec::new();
    let mut next = None;
    let mut remaining = PAGE_BYTES;
    let mut scan_budget = PAGE_BYTES * 4;
    let mut position = opts.after_position;
    let mut stmt = conn.prepare_cached("SELECT bc.position,m.id,m.send_to_llm FROM branch_context bc JOIN messages m ON m.id=bc.message_id
        WHERE bc.branch_id=?1 AND bc.position>?2 ORDER BY bc.position LIMIT ?3")?;
    let mut rows = stmt.query(params![bid, position, SCAN_ROWS as i64 + 1])?;
    let mut scanned = 0;
    while let Some(r) = rows.next()? {
        if scanned == SCAN_ROWS || scan_budget == 0 || out.len() == opts.limit() {
            next = Some(position);
            break;
        }
        scanned += 1;
        let this: i64 = r.get(0)?;
        if marker_source.is_some() && r.get::<_, bool>(2)? {
            position = this;
            continue;
        }
        let (mut row, cost) = message(conn, r.get(1)?)?;
        scan_budget = scan_budget
            .saturating_sub(cost.max(row["payload_bytes"].as_u64().unwrap_or(0) as usize));
        if let Some(source) = marker_source
            && !marker_matches(&row, source, opts.custom_type.as_deref())?
        {
            position = this;
            continue;
        }
        let Some(left) = remaining.checked_sub(cost) else {
            next = Some(position);
            break;
        };
        remaining = left;
        position = this;
        row["position"] = json!(position);
        out.push(row);
    }
    Ok(json!({"head_message_id":head,"messages":out,"next_position":next}))
}

pub(super) fn read_history(conn: &Connection, bid: BranchId, opts: ReadOptions) -> Result<Value> {
    let head = graph::single_head(conn, bid)?;
    if opts.head_message_id.is_some_and(|id| Some(id) != head) {
        return Err(Error::conflict("branch head changed"));
    }
    let mut candidates: Vec<(i64, Option<MessageId>)> = Vec::new();
    let explicit = !opts.ids.is_empty();
    let mut cursor = opts.cursor.unwrap_or(if explicit { 0 } else { i64::MAX });
    if explicit {
        // A fork can inherit an archived message whose branch_origin_id belongs to its parent.
        // Intersect requested ids with the active checkpoint's frozen origins once per page.
        let wanted: std::collections::HashSet<MessageId> = opts.ids.iter().copied().collect();
        let mut archived = std::collections::HashSet::new();
        let mut origins=conn.prepare_cached("SELECT j.value FROM branch_context c JOIN messages m ON m.id=c.message_id
            JOIN json_each(m.source_origin_ids_json) j WHERE c.branch_id=?1 AND c.position=1 AND m.kind='checkpoint' LIMIT 32769")?;
        let mut rows = origins.query([bid])?;
        while let Some(r) = rows.next()? {
            let id: MessageId = r.get(0)?;
            if wanted.contains(&id) {
                archived.insert(id);
            }
        }
        let mut stmt = conn.prepare_cached("SELECT 1 FROM messages m WHERE m.id=?1 AND (
            EXISTS(SELECT 1 FROM branch_context WHERE branch_id=?2 AND message_id=m.id) OR m.branch_origin_id=?2
            OR (?3 AND EXISTS(SELECT 1 FROM branches b WHERE b.id=m.branch_origin_id AND b.deleted=0)))")?;
        for (idx, id) in opts.ids.iter().enumerate().skip(cursor as usize) {
            if archived.contains(id)
                || stmt
                    .query_row(params![id, bid, opts.all_branches], |_| Ok(()))
                    .optional()?
                    .is_some()
            {
                candidates.push(((idx + 1) as i64, Some(*id)));
            }
        }
    } else if opts.all_branches {
        // This cursor is local insertion order. Branch replay always uses its materialized position.
        candidates = conn
            .prepare_cached(
                "SELECT m.rowid,CASE WHEN EXISTS(SELECT 1 FROM branches b WHERE b.id=m.branch_origin_id AND b.deleted=0) THEN m.id END
                 FROM messages m WHERE m.rowid<?1 ORDER BY m.rowid DESC LIMIT ?2",
            )?
            .query_map(params![cursor, SCAN_ROWS as i64 + 1], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
    } else {
        candidates = conn.prepare_cached("SELECT position,message_id FROM branch_context WHERE branch_id=?1 AND position<?2 ORDER BY position DESC LIMIT ?3")?
            .query_map(params![bid,cursor,SCAN_ROWS as i64+1], |r|Ok((r.get(0)?,r.get(1)?)))?.collect::<rusqlite::Result<_>>()?;
    }
    let needle = opts.q.trim().to_ascii_lowercase();
    let mut out = Vec::new();
    let mut next = None;
    let mut remaining = PAGE_BYTES;
    let mut scan_budget = PAGE_BYTES * 4;
    for (examined, (key, id)) in candidates.into_iter().enumerate() {
        if examined == SCAN_ROWS || scan_budget == 0 || out.len() == opts.limit() {
            next = Some(cursor);
            break;
        }
        let Some(id) = id else {
            cursor = key;
            continue;
        };
        let (row, cost) = message(conn, id)?;
        scan_budget = scan_budget
            .saturating_sub(cost.max(row["payload_bytes"].as_u64().unwrap_or(0) as usize));
        if (opts.kinds.is_empty()
            || opts
                .kinds
                .iter()
                .any(|k| row["kind"].as_str() == Some(k.as_str())))
            && (needle.is_empty()
                || row["payload"]
                    .to_string()
                    .to_ascii_lowercase()
                    .contains(&needle))
        {
            let Some(left) = remaining.checked_sub(cost) else {
                next = Some(cursor);
                break;
            };
            remaining = left;
            out.push(row);
        }
        cursor = key;
    }
    if !explicit {
        out.reverse();
    }
    Ok(json!({"head_message_id":head,"messages":out,"next_cursor":next}))
}
