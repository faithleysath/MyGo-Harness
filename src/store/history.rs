use std::{collections::HashSet, sync::Arc};

use axum::body::{Body, Bytes};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::value::RawValue;

use super::{Db, inbox_message_id, message_inbox_id};
use crate::{
    Error, Result,
    id::{BranchId, InboxId, MessageId},
};

const PAGE_LIMIT: usize = 200;
const SEARCH_ROWS: usize = 4096;
const SEARCH_BYTES: usize = 16 * 1024 * 1024;
const CHUNK_BYTES: usize = 64 * 1024;

const MESSAGE_ROW: &str = "SELECT json_object('id',id,'parent_id',parent_id,'branch_id',branch_origin_id,'kind',kind,'payload',json(payload_json),'run_id',run_id,'turn_id',turn_id,'created_at',created_at) FROM messages WHERE id=?1";
const INBOX_ROW: &str = "SELECT json_object('id',?2,'inbox_id',id,'parent_id',NULL,'branch_id',branch_id,'kind',CASE WHEN kind='codemode_event' AND json_extract(payload_json,'$.type')='function_call_output' THEN 'tool_result' ELSE kind END,'payload',json(payload_json),'run_id',NULL,'turn_id',NULL,'created_at',created_at) FROM inbox WHERE id=?1 AND consumed_by_message_id IS NULL";

pub(super) fn history_message(conn: &Connection, id: MessageId) -> Result<(bool, Box<RawValue>)> {
    let row: Option<String> = conn
        .prepare_cached(MESSAGE_ROW)?
        .query_row([id], |r| r.get(0))
        .optional()?;
    let (pending, row) = match row {
        Some(row) => (false, row),
        None => (
            true,
            conn.prepare_cached(INBOX_ROW)?
                .query_row((message_inbox_id(id), id), |r| r.get(0))?,
        ),
    };
    Ok((
        pending,
        RawValue::from_string(row).map_err(|e| Error::internal(e.to_string()))?,
    ))
}

#[derive(Clone, Copy)]
enum Cursor {
    Context(i64),
    Inbox(i64, InboxId),
}

fn cursor(conn: &Connection, bid: BranchId, mid: MessageId) -> Result<Cursor> {
    if let Some(pos) = conn
        .prepare_cached("SELECT position FROM branch_context WHERE branch_id=? AND message_id=?")?
        .query_row((bid, mid), |r| r.get(0))
        .optional()?
    {
        return Ok(Cursor::Context(pos));
    }
    let id = message_inbox_id(mid);
    let time=conn.prepare_cached("SELECT created_at FROM inbox WHERE branch_id=? AND id=? AND consumed_by_message_id IS NULL")?.query_row((bid,id),|r|r.get(0)).optional()?.ok_or_else(|| Error::conflict("history cursor is outside the current view"))?;
    Ok(Cursor::Inbox(time, id))
}

fn context_page(
    conn: &Connection,
    bid: BranchId,
    position: Option<i64>,
    desc: bool,
    limit: usize,
) -> Result<Vec<(i64, MessageId)>> {
    let sql = if desc {
        "SELECT position,message_id FROM branch_context WHERE branch_id=?1 AND position<?2 ORDER BY position DESC LIMIT ?3"
    } else {
        "SELECT position,message_id FROM branch_context WHERE branch_id=?1 AND position>?2 ORDER BY position LIMIT ?3"
    };
    let edge = position.unwrap_or(if desc { i64::MAX } else { 0 });
    Ok(conn
        .prepare_cached(sql)?
        .query_map((bid, edge, limit as i64), |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

fn pending_page(
    conn: &Connection,
    bid: BranchId,
    edge: Option<(i64, InboxId)>,
    desc: bool,
    limit: usize,
) -> Result<Vec<MessageId>> {
    let sql = if desc {
        "SELECT id FROM inbox WHERE branch_id=?1 AND consumed_by_message_id IS NULL AND (created_at,id)<(?2,?3) ORDER BY created_at DESC,id DESC LIMIT ?4"
    } else {
        "SELECT id FROM inbox WHERE branch_id=?1 AND consumed_by_message_id IS NULL AND (created_at,id)>(?2,?3) ORDER BY created_at,id LIMIT ?4"
    };
    let (time, id) = edge
        .as_ref()
        .map(|(time, id)| (*time, id.as_str()))
        .unwrap_or(if desc {
            (i64::MAX, "~")
        } else {
            (i64::MIN, "")
        });
    Ok(conn
        .prepare_cached(sql)?
        .query_map((bid, time, id, limit as i64), |r| {
            r.get(0).map(inbox_message_id)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

// A history page consists of the active causal prefix followed by the unconsumed inbox.
// Message IDs are opaque cursors. Position, not the sender's timestamp, orders a shared prefix.
fn local_page(
    conn: &Connection,
    bid: BranchId,
    edge: Option<MessageId>,
    desc: bool,
    limit: usize,
) -> Result<Vec<MessageId>> {
    let edge = edge.map(|id| cursor(conn, bid, id)).transpose()?;
    let ctx = if let Some(Cursor::Context(pos)) = edge {
        Some(pos)
    } else {
        None
    };
    let inbox = if let Some(Cursor::Inbox(t, id)) = edge {
        Some((t, id))
    } else {
        None
    };
    let mut rows = Vec::new();
    if desc && ctx.is_none() {
        rows = pending_page(conn, bid, inbox, true, limit)?;
    }
    if (desc || inbox.is_none()) && rows.len() < limit {
        rows.extend(
            context_page(conn, bid, ctx, desc, limit - rows.len())?
                .into_iter()
                .map(|(_, id)| id),
        );
    }
    if !desc && rows.len() < limit {
        rows.extend(pending_page(conn, bid, inbox, false, limit - rows.len())?);
    }
    Ok(rows)
}

fn page_limit(n: i64) -> Result<usize> {
    usize::try_from(n)
        .ok()
        .filter(|n| (1..=PAGE_LIMIT).contains(n))
        .ok_or_else(|| Error::bad("history limit must be 1..200"))
}

pub fn history_snapshot(
    conn: &Connection,
    bid: BranchId,
    after: Option<MessageId>,
    before: Option<MessageId>,
    tail: bool,
    limit: i64,
) -> Result<Vec<MessageId>> {
    let desc = tail || before.is_some();
    let mut ids = local_page(conn, bid, before.or(after), desc, page_limit(limit)?)?;
    if desc {
        ids.reverse();
    }
    Ok(ids)
}

pub fn history_by_ids(
    conn: &Connection,
    bid: BranchId,
    ids: &[MessageId],
) -> Result<Vec<MessageId>> {
    if ids.len() > PAGE_LIMIT {
        return Err(Error::bad("too many history IDs"));
    }
    let mut seen = HashSet::new();
    let mut result = Vec::new();
    let mut lookup=conn.prepare_cached("SELECT 1 FROM messages m WHERE id=?2 AND (branch_origin_id=?1 OR EXISTS(SELECT 1 FROM branch_context WHERE branch_id=?1 AND message_id=?2)) UNION ALL SELECT 1 FROM inbox WHERE branch_id=?1 AND id=?3 AND consumed_by_message_id IS NULL LIMIT 1")?;
    for &id in ids {
        if seen.insert(id) && lookup.exists(params![bid, id, message_inbox_id(id)])? {
            result.push(id);
        }
    }
    Ok(result)
}

// Global free-text search pages by stable identity. This order never participates in branch replay.
fn global_page(
    conn: &Connection,
    edge: Option<MessageId>,
    desc: bool,
    limit: usize,
) -> Result<Vec<MessageId>> {
    let (m, i) = if desc {
        (
            "SELECT id FROM messages WHERE id<?1 ORDER BY id DESC LIMIT ?2",
            "SELECT id FROM inbox WHERE consumed_by_message_id IS NULL AND id<?1 ORDER BY id DESC LIMIT ?2",
        )
    } else {
        (
            "SELECT id FROM messages WHERE id>?1 ORDER BY id LIMIT ?2",
            "SELECT id FROM inbox WHERE consumed_by_message_id IS NULL AND id>?1 ORDER BY id LIMIT ?2",
        )
    };
    let end = if desc { "~" } else { "" };
    let inbox_edge = edge.map(message_inbox_id);
    let mut ids = conn
        .prepare_cached(m)?
        .query_map(
            (edge.as_ref().map_or(end, MessageId::as_str), limit as i64),
            |r| r.get(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    ids.extend(
        conn.prepare_cached(i)?
            .query_map(
                (
                    inbox_edge.as_ref().map_or(end, InboxId::as_str),
                    limit as i64,
                ),
                |r| r.get(0).map(inbox_message_id),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?,
    );
    ids.sort_unstable();
    if desc {
        ids.reverse();
    }
    ids.truncate(limit);
    Ok(ids)
}

#[allow(
    clippy::too_many_arguments,
    reason = "read-only query mirrors the history filters"
)]
pub fn history_search_snapshot(
    conn: &Connection,
    bid: BranchId,
    after: Option<MessageId>,
    before: Option<MessageId>,
    tail: bool,
    limit: i64,
    query: Option<&str>,
    kinds: Option<&[String]>,
    all_branches: bool,
) -> Result<Vec<MessageId>> {
    let limit = page_limit(limit)?;
    let desc = tail || before.is_some();
    let mut edge = before.or(after);
    let terms: Vec<_> = query
        .unwrap_or("")
        .split_whitespace()
        .map(str::to_lowercase)
        .collect();
    let mut found = Vec::new();
    let mut bytes = SEARCH_BYTES;
    let mut inspected = 0;
    let mut stmt = conn.prepare_cached(
        "SELECT kind,payload_json FROM messages WHERE id=?1 UNION ALL
         SELECT CASE WHEN kind='codemode_event' AND json_extract(payload_json,'$.type')='function_call_output'
                     THEN 'tool_result' ELSE kind END,payload_json
         FROM inbox WHERE id=?2 AND consumed_by_message_id IS NULL LIMIT 1",
    )?;
    'scan: loop {
        let ids = if all_branches {
            global_page(conn, edge, desc, PAGE_LIMIT)?
        } else {
            local_page(conn, bid, edge, desc, PAGE_LIMIT)?
        };
        if ids.is_empty() {
            break;
        }
        edge = ids.last().copied();
        let last_page = ids.len() < PAGE_LIMIT;
        for id in ids {
            inspected += 1;
            if inspected > SEARCH_ROWS {
                return Err(Error::bad(
                    "history search exceeds its row budget; narrow the cursor range",
                ));
            }
            let mut rows = stmt.query((id, message_inbox_id(id)))?;
            let Some(row) = rows.next()? else { continue };
            let kind = row.get_ref(0)?.as_str().map_err(rusqlite::Error::from)?;
            if kinds.is_some_and(|k| !k.iter().any(|s| s == kind)) {
                continue;
            }
            if !terms.is_empty() {
                let body = row.get_ref(1)?.as_str().map_err(rusqlite::Error::from)?;
                bytes = bytes.checked_sub(body.len()).ok_or_else(|| {
                    Error::bad("history search exceeds its byte budget; narrow the cursor range")
                })?;
                let lower = body.to_lowercase();
                if !terms.iter().all(|t| lower.contains(t)) {
                    continue;
                }
            }
            found.push(id);
            if found.len() == limit {
                break 'scan;
            }
        }
        if last_page {
            break;
        }
    }
    if desc {
        found.reverse();
    }
    Ok(found)
}

pub fn context_snapshot(
    conn: &Connection,
    bid: BranchId,
    after: Option<i64>,
    before: Option<i64>,
    tail: bool,
    limit: i64,
) -> Result<Vec<(i64, MessageId)>> {
    let desc = tail || before.is_some();
    let mut rows = context_page(conn, bid, before.or(after), desc, page_limit(limit)?)?;
    if desc {
        rows.reverse();
    }
    Ok(rows)
}

enum SavedRow {
    Message(MessageId),
    Pending(String),
    Context(i64, MessageId),
}

fn chunk(conn: &Connection, rows: &[SavedRow], mut pos: usize) -> Result<(usize, Bytes)> {
    let mut out = Vec::new();
    if pos == 0 {
        out.push(b'[');
    }
    while pos < rows.len() && out.len() < CHUNK_BYTES {
        if pos > 0 {
            out.push(b',');
        }
        match &rows[pos] {
            SavedRow::Pending(raw)=>out.extend_from_slice(raw.as_bytes()),
            SavedRow::Message(id)=>conn.prepare_cached(MESSAGE_ROW)?.query_row([id],|r| {out.extend_from_slice(r.get_ref(0)?.as_str()?.as_bytes()); Ok(())})?,
            SavedRow::Context(index,id)=>conn.prepare_cached("SELECT json_object('position',?1,'message_id',id,'parent_id',parent_id,'kind',kind,'run_id',run_id,'turn_id',turn_id,'created_at',created_at,'payload',json(payload_json)) FROM messages WHERE id=?2")?.query_row((index,id),|r| {out.extend_from_slice(r.get_ref(0)?.as_str()?.as_bytes());Ok(())})?,
        }
        pos += 1;
    }
    if pos == rows.len() {
        out.push(b']');
    }
    Ok((pos, out.into()))
}

fn stream_page(conn: &Connection, db: Db, rows: Vec<SavedRow>) -> Result<Body> {
    let (pos, first) = chunk(conn, &rows, 0)?;
    if pos == rows.len() {
        return Ok(Body::from(first));
    }
    let rows = Arc::new(rows);
    let stream = futures_util::stream::try_unfold(
        (db, rows, pos, Some(first)),
        |(db, rows, pos, first)| async move {
            if let Some(bytes) = first {
                return Ok::<_, Error>(Some((bytes, (db, rows, pos, None))));
            }
            if pos == rows.len() {
                return Ok(None);
            }
            let refs = Arc::clone(&rows);
            let (next, bytes) = db.call(move |s| chunk(&s.conn, &refs, pos)).await?;
            Ok(Some((bytes, (db, rows, next, None))))
        },
    );
    Ok(Body::from_stream(stream))
}

pub fn history_body(conn: &Connection, db: Db, ids: Vec<MessageId>) -> Result<Body> {
    let mut rows = Vec::with_capacity(ids.len());
    let mut remaining = SEARCH_BYTES;
    let mut pending = conn.prepare_cached(INBOX_ROW)?;
    for id in ids {
        let row: Option<String> = pending
            .query_row((message_inbox_id(id), id), |r| r.get(0))
            .optional()?;
        if let Some(row) = row {
            // Freeze withdrawable rows while on this read snapshot. Immutable messages can stream later.
            remaining = remaining.checked_sub(row.len()).ok_or_else(|| {
                Error::bad("pending history exceeds snapshot budget; request fewer rows")
            })?;
            rows.push(SavedRow::Pending(row));
        } else {
            rows.push(SavedRow::Message(id));
        }
    }
    stream_page(conn, db, rows)
}

pub fn context_body(conn: &Connection, db: Db, items: Vec<(i64, MessageId)>) -> Result<Body> {
    stream_page(
        conn,
        db,
        items
            .into_iter()
            .map(|(p, id)| SavedRow::Context(p, id))
            .collect(),
    )
}
