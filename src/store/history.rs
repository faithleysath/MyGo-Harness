use std::collections::HashSet;

use rusqlite::{Connection, OptionalExtension};
use serde_json::value::RawValue;
use tokio_util::bytes::Bytes;

use super::Db;
use crate::{
    Error, Result,
    id::{BranchId, HistoryId, InboxId, MessageId},
};

const PAGE_LIMIT: usize = 200;
const SEARCH_ROWS: usize = 4096;
const SEARCH_BYTES: usize = 16 * 1024 * 1024;
const CHUNK_BYTES: usize = 64 * 1024;

const MESSAGE_ROW: &str = "SELECT json_object('id',id,'consumed_inbox_id',inbox_id,'parent_id',parent_id,'branch_id',branch_origin_id,'kind',kind,'payload',json(payload_json),'run_id',run_id,'turn_id',turn_id,'created_at',created_at) FROM messages WHERE id=?1";
const INBOX_ROW: &str = "SELECT json_object('id',id,'inbox_id',id,'parent_id',NULL,'branch_id',branch_id,'kind',CASE WHEN kind='codemode_event' AND json_extract(payload_json,'$.type')='function_call_output' THEN 'tool_result' ELSE kind END,'payload',json(payload_json),'run_id',NULL,'turn_id',NULL,'created_at',created_at) FROM inbox WHERE id=?1 AND withdrawn=0 AND consumed_by_message_id IS NULL";

pub(super) fn history_message(conn: &Connection, id: HistoryId) -> Result<Box<RawValue>> {
    let sql = match id {
        HistoryId::Message(_) => MESSAGE_ROW,
        HistoryId::Inbox(_) => INBOX_ROW,
    };
    let row = conn
        .prepare_cached(sql)?
        .query_row([id.as_str()], |r| r.get(0))?;
    RawValue::from_string(row).map_err(|e| Error::internal(e.to_string()))
}

#[derive(Clone, Copy)]
enum Cursor {
    Context(i64),
    Inbox(i64, InboxId),
}

fn cursor(conn: &Connection, bid: BranchId, id: HistoryId) -> Result<Cursor> {
    let mid = match id {
        HistoryId::Message(mid) => mid,
        HistoryId::Inbox(inbox) => {
            let (time, consumed): (i64,Option<MessageId>) = conn.prepare_cached("SELECT created_at,consumed_by_message_id FROM inbox WHERE branch_id=? AND id=? AND withdrawn=0")?.query_row((bid,inbox), |r|Ok((r.get(0)?,r.get(1)?))).optional()?.ok_or_else(|| Error::conflict("history cursor is outside the current view"))?;
            let Some(mid) = consumed else {
                return Ok(Cursor::Inbox(time, inbox));
            };
            mid
        }
    };
    let pos = conn
        .prepare_cached("SELECT position FROM branch_context WHERE branch_id=? AND message_id=?")?
        .query_row((bid, mid), |r| r.get(0))
        .optional()?
        .ok_or_else(|| Error::conflict("history cursor is outside the current view"))?;
    Ok(Cursor::Context(pos))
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
) -> Result<Vec<HistoryId>> {
    let sql = if desc {
        "SELECT id FROM inbox WHERE branch_id=?1 AND withdrawn=0 AND consumed_by_message_id IS NULL AND (created_at,id)<(?2,?3) ORDER BY created_at DESC,id DESC LIMIT ?4"
    } else {
        "SELECT id FROM inbox WHERE branch_id=?1 AND withdrawn=0 AND consumed_by_message_id IS NULL AND (created_at,id)>(?2,?3) ORDER BY created_at,id LIMIT ?4"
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
        .query_map((bid, time, id, limit as i64), |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

// A history page consists of the active causal prefix followed by the unconsumed inbox.
// Message IDs are opaque cursors. Position, not the sender's timestamp, orders a shared prefix.
fn local_page(
    conn: &Connection,
    bid: BranchId,
    edge: Option<HistoryId>,
    desc: bool,
    limit: usize,
) -> Result<Vec<HistoryId>> {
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
                .map(|(_, id)| HistoryId::Message(id)),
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

fn history_snapshot(
    conn: &Connection,
    bid: BranchId,
    after: Option<HistoryId>,
    before: Option<HistoryId>,
    tail: bool,
    limit: i64,
) -> Result<Vec<HistoryId>> {
    let desc = tail || before.is_some();
    let mut ids = local_page(conn, bid, before.or(after), desc, page_limit(limit)?)?;
    if desc {
        ids.reverse();
    }
    Ok(ids)
}

fn history_by_ids(conn: &Connection, bid: BranchId, ids: &[HistoryId]) -> Result<Vec<HistoryId>> {
    if ids.len() > PAGE_LIMIT {
        return Err(Error::bad("too many history IDs"));
    }
    let mut seen = HashSet::new();
    let mut result = Vec::new();
    let mut lookup=conn.prepare_cached("SELECT 1 FROM messages m WHERE id=?2 AND (branch_origin_id=?1 OR EXISTS(SELECT 1 FROM branch_context WHERE branch_id=?1 AND message_id=?2)) UNION ALL SELECT 1 FROM inbox WHERE branch_id=?1 AND id=?2 AND withdrawn=0 AND consumed_by_message_id IS NULL LIMIT 1")?;
    for &id in ids {
        if seen.insert(id) && lookup.exists((bid, id.as_str()))? {
            result.push(id);
        }
    }
    Ok(result)
}

// Global free-text search pages by stable identity. This order never participates in branch replay.
fn global_page(
    conn: &Connection,
    edge: Option<HistoryId>,
    desc: bool,
    limit: usize,
) -> Result<Vec<HistoryId>> {
    let mut ids = Vec::new();
    // Each lookup uses that table's primary key. The suffix is only an ordering cursor;
    // equal suffixes in the two namespaces still identify independent rows.
    for (source, prefix) in [
        ("messages WHERE", "msg_"),
        (
            "inbox WHERE withdrawn=0 AND consumed_by_message_id IS NULL AND",
            "inb_",
        ),
    ] {
        let include_tie = edge.as_ref().is_some_and(|id| {
            if desc {
                prefix < &id.as_str()[..4]
            } else {
                prefix > &id.as_str()[..4]
            }
        });
        let op = match (desc, include_tie) {
            (true, false) => "<",
            (true, true) => "<=",
            (false, false) => ">",
            (false, true) => ">=",
        };
        let order = if desc { "DESC" } else { "ASC" };
        let bound = edge.as_ref().map_or_else(
            || if desc { "~".to_owned() } else { String::new() },
            |id| format!("{prefix}{}", &id.as_str()[4..]),
        );
        let sql = format!("SELECT id FROM {source} id{op}?1 ORDER BY id {order} LIMIT ?2");
        ids.extend(
            conn.prepare_cached(&sql)?
                .query_map((bound, limit as i64), |r| r.get::<_, HistoryId>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?,
        );
    }
    ids.sort_unstable_by(|left, right| {
        left.as_str()[4..]
            .cmp(&right.as_str()[4..])
            .then_with(|| left.cmp(right))
    });
    if desc {
        ids.reverse();
    }
    ids.truncate(limit);
    Ok(ids)
}

fn history_search_snapshot(
    conn: &Connection,
    bid: BranchId,
    page: &HistoryQuery,
) -> Result<Vec<HistoryId>> {
    let limit = page_limit(page.limit)?;
    let desc = page.tail || page.before.is_some();
    let mut edge = page.before.or(page.after);
    let query = page.query.as_deref();
    let kinds = page.kinds.as_deref();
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
         FROM inbox WHERE id=?1 AND withdrawn=0 AND consumed_by_message_id IS NULL LIMIT 1",
    )?;
    'scan: loop {
        let ids = if page.all_branches {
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
            let mut rows = stmt.query([id.as_str()])?;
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

fn context_snapshot(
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

fn chunk(conn: &Connection, rows: Vec<SavedRow>, mut pos: usize) -> Result<HistoryPage> {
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
    let more = (pos < rows.len()).then_some(HistoryCursor { rows, pos });
    Ok(HistoryPage {
        first: out.into(),
        more,
    })
}

// Freeze mutable inbox rows with the view. Immutable messages need only their IDs.
fn history_rows(conn: &Connection, ids: Vec<HistoryId>) -> Result<Vec<SavedRow>> {
    let mut rows = Vec::with_capacity(ids.len());
    let mut remaining = SEARCH_BYTES;
    let mut pending = conn.prepare_cached(INBOX_ROW)?;
    for id in ids {
        match id {
            HistoryId::Message(mid) => rows.push(SavedRow::Message(mid)),
            HistoryId::Inbox(inbox) => {
                let row: String = pending.query_row([inbox], |r| r.get(0))?;
                remaining = remaining.checked_sub(row.len()).ok_or_else(|| {
                    Error::bad("pending history exceeds snapshot budget; request fewer rows")
                })?;
                rows.push(SavedRow::Pending(row));
            }
        }
    }
    Ok(rows)
}

pub(crate) struct HistoryQuery {
    pub(crate) after: Option<HistoryId>,
    pub(crate) before: Option<HistoryId>,
    pub(crate) tail: bool,
    pub(crate) limit: i64,
    pub(crate) ids: Option<Vec<HistoryId>>,
    pub(crate) query: Option<String>,
    pub(crate) kinds: Option<Vec<String>>,
    pub(crate) all_branches: bool,
}

pub(crate) struct HistoryPage {
    pub(crate) first: Bytes,
    pub(crate) more: Option<HistoryCursor>,
}

pub(crate) struct HistoryCursor {
    rows: Vec<SavedRow>,
    pos: usize,
}

impl HistoryCursor {
    pub(crate) async fn read(self, db: &Db) -> Result<HistoryPage> {
        db.call(move |s| chunk(&s.conn, self.rows, self.pos)).await
    }
}

fn check_view_token(s: &super::Store, bid: BranchId, expected: Option<&str>) -> Result<String> {
    super::branch(&s.conn, bid)?;
    let view = s.view_token(bid);
    if let Some(exp) = expected
        && exp != view
    {
        return Err(Error::conflict("history view changed; reload from tail"));
    }
    Ok(view)
}

impl Db {
    pub(crate) async fn history_page(
        &self,
        bid: BranchId,
        expected: Option<String>,
        page: HistoryQuery,
    ) -> Result<(HistoryPage, String)> {
        self.call(move |s| {
            let view = check_view_token(s, bid, expected.as_deref())?;
            let ids = if let Some(ids) = page.ids {
                history_by_ids(&s.conn, bid, &ids)?
            } else if page.query.as_deref().is_some_and(|q| !q.trim().is_empty())
                || page.kinds.as_ref().is_some_and(|v| !v.is_empty())
                || page.all_branches
            {
                history_search_snapshot(&s.conn, bid, &page)?
            } else {
                history_snapshot(&s.conn, bid, page.after, page.before, page.tail, page.limit)?
            };
            let rows = history_rows(&s.conn, ids)?;
            Ok((chunk(&s.conn, rows, 0)?, view))
        })
        .await
    }

    pub(crate) async fn context_page(
        &self,
        bid: BranchId,
        expected: Option<String>,
        after: Option<i64>,
        before: Option<i64>,
        tail: bool,
        limit: i64,
    ) -> Result<(HistoryPage, String)> {
        self.call(move |s| {
            let view = check_view_token(s, bid, expected.as_deref())?;
            let items = context_snapshot(&s.conn, bid, after, before, tail, limit)?;
            let rows = items
                .into_iter()
                .map(|(p, id)| SavedRow::Context(p, id))
                .collect();
            Ok((chunk(&s.conn, rows, 0)?, view))
        })
        .await
    }

    // Subscribe before yielding the writer thread, including when sharing a remote relay.
    pub(crate) async fn open_branch_stream(
        &self,
        bid: BranchId,
        upstream: bool,
        launch: Option<
            impl FnOnce() -> (tokio_util::sync::CancellationToken, Option<String>) + Send + 'static,
        >,
    ) -> Result<crate::events::BranchEventStream> {
        self.call(move |s| {
            let info = super::branch(&s.conn, bid)?;
            let payload = serde_json::to_string(&s.branch_view(info))
                .map_err(|e| Error::internal(e.to_string()))?;
            Ok(crate::events::BranchEventStream::listen(
                &s.streams, bid, payload, upstream, launch,
            ))
        })
        .await
    }
}
