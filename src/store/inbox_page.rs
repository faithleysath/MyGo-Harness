use super::{Db, branch};
use crate::{
    Error, Result,
    id::{BranchId, InboxId},
};
use rusqlite::{Connection, params};
use serde::Deserialize;

const MAX_PAGE_BYTES: usize = 10 * 1024 * 1024;

// Keep payload encoding in SQLite. json() embeds the stored document without re-serializing it as a string.
const ROW_JSON: &str = "json_object('id',id,'branch_id',branch_id,'kind',kind,
    'payload',json(CASE WHEN consumed_by_message_id IS NULL THEN payload_json ELSE
        (SELECT m.payload_json FROM messages m WHERE m.id=inbox.consumed_by_message_id) END),
    'observations',json(observations_json),'created_at',created_at,'consumed_by_message_id',consumed_by_message_id,
    'status',CASE WHEN consumed_by_message_id IS NULL THEN 'queued' ELSE 'consumed' END)";

#[derive(Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Status {
    #[default]
    Queued,
    Consumed,
    All,
}

fn read_page(
    conn: &Connection,
    bid: BranchId,
    after: Option<InboxId>,
    status: Status,
    limit: i64,
) -> Result<Vec<u8>> {
    let since: i64 = match after {
        Some(id) => conn
            .prepare_cached("SELECT created_at FROM inbox WHERE branch_id=? AND id=?")?
            .query_row((bid, id), |r| r.get(0))?,
        None => i64::MIN,
    };
    let filter = match status {
        Status::Queued => " AND consumed_by_message_id IS NULL",
        Status::Consumed => " AND consumed_by_message_id IS NOT NULL",
        Status::All => "",
    };
    let sql = format!(
        "SELECT id,{ROW_JSON} FROM inbox WHERE branch_id=?1 AND withdrawn=0{filter}
        AND (created_at,id)>(?2,?3) ORDER BY created_at,id LIMIT ?4"
    );
    let mut stmt = conn.prepare_cached(&sql)?;
    let mut rows = stmt.query(params![
        bid,
        since,
        after.as_ref().map_or("", InboxId::as_str),
        limit + 1
    ])?;
    let mut bytes = br#"{"items":["#.to_vec();
    let mut last = None;
    let mut more = false;
    for index in 0..=limit {
        let Some(r) = rows.next()? else { break };
        if index == limit {
            more = true;
            break;
        }
        let row = r
            .get_ref(1)?
            .as_str()
            .map_err(|e| Error::internal(e.to_string()))?
            .as_bytes();
        if bytes.len() + row.len() + 64 > MAX_PAGE_BYTES {
            if index == 0 {
                return Err(Error::payload_too_large(
                    "inbox row exceeds page byte limit",
                ));
            }
            more = true;
            break;
        }
        if index != 0 {
            bytes.push(b',');
        }
        bytes.extend_from_slice(row);
        last = Some(r.get::<_, InboxId>(0)?);
    }
    bytes.extend_from_slice(br#"],"next":"#);
    serde_json::to_writer(&mut bytes, &last.filter(|_| more))
        .map_err(|e| Error::internal(e.to_string()))?;
    bytes.push(b'}');
    Ok(bytes)
}

impl Db {
    pub(crate) async fn inbox_page(
        &self,
        bid: BranchId,
        after: Option<InboxId>,
        status: Status,
        limit: i64,
    ) -> Result<Vec<u8>> {
        self.call(move |s| {
            branch(&s.conn, bid)?;
            read_page(&s.conn, bid, after, status, limit)
        })
        .await
    }

    pub(crate) async fn inbox_item(&self, bid: BranchId, id: InboxId) -> Result<String> {
        self.call(move |s| {
            branch(&s.conn, bid)?;
            let sql =
                format!("SELECT {ROW_JSON} FROM inbox WHERE branch_id=? AND id=? AND withdrawn=0");
            Ok(s.conn
                .prepare_cached(&sql)?
                .query_row((bid, id), |r| r.get(0))?)
        })
        .await
    }
}
