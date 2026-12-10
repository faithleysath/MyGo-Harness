use axum::{
    body::Body,
    extract::{Path, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use rusqlite::{Connection, params};
use serde::Deserialize;
use serde_json::json;

use super::super::{check_limit, default_limit};
use crate::{
    App, Error, Query, Result,
    cluster::exec::WriterTarget,
    id::{BranchId, InboxId},
    store::{self, branch},
};

const MAX_PAGE_BYTES: usize = 10 * 1024 * 1024;

// Keep payload encoding in SQLite. json() embeds the stored document without re-serializing it as a string.
const ROW_JSON: &str = "json_object('id',id,'branch_id',branch_id,'kind',kind,
    'payload',json(CASE WHEN consumed_by_message_id IS NULL THEN payload_json ELSE
        (SELECT m.payload_json FROM messages m WHERE m.id=inbox.consumed_by_message_id) END),
    'observations',json(observations_json),'created_at',created_at,'consumed_by_message_id',consumed_by_message_id,
    'status',CASE WHEN consumed_by_message_id IS NULL THEN 'queued' ELSE 'consumed' END)";

#[derive(Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub(super) enum Status {
    #[default]
    Queued,
    Consumed,
    All,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InboxPage {
    after: Option<InboxId>,
    #[serde(default)]
    status: Status,
    #[serde(default = "default_limit")]
    limit: i64,
}

pub(super) async fn list(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Query(page): Query<InboxPage>,
) -> Result<Response> {
    check_limit(page.limit)?;
    let body = app
        .db
        .call(move |s| {
            branch(&s.conn, bid)?;
            read_page(&s.conn, bid, page)
        })
        .await?;
    Ok((
        [(header::CONTENT_TYPE, "application/json")],
        Body::from(body),
    )
        .into_response())
}

fn read_page(conn: &Connection, bid: BranchId, page: InboxPage) -> Result<Vec<u8>> {
    let since: i64 = match page.after {
        Some(id) => conn
            .prepare_cached("SELECT created_at FROM inbox WHERE branch_id=? AND id=?")?
            .query_row((bid, id), |r| r.get(0))?,
        None => i64::MIN,
    };
    let filter = match page.status {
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
        page.after.as_ref().map_or("", InboxId::as_str),
        page.limit + 1
    ])?;
    let mut bytes = br#"{"items":["#.to_vec();
    let mut last = None;
    let mut more = false;
    for index in 0..=page.limit {
        let Some(r) = rows.next()? else { break };
        if index == page.limit {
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
                return Err(Error::new(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    "inbox row exceeds page byte limit".into(),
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

pub(super) async fn get(
    State(app): State<App>,
    Path((bid, id)): Path<(BranchId, InboxId)>,
) -> Result<Response> {
    let body: String = app
        .db
        .call(move |s| {
            branch(&s.conn, bid)?;
            let sql =
                format!("SELECT {ROW_JSON} FROM inbox WHERE branch_id=? AND id=? AND withdrawn=0");
            Ok(s.conn
                .prepare_cached(&sql)?
                .query_row((bid, id), |r| r.get(0))?)
        })
        .await?;
    Ok(([(header::CONTENT_TYPE, "application/json")], body).into_response())
}

pub(super) async fn withdraw(
    State(app): State<App>,
    Path((bid, id)): Path<(BranchId, InboxId)>,
) -> Result<StatusCode> {
    match app.exec.resolve_branch_writer(bid, true).await? {
        WriterTarget::Remote(peer) => app.exec.withdraw_remote(&peer, bid, id).await?,
        WriterTarget::Local => withdraw_local(&app, bid, id).await?,
    }
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) async fn withdraw_local(app: &App, bid: BranchId, id: InboxId) -> Result<()> {
    app.db
        .write(
            move |tx| {
                branch(tx, bid)?;
                store::withdraw_input(tx, bid, id)
            },
            move |s, ()| {
                let view = s.bump_view_rev(bid);
                s.streams.publish_branch(
                    bid,
                    "inbox.withdrawn",
                    json!({"inbox_id":id,"id":id,"view":view}),
                );
                Ok(())
            },
        )
        .await
}
