use crate::{
    App, Error, Query, Result,
    id::{BranchId, HistoryId},
    store::{self, branch},
};
use axum::{
    extract::{Path, State},
    http::{HeaderValue, header},
    response::{IntoResponse, Response},
};
use serde::Deserialize;

use crate::branches::{check_limit, check_view_token, default_limit};

fn check_page_mode(has_after: bool, has_before: bool, tail: bool, limit: i64) -> Result<()> {
    let modes = usize::from(has_after) + usize::from(has_before) + usize::from(tail);
    if modes > 1 {
        return Err(Error::bad("specify at most one of after, before, or tail"));
    }
    check_limit(limit)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct HistoryPage {
    after: Option<HistoryId>,
    before: Option<HistoryId>,
    #[serde(default)]
    tail: bool,
    #[serde(default = "default_limit")]
    limit: i64,
    view: Option<String>,
    ids: Option<String>,
    q: Option<String>,
    kinds: Option<String>,
    #[serde(default)]
    all_branches: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ContextPage {
    after: Option<i64>,
    before: Option<i64>,
    #[serde(default)]
    tail: bool,
    #[serde(default = "default_limit")]
    limit: i64,
    view: Option<String>,
}

fn json_response(body: axum::body::Body, view: &str) -> Response {
    let mut res = ([(header::CONTENT_TYPE, "application/json")], body).into_response();
    if let Ok(hv) = HeaderValue::from_str(view) {
        res.headers_mut().insert("x-history-view", hv);
    }
    res
}

pub(super) async fn history(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Query(page): Query<HistoryPage>,
) -> Result<Response> {
    check_limit(page.limit)?;
    if page.q.as_ref().is_some_and(|q| q.len() > 512)
        || page.kinds.as_ref().is_some_and(|k| k.len() > 256)
    {
        return Err(Error::bad("history filter exceeds its byte limit"));
    }
    let parsed_ids: Option<Vec<HistoryId>> = if let Some(ref raw) = page.ids {
        if page.after.is_some()
            || page.before.is_some()
            || page.tail
            || page.q.as_deref().is_some_and(|s| !s.trim().is_empty())
        {
            return Err(Error::bad(
                "ids cannot be combined with after, before, tail, or q",
            ));
        }
        let mut out = Vec::new();
        for tok in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let id: HistoryId = tok
                .parse()
                .map_err(|e: String| Error::bad(format!("invalid history ID {tok}: {e}")))?;
            out.push(id);
            if out.len() > 200 {
                return Err(Error::bad("at most 200 ids per request"));
            }
        }
        Some(out)
    } else {
        check_page_mode(
            page.after.is_some(),
            page.before.is_some(),
            page.tail,
            page.limit,
        )?;
        None
    };
    let parsed_kinds: Option<Vec<String>> = page.kinds.as_deref().map(|raw| {
        raw.split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect()
    });
    let has_filter = page.q.as_deref().is_some_and(|s| !s.trim().is_empty())
        || parsed_kinds.as_ref().is_some_and(|v| !v.is_empty())
        || page.all_branches;
    let expected_view = page.view.clone();
    let db = app.db.clone();
    let (body, view) = app
        .db
        .call(move |s| {
            branch(&s.conn, bid)?;
            let view = check_view_token(s, bid, expected_view.as_deref())?;
            let items = if let Some(ref ids) = parsed_ids {
                store::history_by_ids(&s.conn, bid, ids)?
            } else if has_filter {
                store::history_search_snapshot(
                    &s.conn,
                    bid,
                    page.after,
                    page.before,
                    page.tail,
                    page.limit,
                    page.q.as_deref(),
                    parsed_kinds.as_deref(),
                    page.all_branches,
                )?
            } else {
                store::history_snapshot(
                    &s.conn,
                    bid,
                    page.after,
                    page.before,
                    page.tail,
                    page.limit,
                )?
            };
            Ok((store::history_body(&s.conn, db, items)?, view))
        })
        .await?;
    Ok(json_response(body, &view))
}

pub(super) async fn context(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Query(page): Query<ContextPage>,
) -> Result<Response> {
    check_page_mode(
        page.after.is_some(),
        page.before.is_some(),
        page.tail,
        page.limit,
    )?;
    if page.after.is_some_and(|v| v < 0) || page.before.is_some_and(|v| v <= 0) {
        return Err(Error::bad(
            "expected after >= 0, before > 0, and limit 1..200",
        ));
    }
    let expected_view = page.view.clone();
    let db = app.db.clone();
    let (body, view) = app
        .db
        .call(move |s| {
            branch(&s.conn, bid)?;
            let view = check_view_token(s, bid, expected_view.as_deref())?;
            let items = store::context_snapshot(
                &s.conn,
                bid,
                page.after,
                page.before,
                page.tail,
                page.limit,
            )?;
            Ok((store::context_body(&s.conn, db, items)?, view))
        })
        .await?;
    Ok(json_response(body, &view))
}
