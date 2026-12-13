use crate::api::http::{ApiResult, Query};
use crate::{Error, Result, daemon::App};
use axum::{
    extract::{Path, State},
    http::{HeaderValue, header},
    response::{IntoResponse, Response},
};
use mygo_state::store;
use mygo_types::id::{BranchId, HistoryId};
use serde::Deserialize;

use crate::api::branches::{check_limit, default_limit};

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

fn json_response(db: store::Db, page: store::HistoryPage, view: &str) -> Response {
    use axum::body::Body;
    let body = if let Some(cursor) = page.more {
        let stream = futures_util::stream::try_unfold(
            (db, Some(page.first), Some(cursor)),
            |(db, first, cursor)| async move {
                if let Some(bytes) = first {
                    return Ok::<_, Error>(Some((bytes, (db, None, cursor))));
                }
                let Some(cursor) = cursor else {
                    return Ok(None);
                };
                let next = cursor.read(&db).await?;
                Ok(Some((next.first, (db, None, next.more))))
            },
        );
        Body::from_stream(stream)
    } else {
        Body::from(page.first)
    };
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
) -> ApiResult<Response> {
    check_limit(page.limit)?;
    if page.q.as_ref().is_some_and(|q| q.len() > 512)
        || page.kinds.as_ref().is_some_and(|k| k.len() > 256)
    {
        return Err(Error::bad("history filter exceeds its byte limit").into());
    }
    let parsed_ids: Option<Vec<HistoryId>> = if let Some(ref raw) = page.ids {
        if page.after.is_some()
            || page.before.is_some()
            || page.tail
            || page.q.as_deref().is_some_and(|s| !s.trim().is_empty())
        {
            return Err(Error::bad("ids cannot be combined with after, before, tail, or q").into());
        }
        let mut out = Vec::new();
        for tok in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let id: HistoryId = tok
                .parse()
                .map_err(|e: String| Error::bad(format!("invalid history ID {tok}: {e}")))?;
            out.push(id);
            if out.len() > 200 {
                return Err(Error::bad("at most 200 ids per request").into());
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
    let query = store::HistoryQuery {
        after: page.after,
        before: page.before,
        tail: page.tail,
        limit: page.limit,
        ids: parsed_ids,
        query: page.q,
        kinds: parsed_kinds,
        all_branches: page.all_branches,
    };
    let (body, view) = app.db.history_page(bid, page.view, query).await?;
    Ok(json_response(app.db, body, &view))
}

pub(super) async fn context(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Query(page): Query<ContextPage>,
) -> ApiResult<Response> {
    check_page_mode(
        page.after.is_some(),
        page.before.is_some(),
        page.tail,
        page.limit,
    )?;
    if page.after.is_some_and(|v| v < 0) || page.before.is_some_and(|v| v <= 0) {
        return Err(Error::bad("expected after >= 0, before > 0, and limit 1..200").into());
    }
    let (body, view) = app
        .db
        .context_page(
            bid,
            page.view,
            page.after,
            page.before,
            page.tail,
            page.limit,
        )
        .await?;
    Ok(json_response(app.db, body, &view))
}
