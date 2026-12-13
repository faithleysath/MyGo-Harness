use axum::{
    body::Body,
    extract::{Path, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use mygo_mesh::WriterTarget;
use mygo_types::id::{BranchId, InboxId};
use serde::Deserialize;

use crate::api::branches::{check_limit, default_limit};
use crate::api::http::{ApiResult, Query};
use crate::daemon::App;
use mygo_state::store::InboxStatus;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct InboxPage {
    after: Option<InboxId>,
    #[serde(default)]
    status: InboxStatus,
    #[serde(default = "default_limit")]
    limit: i64,
}

pub(super) async fn list(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Query(page): Query<InboxPage>,
) -> ApiResult<Response> {
    check_limit(page.limit)?;
    let body = app
        .db
        .inbox_page(bid, page.after, page.status, page.limit)
        .await?;
    Ok((
        [(header::CONTENT_TYPE, "application/json")],
        Body::from(body),
    )
        .into_response())
}

pub(super) async fn get(
    State(app): State<App>,
    Path((bid, id)): Path<(BranchId, InboxId)>,
) -> ApiResult<Response> {
    let body = app.db.inbox_item(bid, id).await?;
    Ok(([(header::CONTENT_TYPE, "application/json")], body).into_response())
}

pub(super) async fn withdraw(
    State(app): State<App>,
    Path((bid, id)): Path<(BranchId, InboxId)>,
) -> ApiResult<StatusCode> {
    match app.cluster.exec.resolve_branch_writer(bid, true).await? {
        WriterTarget::Remote(peer) => app.cluster.exec.withdraw_remote(&peer, bid, id).await?,
        WriterTarget::Local => app.db.withdraw_local(bid, id).await?,
    }
    Ok(StatusCode::NO_CONTENT)
}
