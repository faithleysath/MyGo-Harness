use crate::http::ApiResult;
use crate::{App, Json};
use axum::extract::{Path, State};
use mygo_types::id::BranchId;
use serde_json::Value;

pub(crate) async fn branch_diagnostics(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
) -> ApiResult<Json<Value>> {
    let (subscribers, draft_bytes) = app.streams.branch_stats(bid);
    Ok(Json(
        app.db
            .branch_diagnostics(bid, subscribers, draft_bytes)
            .await?,
    ))
}
