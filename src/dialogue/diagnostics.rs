use crate::{App, Json, Result, id::BranchId};
use axum::extract::{Path, State};
use serde_json::Value;

pub(crate) async fn branch_diagnostics(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
) -> Result<Json<Value>> {
    let (subscribers, draft_bytes) = app.streams.branch_stats(bid);
    app.db
        .branch_diagnostics(bid, subscribers, draft_bytes)
        .await
        .map(Json)
}
