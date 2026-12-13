use crate::api::http::{ApiResult, Json, Query};
use crate::daemon::App;
use axum::{
    Router,
    extract::{Path, State},
    routing::get,
};
use mygo_state::calls;
use mygo_types::id::RunId;
use serde_json::Value;

pub fn routes() -> Router<App> {
    Router::new()
        .route("/runs", get(list))
        .route("/runs/summary", get(summary))
        .route("/runs/{id}", get(one))
}

async fn list(
    State(app): State<App>,
    Query(q): Query<calls::Filter>,
) -> ApiResult<Json<Vec<Value>>> {
    Ok(Json(calls::list(&app.db, q).await?))
}

async fn one(State(app): State<App>, Path(id): Path<RunId>) -> ApiResult<Json<Value>> {
    Ok(Json(calls::one(&app.db, id).await?))
}

async fn summary(
    State(app): State<App>,
    Query(q): Query<calls::SummaryFilter>,
) -> ApiResult<Json<Value>> {
    Ok(Json(calls::summary(&app.db, q).await?))
}
