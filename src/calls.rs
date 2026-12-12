mod state;
use crate::{App, Json, Query, Result, id::RunId};
use axum::{
    Router,
    extract::{Path, State},
    routing::get,
};
use serde_json::Value;
pub(crate) use state::{MAX_STORED_ERROR_SUMMARY_BYTES, finish};

pub fn routes() -> Router<App> {
    Router::new()
        .route("/runs", get(list))
        .route("/runs/summary", get(summary))
        .route("/runs/{id}", get(one))
}

async fn list(State(app): State<App>, Query(q): Query<state::Filter>) -> Result<Json<Vec<Value>>> {
    state::list(&app.db, q).await.map(Json)
}

async fn one(State(app): State<App>, Path(id): Path<RunId>) -> Result<Json<Value>> {
    state::one(&app.db, id).await.map(Json)
}

async fn summary(
    State(app): State<App>,
    Query(q): Query<state::SummaryFilter>,
) -> Result<Json<Value>> {
    state::summary(&app.db, q).await.map(Json)
}
