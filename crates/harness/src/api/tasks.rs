use crate::api::http::{ApiResult, Json, Query};
use crate::{Error, daemon::App};
use axum::{
    Router,
    extract::{Path, State},
    routing::get,
};
use mygo_types::id::BranchId;
use serde::Deserialize;
use serde_json::Value;
pub(super) fn routes() -> Router<App> {
    Router::new()
        .route("/branches/{bid}/tasks", get(list_tasks))
        .route(
            "/branches/{bid}/tasks/{tid}",
            get(get_task).delete(kill_task),
        )
}
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct ListTasksQuery {
    #[serde(default)]
    include_output: bool,
}

async fn list_tasks(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Query(q): Query<ListTasksQuery>,
) -> ApiResult<Json<Value>> {
    Ok(Json(
        app.cluster.exec.list_tasks(bid, q.include_output).await?,
    ))
}

async fn get_task(
    State(app): State<App>,
    Path((bid, tid)): Path<(BranchId, String)>,
) -> ApiResult<Json<Value>> {
    Ok(Json(app.cluster.exec.get_task(bid, tid).await?))
}

async fn kill_task(
    State(app): State<App>,
    Path((bid, tid)): Path<(BranchId, String)>,
) -> ApiResult<Json<Value>> {
    if !mygo_state::store::delegation::current()?.can_exec_control {
        return Err(Error::forbidden("exec.control required").into());
    }
    Ok(Json(app.cluster.exec.kill_task(bid, tid).await?))
}
