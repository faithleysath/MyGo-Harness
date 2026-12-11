use crate::{App, Error, Json, Query, Result, id::BranchId};
use axum::{
    Router,
    extract::{Path, State},
    routing::get,
};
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
) -> Result<Json<Value>> {
    app.exec.list_tasks(bid, q.include_output).await.map(Json)
}

async fn get_task(
    State(app): State<App>,
    Path((bid, tid)): Path<(BranchId, String)>,
) -> Result<Json<Value>> {
    app.exec.get_task(bid, tid).await.map(Json)
}

async fn kill_task(
    State(app): State<App>,
    Path((bid, tid)): Path<(BranchId, String)>,
) -> Result<Json<Value>> {
    if !crate::delegation::current()?.can_exec_control {
        return Err(Error::forbidden("exec.control required"));
    }
    app.exec.kill_task(bid, tid).await.map(Json)
}
