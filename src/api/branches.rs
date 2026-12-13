use crate::api::http::{ApiResult, Json, Query};
use crate::{Error, Result, daemon::App};
use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::get,
};
use mygo_mesh::{DeleteGateGuard, WriterTarget};
use mygo_types::Branch;
use mygo_types::id::BranchId;
use serde::Deserialize;
use serde_json::{Map, Value};

pub(crate) fn routes() -> Router<App> {
    Router::new()
        .route("/branches", get(list_branches).post(create_branch))
        .route(
            "/branches/{bid}",
            get(get_branch).patch(patch_branch).delete(delete_branch),
        )
}
type Document = Json<Map<String, Value>>;

async fn create_branch(
    State(app): State<App>,
    body: Option<Document>,
) -> ApiResult<(StatusCode, Json<Branch>)> {
    let created = app
        .db
        .create_branch(body.map(|x| x.0).unwrap_or_default())
        .await?;
    Ok((StatusCode::CREATED, Json(created)))
}

async fn get_branch(State(app): State<App>, Path(bid): Path<BranchId>) -> ApiResult<Json<Branch>> {
    Ok(Json(app.db.branch_view(bid).await?))
}

async fn patch_branch(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Json(fields): Document,
) -> ApiResult<Json<Branch>> {
    if fields.is_empty() {
        return Err(Error::bad("expected branch settings").into());
    }
    let probe_remote = fields.contains_key("head_message_id");
    match app
        .cluster
        .exec
        .resolve_branch_writer(bid, probe_remote)
        .await?
    {
        WriterTarget::Remote(peer_id) => Ok(Json(
            app.cluster
                .exec
                .patch_branch_remote(&peer_id, bid, fields)
                .await?,
        )),
        WriterTarget::Local => Ok(Json(app.db.patch_branch_local(bid, fields).await?)),
    }
}

async fn delete_branch(State(app): State<App>, Path(bid): Path<BranchId>) -> ApiResult<StatusCode> {
    let delete_gate = app.cluster.exec.acquire_delete_gate(bid).await?;
    // The SQLite job can outlive its HTTP caller. Keep its grant through commit or rollback.
    app.workers
        .clone()
        .spawn(finish_delete(app, bid, delete_gate))
        .await
        .map_err(|_| Error::internal("branch delete interrupted; check branch state"))?
        .map_err(Into::into)
}

async fn finish_delete(
    app: App,
    bid: BranchId,
    delete_gate: DeleteGateGuard,
) -> Result<StatusCode> {
    let res = app.db.delete_branch(bid).await;
    delete_gate.release_now().await;
    res?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BranchListPage {
    after: Option<BranchId>,
    #[serde(default = "default_limit")]
    limit: i64,
}
pub(crate) fn default_limit() -> i64 {
    50
}
pub(crate) fn check_limit(limit: i64) -> Result<()> {
    if !(1..=200).contains(&limit) {
        Err(Error::bad("expected limit 1..200"))
    } else {
        Ok(())
    }
}

async fn list_branches(
    State(app): State<App>,
    Query(page): Query<BranchListPage>,
) -> ApiResult<Json<Vec<Branch>>> {
    check_limit(page.limit)?;
    Ok(Json(app.db.list_branches(page.after, page.limit).await?))
}
