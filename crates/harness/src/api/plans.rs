use crate::api::http::ApiResult;
use crate::{Error, Result, daemon::App};
use axum::{
    Router,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{StatusCode, header},
    response::Response,
    routing::{get, post},
};
use mygo_state::plans;
use mygo_types::id::{BranchId, PlanId, RunId};
use serde::Deserialize;

pub(crate) fn routes() -> Router<App> {
    Router::new()
        .route("/branches/{bid}/context-preview", get(preview))
        .route("/branches/{bid}/plans", post(stage))
        .route("/plans/{pid}", get(get_plan))
        .route("/runs/{rid}/plan", get(run_plan))
}

async fn preview(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    principal: crate::api::principal::MediaPrincipal,
) -> ApiResult<Response> {
    plans::require_read(&app.db, principal.0).await?;
    response(plans::preview(&app.db, bid).await?, StatusCode::OK).map_err(Into::into)
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct StageBody {
    preview_fingerprint: Option<String>,
}
async fn stage(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    principal: crate::api::principal::MediaPrincipal,
    body: Bytes,
) -> ApiResult<Response> {
    app.db.require_workspace_write(principal.0).await?;
    let req: StageBody = if body.is_empty() {
        Default::default()
    } else {
        serde_json::from_slice(&body).map_err(|e| Error::bad(e.to_string()))?
    };
    response(
        plans::stage(&app.db, bid, req.preview_fingerprint).await?,
        StatusCode::CREATED,
    )
    .map_err(Into::into)
}

async fn get_plan(
    State(app): State<App>,
    Path(pid): Path<PlanId>,
    principal: crate::api::principal::MediaPrincipal,
) -> ApiResult<Response> {
    plans::require_read(&app.db, principal.0).await?;
    response(plans::historical(&app.db, pid, None).await?, StatusCode::OK).map_err(Into::into)
}

async fn run_plan(
    State(app): State<App>,
    Path(rid): Path<RunId>,
    principal: crate::api::principal::MediaPrincipal,
) -> ApiResult<Response> {
    plans::require_read(&app.db, principal.0).await?;
    let pid = plans::run_plan(&app.db, rid).await?;
    response(
        plans::historical(&app.db, pid, Some(rid)).await?,
        StatusCode::OK,
    )
    .map_err(Into::into)
}

fn response(bytes: Bytes, status: StatusCode) -> Result<Response> {
    Ok(Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from(bytes))
        .unwrap())
}
