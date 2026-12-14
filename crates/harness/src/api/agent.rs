use crate::api::http::{ApiResult, Json, Query};
use crate::{Error, daemon::App};
use axum::{
    body::Bytes,
    extract::{Path, RawQuery, State},
};
use mygo_types::Branch;
use mygo_types::id::BranchId;
use serde::Deserialize;

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct StartRunBody {
    #[serde(default)]
    node: Option<String>,
}

pub async fn start(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    principal: crate::api::principal::MediaPrincipal,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> ApiResult<Json<Branch>> {
    if query.is_some_and(|q| !q.is_empty()) {
        return Err(Error::bad("run accepts only an optional node in the JSON body").into());
    }
    let req: StartRunBody = if body.is_empty() {
        StartRunBody::default()
    } else {
        if !body.trim_ascii_start().starts_with(b"{") {
            return Err(Error::bad("expected a JSON object").into());
        }
        serde_json::from_slice(&body).map_err(|e| Error::bad(e.to_string()))?
    };
    app.db.require_workspace_write(principal.0.clone()).await?;
    Ok(Json(app.engine.start(bid, req.node, principal.0).await?))
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "lowercase")]
enum PauseMode {
    #[default]
    Soft,
    Hard,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pause {
    #[serde(default)]
    mode: PauseMode,
}
pub async fn pause(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    Query(q): Query<Pause>,
) -> ApiResult<Json<Branch>> {
    if !mygo_state::store::delegation::current()?.can_exec_control {
        return Err(Error::forbidden("exec.control required").into());
    }
    Ok(Json(
        app.cluster
            .exec
            .pause_run(bid, matches!(q.mode, PauseMode::Hard))
            .await?,
    ))
}
