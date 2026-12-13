use crate::api::http::{ApiResult, Json, Query};
use crate::{Error, daemon::App};
use axum::{
    body::Bytes,
    extract::{Path, State},
};
use mygo_types::Branch;
use mygo_types::id::BranchId;
use serde::Deserialize;

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct StartRunBody {
    #[serde(default)]
    node: Option<String>,
    #[serde(default)]
    plan_id: Option<mygo_types::id::PlanId>,
    #[serde(default)]
    preview_fingerprint: Option<String>,
}

pub async fn start(
    State(app): State<App>,
    Path(bid): Path<BranchId>,
    principal: crate::api::principal::MediaPrincipal,
    body: Bytes,
) -> ApiResult<Json<Branch>> {
    let req: StartRunBody = if body.is_empty() {
        StartRunBody::default()
    } else {
        serde_json::from_slice(&body).map_err(|e| Error::bad(e.to_string()))?
    };
    app.db.require_workspace_write(principal.0.clone()).await?;
    let selection = mygo_state::plans::Selection {
        plan_id: req.plan_id,
        preview_fingerprint: req.preview_fingerprint,
    };
    Ok(Json(
        app.engine
            .start(bid, req.node, principal.0, selection)
            .await?,
    ))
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
