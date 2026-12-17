use crate::api::http::{ApiResult, Json, Query};
use crate::api::principal::MediaPrincipal;
use crate::daemon::App;
use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, put},
};
use mygo_state::vfs::skills::{CreateSkill, PutFiles, SkillSummary};
use serde_json::{Value, json};

pub(super) fn routes() -> Router<App> {
    Router::new()
        .route("/skills", get(index).post(create))
        .route("/skills/{name}", get(get_skill).delete(delete))
        .route("/skills/{name}/files", put(put_files))
}

async fn index(State(app): State<App>, actor: MediaPrincipal) -> ApiResult<Json<Value>> {
    app.db.ensure_skills(&actor.0).await?;
    let data = app.db.skill_catalog(actor.0).await?;
    Ok(Json(
        json!({"skills":data.skills,"conflicts":data.conflicts,"fingerprint":data.fingerprint}),
    ))
}

async fn get_skill(
    State(app): State<App>,
    actor: MediaPrincipal,
    Path(name): Path<String>,
) -> ApiResult<Json<Value>> {
    let result = app.db.skill_details(name, actor.0).await?;
    Ok(Json(result))
}

async fn create(
    State(app): State<App>,
    actor: MediaPrincipal,
    Json(req): Json<CreateSkill>,
) -> ApiResult<(StatusCode, Json<SkillSummary>)> {
    let data = app.db.create_skill(req, actor.0).await?;
    Ok((StatusCode::CREATED, Json(data)))
}

async fn put_files(
    State(app): State<App>,
    Path(name): Path<String>,
    actor: MediaPrincipal,
    Json(req): Json<PutFiles>,
) -> ApiResult<Json<SkillSummary>> {
    let skill = app.db.update_skill_files(name, req, actor.0).await?;
    Ok(Json(skill))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct DeleteQuery {
    expected_id: Option<mygo_types::id::EntryId>,
}

async fn delete(
    Query(query): Query<DeleteQuery>,
    State(app): State<App>,
    actor: MediaPrincipal,
    Path(name): Path<String>,
) -> ApiResult<StatusCode> {
    app.db
        .delete_skill(name, query.expected_id, actor.0)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
