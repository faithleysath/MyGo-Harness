mod state;
use crate::{
    App, Json, Query, Result,
    id::{ModelId, ProviderId},
};
use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Map, Value};
use state::{ModelInfo, ProviderInfo};
pub(crate) use state::{
    available_capabilities, check_call_input, model_input_modalities, validate_model_selection,
    validate_synced_model,
};

mod discovery;
mod presets;

pub use discovery::{Discovery, reap_idle};

type Document = Json<Map<String, Value>>;
pub fn routes() -> Router<App> {
    Router::new()
        .route("/providers", get(list_providers).post(create_provider))
        .route(
            "/providers/{id}",
            get(get_provider)
                .patch(patch_provider)
                .delete(archive_provider),
        )
        .route("/providers/{id}/restore", post(restore_provider))
        .merge(discovery::routes())
        .route("/models", get(list_models).post(create_model))
        .route(
            "/models/{id}",
            get(get_model).patch(patch_model).delete(archive_model),
        )
        .route("/models/{id}/restore", post(restore_model))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListOptions {
    #[serde(default)]
    include_archived: bool,
}

async fn archive_provider(
    State(app): State<App>,
    Path(id): Path<ProviderId>,
) -> Result<StatusCode> {
    state::set_provider_archived(&app.db, id, true).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn restore_provider(
    State(app): State<App>,
    Path(id): Path<ProviderId>,
) -> Result<StatusCode> {
    state::set_provider_archived(&app.db, id, false).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn archive_model(State(app): State<App>, Path(id): Path<ModelId>) -> Result<StatusCode> {
    state::set_model_archived(&app.db, id, true).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn restore_model(State(app): State<App>, Path(id): Path<ModelId>) -> Result<StatusCode> {
    state::set_model_archived(&app.db, id, false).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_provider(
    State(app): State<App>,
    Path(id): Path<ProviderId>,
) -> Result<Json<ProviderInfo>> {
    state::get_provider(&app.db, id).await.map(Json)
}

async fn list_providers(
    State(app): State<App>,
    Query(opts): Query<ListOptions>,
) -> Result<Json<Vec<ProviderInfo>>> {
    state::list_providers(&app.db, opts.include_archived)
        .await
        .map(Json)
}

async fn create_provider(
    State(app): State<App>,
    fields: Document,
) -> Result<(StatusCode, Json<ProviderInfo>)> {
    Ok((
        StatusCode::CREATED,
        Json(state::put_provider(&app.db, None, fields.0).await?),
    ))
}

async fn patch_provider(
    State(app): State<App>,
    Path(id): Path<ProviderId>,
    fields: Document,
) -> Result<Json<ProviderInfo>> {
    state::put_provider(&app.db, Some(id), fields.0)
        .await
        .map(Json)
}

async fn get_model(State(app): State<App>, Path(id): Path<ModelId>) -> Result<Json<ModelInfo>> {
    state::get_model(&app.db, id).await.map(Json)
}

async fn list_models(
    State(app): State<App>,
    Query(opts): Query<ListOptions>,
) -> Result<Json<Vec<ModelInfo>>> {
    state::list_models(&app.db, opts.include_archived)
        .await
        .map(Json)
}

async fn create_model(
    State(app): State<App>,
    fields: Document,
) -> Result<(StatusCode, Json<ModelInfo>)> {
    Ok((
        StatusCode::CREATED,
        Json(state::put_model(&app.db, None, fields.0).await?),
    ))
}

async fn patch_model(
    State(app): State<App>,
    Path(id): Path<ModelId>,
    fields: Document,
) -> Result<Json<ModelInfo>> {
    state::put_model(&app.db, Some(id), fields.0)
        .await
        .map(Json)
}
