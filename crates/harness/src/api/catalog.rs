use crate::api::http::{ApiResult, Json, Query};
use crate::daemon::App;
use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use mygo_state::catalog;
use mygo_state::catalog::{ModelInfo, ProviderInfo};
use mygo_types::id::{ModelId, ProviderId};
use serde::Deserialize;
use serde_json::{Map, Value};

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
) -> ApiResult<StatusCode> {
    catalog::set_provider_archived(&app.db, id, true).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn restore_provider(
    State(app): State<App>,
    Path(id): Path<ProviderId>,
) -> ApiResult<StatusCode> {
    catalog::set_provider_archived(&app.db, id, false).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn archive_model(State(app): State<App>, Path(id): Path<ModelId>) -> ApiResult<StatusCode> {
    catalog::set_model_archived(&app.db, id, true).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn restore_model(State(app): State<App>, Path(id): Path<ModelId>) -> ApiResult<StatusCode> {
    catalog::set_model_archived(&app.db, id, false).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn get_provider(
    State(app): State<App>,
    Path(id): Path<ProviderId>,
) -> ApiResult<Json<ProviderInfo>> {
    Ok(Json(catalog::get_provider(&app.db, id).await?))
}

async fn list_providers(
    State(app): State<App>,
    Query(opts): Query<ListOptions>,
) -> ApiResult<Json<Vec<ProviderInfo>>> {
    Ok(Json(
        catalog::list_providers(&app.db, opts.include_archived).await?,
    ))
}

async fn create_provider(
    State(app): State<App>,
    fields: Document,
) -> ApiResult<(StatusCode, Json<ProviderInfo>)> {
    Ok((
        StatusCode::CREATED,
        Json(catalog::put_provider(&app.db, None, fields.0).await?),
    ))
}

async fn patch_provider(
    State(app): State<App>,
    Path(id): Path<ProviderId>,
    fields: Document,
) -> ApiResult<Json<ProviderInfo>> {
    Ok(Json(
        catalog::put_provider(&app.db, Some(id), fields.0).await?,
    ))
}

async fn get_model(State(app): State<App>, Path(id): Path<ModelId>) -> ApiResult<Json<ModelInfo>> {
    Ok(Json(catalog::get_model(&app.db, id).await?))
}

async fn list_models(
    State(app): State<App>,
    Query(opts): Query<ListOptions>,
) -> ApiResult<Json<Vec<ModelInfo>>> {
    Ok(Json(
        catalog::list_models(&app.db, opts.include_archived).await?,
    ))
}

async fn create_model(
    State(app): State<App>,
    fields: Document,
) -> ApiResult<(StatusCode, Json<ModelInfo>)> {
    Ok((
        StatusCode::CREATED,
        Json(catalog::put_model(&app.db, None, fields.0).await?),
    ))
}

async fn patch_model(
    State(app): State<App>,
    Path(id): Path<ModelId>,
    fields: Document,
) -> ApiResult<Json<ModelInfo>> {
    Ok(Json(catalog::put_model(&app.db, Some(id), fields.0).await?))
}
