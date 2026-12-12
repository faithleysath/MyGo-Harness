use super::oauth;
use crate::{App, Json, Result, id::McpServerId, store::mcp::config::McpServerInfo};
use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::get,
};
use serde_json::{Map, Value};

type Fields = Json<Map<String, Value>>;

pub fn routes() -> Router<App> {
    Router::new()
        .route("/mcp/servers", get(list_servers).post(create_server))
        .route(
            "/mcp/servers/{id}",
            get(get_server).patch(patch_server).delete(delete_server),
        )
        .merge(crate::delegation::Domain::Secrets.protect(oauth::routes()))
}

async fn list_servers(State(app): State<App>) -> Result<Json<Vec<McpServerInfo>>> {
    app.db.mcp_servers().await.map(Json)
}

async fn get_server(
    State(app): State<App>,
    Path(id): Path<McpServerId>,
) -> Result<Json<McpServerInfo>> {
    app.db.mcp_server(id).await.map(Json)
}

async fn create_server(
    State(app): State<App>,
    Json(fields): Fields,
) -> Result<(StatusCode, Json<McpServerInfo>)> {
    Ok((
        StatusCode::CREATED,
        Json(app.db.create_mcp_server(fields).await?),
    ))
}

async fn patch_server(
    State(app): State<App>,
    Path(id): Path<McpServerId>,
    Json(fields): Fields,
) -> Result<Json<McpServerInfo>> {
    app.db.patch_mcp_server(id, fields).await.map(Json)
}

async fn delete_server(State(app): State<App>, Path(id): Path<McpServerId>) -> Result<StatusCode> {
    app.db.delete_mcp_server(id).await?;
    Ok(StatusCode::NO_CONTENT)
}
