mod oauth;
use crate::api::http::{ApiResult, Json};
use crate::daemon::App;
use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::get,
};
use mygo_state::store::mcp::config::McpServerInfo;
use mygo_types::id::McpServerId;
use serde_json::{Map, Value};

type Fields = Json<Map<String, Value>>;

pub fn routes() -> Router<App> {
    Router::new()
        .route("/mcp/servers", get(list_servers).post(create_server))
        .route(
            "/mcp/servers/{id}",
            get(get_server).patch(patch_server).delete(delete_server),
        )
        .merge(crate::api::access::Domain::Secrets.protect(oauth::routes()))
}

pub(crate) async fn test_server(
    State(app): State<App>,
    Path(id): Path<McpServerId>,
) -> ApiResult<Json<mygo_mcp::Probe>> {
    Ok(Json(mygo_mcp::probe(&app.mcp, id).await?))
}

async fn list_servers(State(app): State<App>) -> ApiResult<Json<Vec<McpServerInfo>>> {
    Ok(Json(app.db.mcp_servers().await?))
}

async fn get_server(
    State(app): State<App>,
    Path(id): Path<McpServerId>,
) -> ApiResult<Json<McpServerInfo>> {
    Ok(Json(app.db.mcp_server(id).await?))
}

async fn create_server(
    State(app): State<App>,
    Json(fields): Fields,
) -> ApiResult<(StatusCode, Json<McpServerInfo>)> {
    Ok((
        StatusCode::CREATED,
        Json(app.db.create_mcp_server(fields).await?),
    ))
}

async fn patch_server(
    State(app): State<App>,
    Path(id): Path<McpServerId>,
    Json(fields): Fields,
) -> ApiResult<Json<McpServerInfo>> {
    let approval = if fields.get("shared").and_then(Value::as_bool) == Some(false) {
        app.cluster.sync.confirm_mcp_detach(id).await?
    } else {
        None
    };
    Ok(Json(app.db.patch_mcp_server(id, fields, approval).await?))
}

async fn delete_server(
    State(app): State<App>,
    Path(id): Path<McpServerId>,
) -> ApiResult<StatusCode> {
    app.db.delete_mcp_server(id).await?;
    Ok(StatusCode::NO_CONTENT)
}
