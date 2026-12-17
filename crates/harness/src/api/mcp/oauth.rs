use crate::api::http::{ApiResult, Json, Query};
use crate::{Error, Result, daemon::App};
use axum::{
    Router,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, Uri, header},
    routing::{get, post},
};
use mygo_mcp::oauth::{self, CallbackListener, Login};
use mygo_state::store::mcp::oauth::{LOGIN_TTL, Status};
use mygo_types::id::McpServerId;
use serde::Deserialize;
use std::time::Duration;

pub(super) fn routes() -> Router<App> {
    Router::new()
        .route("/mcp/servers/{id}/oauth", get(status).delete(logout))
        .route("/mcp/servers/{id}/oauth/login", post(login))
        .route("/mcp/servers/{id}/oauth/callback", post(callback))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Callback {
    url: String,
}

async fn status(State(app): State<App>, Path(id): Path<McpServerId>) -> ApiResult<Json<Status>> {
    Ok(Json(app.db.mcp_oauth_status(id).await?))
}
async fn login(State(app): State<App>, Path(id): Path<McpServerId>) -> ApiResult<Json<Login>> {
    let (login, listener) = oauth::start(&app.mcp, id).await?;
    if let Some(listener) = listener {
        serve_callback(&app, id, listener)?;
    }
    Ok(Json(login))
}

async fn callback(
    State(app): State<App>,
    Path(id): Path<McpServerId>,
    Json(body): Json<Callback>,
) -> ApiResult<StatusCode> {
    oauth::callback(&app.mcp, id, body.url).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Logout {
    generation: Option<String>,
}

async fn logout(
    State(app): State<App>,
    Path(id): Path<McpServerId>,
    Query(query): Query<Logout>,
) -> ApiResult<StatusCode> {
    oauth::logout(&app.mcp, id, query.generation).await?;
    Ok(StatusCode::NO_CONTENT)
}

fn serve_callback(app: &App, id: McpServerId, callback: CallbackListener) -> Result<()> {
    let CallbackListener {
        listener,
        stop,
        login_id,
    } = callback;
    let host = listener.local_addr()?.to_string();
    let db = app.db.clone();
    let pending_id = login_id.clone();
    let routes = Router::new().route(
        "/callback",
        get(move |headers: HeaderMap, uri: Uri| {
            let (db, host, login_id) = (db.clone(), host.clone(), pending_id.clone());
            async move {
                // Accept only origin-form requests for this socket's exact loopback authority.
                if headers.get(header::HOST).and_then(|h| h.to_str().ok()) != Some(host.as_str())
                    || uri.authority().is_some()
                {
                    return Err(Error::bad("invalid OAuth callback host").into());
                }
                oauth::complete_local(&db, id, &format!("http://{host}{uri}"), Some(login_id))
                    .await?;
                Ok::<_, crate::api::http::ApiError>((
                    [
                        (header::CACHE_CONTROL, "no-store"),
                        (header::REFERRER_POLICY, "no-referrer"),
                    ],
                    "Authorization complete. You can close this window.",
                ))
            }
        }),
    );
    let shutdown = app.stopping.clone();
    let db = app.db.clone();
    app.workers.spawn(async move {
        let _ = axum::serve(listener, routes)
            .with_graceful_shutdown(async move {
                tokio::select! {
                    _ = shutdown.cancelled() => (),
                    _ = stop.cancelled() => (),
                    _ = tokio::time::sleep(Duration::from_secs(LOGIN_TTL.into())) => (),
                }
            })
            .await;
        let _ = db.finish_mcp_listener(id, login_id).await;
    });
    Ok(())
}
