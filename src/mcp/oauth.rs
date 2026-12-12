mod client;
pub(crate) mod coord;
mod flow;
mod revoke;
mod token;
mod transport;
pub(in crate::mcp) use client::header_has_bearer_challenge;
pub(super) use transport::HttpClient;

use crate::http::ApiResult;
use crate::{App, Error, Json, Result, id::McpServerId};
use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    routing::{get, post},
};
use mygo_state::store::Db;
use reqwest::Url;

use mygo_state::store::mcp::oauth::{
    Account, Binding, Config, LOGIN_TTL, Precheck, Status, decode, parse, validate_endpoint,
};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

pub(super) fn routes() -> Router<App> {
    Router::new()
        .route("/mcp/servers/{id}/oauth", get(status).delete(logout))
        .route("/mcp/servers/{id}/oauth/login", post(login))
        .route("/mcp/servers/{id}/oauth/callback", post(callback))
}

#[derive(Serialize)]
struct Login {
    authorization_url: String,
    redirect_uri: String,
    expires_at: u64,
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
    Ok(Json(flow::start(&app, id).await?))
}

pub(crate) async fn complete_local(db: &Db, id: McpServerId, url: &str) -> Result<()> {
    flow::complete(db, id, url, None).await
}

async fn callback(
    State(app): State<App>,
    Path(id): Path<McpServerId>,
    Json(body): Json<Callback>,
) -> ApiResult<StatusCode> {
    if let Some(initiator_node_id) = flow::callback_initiator_node(&body.url)? {
        let local_node_id = app.exec.presence().local_node_id();
        if initiator_node_id != local_node_id {
            let is_peer = app.db.mcp_callback_peer(initiator_node_id.clone()).await?;
            if is_peer {
                app.exec
                    .forward_oauth_callback(&initiator_node_id, id, body.url)
                    .await?;
                return Ok(StatusCode::NO_CONTENT);
            }
        }
    }
    flow::complete(&app.db, id, &body.url, None).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn logout(State(app): State<App>, Path(id): Path<McpServerId>) -> ApiResult<StatusCode> {
    // An accepted logout must finish revocation even if the HTTP caller disconnects.
    app.workers
        .clone()
        .spawn(async move { revoke::logout(&app, id).await })
        .await
        .map_err(|_| {
            Error::internal("OAuth logout interrupted; check the local login and remote grant")
        })??;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) struct CoordinatorRefreshOutcome {
    pub status: crate::cluster::sync::OAuthRefreshStatus,
    pub server: Option<mygo_state::cluster::ledger::McpServerWire>,
    pub error: Option<String>,
}

pub(crate) async fn refresh_shared_as_coordinator(
    db: &Db,
    id: McpServerId,
    generation: &str,
    rejected_token_hash: Option<[u8; 32]>,
) -> Result<CoordinatorRefreshOutcome> {
    use crate::cluster::sync::OAuthRefreshStatus;
    let gate = db.mcp_refresh_gate(generation).await?;
    let _guard = gate.lock_owned().await;
    let pre = db
        .mcp_refresh_precheck(id, generation, rejected_token_hash)
        .await?;
    let status = match pre {
        Precheck::Early { server, error } => {
            return Ok(CoordinatorRefreshOutcome {
                status: OAuthRefreshStatus::ReauthRequired,
                server,
                error: Some(error.into()),
            });
        }
        Precheck::Proceed {
            account,
            binding,
            endpoint,
            reject_token,
            needs_refresh,
        } => {
            if !needs_refresh {
                OAuthRefreshStatus::UpToDate
            } else {
                if let Some(tok) = reject_token {
                    account.reject(tok).await;
                }
                let base = flow::discovery_base(&endpoint)?;
                let oauth_http = client::OAuthHttp::new(&base).map_err(Error::internal)?;
                match token::acquire_valid_token(&oauth_http, &binding, &account).await {
                    Ok(_) => OAuthRefreshStatus::Refreshed,
                    Err(token::TokenError::ReauthRequired) => OAuthRefreshStatus::ReauthRequired,
                    Err(token::TokenError::Transient) => {
                        return Err(Error::internal("MCP OAuth token refresh failed"));
                    }
                }
            }
        }
    };

    let server = db.mcp_refresh_wire(id, None).await?;
    Ok(CoordinatorRefreshOutcome {
        status,
        server,
        error: None,
    })
}
