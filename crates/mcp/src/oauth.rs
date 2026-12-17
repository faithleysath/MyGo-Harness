mod client;
mod flow;
mod revoke;
mod token;
mod transport;
pub(crate) use client::header_has_bearer_challenge;
pub use flow::{complete_local, start};
pub(super) use transport::HttpClient;

use crate::Mcp;
use futures_util::future::BoxFuture;
use mygo_state::store::mcp::oauth::{
    Account, Binding, Config, LOGIN_TTL, decode, parse, validate_endpoint,
};
use mygo_state::store::{Db, Error, Result};
use mygo_types::id::McpServerId;
use reqwest::Url;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

pub trait Coordinator: Send + Sync {
    fn coordinate_refresh<'a>(
        &'a self,
        peer: &'a str,
        id: McpServerId,
        generation: &'a str,
        rejected_token_hash: Option<[u8; 32]>,
    ) -> BoxFuture<'a, Result<OAuthRefreshStatus>>;
}

#[derive(Serialize)]
pub struct Login {
    authorization_url: String,
    redirect_uri: String,
    expires_at: u64,
}
pub struct CallbackListener {
    pub listener: tokio::net::TcpListener,
    pub login_id: String,
    pub stop: CancellationToken,
}

pub async fn callback(mcp: &Mcp, id: McpServerId, url: String) -> Result<()> {
    complete_local(&mcp.db, id, &url, None).await
}

pub async fn logout(mcp: &Mcp, id: McpServerId, expected: Option<String>) -> Result<()> {
    // An accepted logout must finish revocation even if the HTTP caller disconnects.
    let db = mcp.db.clone();
    mcp.workers
        .spawn(async move { revoke::logout(&db, id, expected).await })
        .await
        .map_err(|_| {
            Error::internal("OAuth logout interrupted; check the local login and remote grant")
        })?
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OAuthRefreshStatus {
    Offline,
    Refreshed,
    UpToDate,
    ReauthRequired,
    Retryable,
    Uncertain,
}

pub struct OAuthRefreshOutcome {
    pub status: OAuthRefreshStatus,
    pub server: Option<mygo_state::cluster::ledger::McpServerWire>,
}

pub async fn refresh_shared(
    db: &Db,
    workers: &tokio_util::task::TaskTracker,
    id: McpServerId,
    generation: &str,
    rejected_token_hash: Option<[u8; 32]>,
) -> Result<OAuthRefreshOutcome> {
    let endpoint = db.mcp_probe_endpoint(id).await?;
    let status = match db.mcp_authorization(id, endpoint.revision, true).await {
        Ok(auth) if auth.is_refresher && auth.account.generation == generation => {
            let guard = auth.gate.clone().lock_owned().await;
            match token::owner(Arc::new(auth), guard, workers, rejected_token_hash).await {
                Ok((status, _)) => status,
                Err(token::TokenError::Retired) => OAuthRefreshStatus::Refreshed,
                Err(token::TokenError::ReauthRequired) => OAuthRefreshStatus::ReauthRequired,
                Err(token::TokenError::Transient) => OAuthRefreshStatus::Retryable,
                Err(token::TokenError::Uncertain) => OAuthRefreshStatus::Uncertain,
            }
        }
        _ => OAuthRefreshStatus::ReauthRequired,
    };
    let server = db.mcp_refresh_wire(id).await?;
    Ok(OAuthRefreshOutcome { status, server })
}
