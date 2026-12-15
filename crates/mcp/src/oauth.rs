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
    Account, Binding, Config, LOGIN_TTL, Precheck, RefreshCoordination, decode, parse,
    validate_endpoint,
};
use mygo_state::store::{Db, Error, Result, delegation};
use mygo_types::id::McpServerId;
use reqwest::Url;
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

pub trait Coordinator: Send + Sync {
    fn coordinate_refresh<'a>(
        &'a self,
        id: McpServerId,
        generation: &'a str,
        rejected_token_hash: Option<[u8; 32]>,
    ) -> BoxFuture<'a, Result<RefreshCoordination>>;
    fn forward_callback(
        &self,
        peer: String,
        id: McpServerId,
        url: String,
    ) -> BoxFuture<'_, Result<()>>;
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
    if let Some(peer) = flow::callback_initiator_node(&url)?
        && peer != mcp.settings.node_id
        && mcp.db.mcp_callback_peer(peer.clone()).await?
    {
        if delegation::current()?.is_remote() {
            return Err(Error::forbidden("multi-hop OAuth callback is forbidden"));
        }
        return mcp.coordinator.forward_callback(peer, id, url).await;
    }
    complete_local(&mcp.db, id, &url, None).await
}

pub async fn logout(mcp: &Mcp, id: McpServerId) -> Result<()> {
    // An accepted logout must finish revocation even if the HTTP caller disconnects.
    let db = mcp.db.clone();
    mcp.workers
        .spawn(async move { revoke::logout(&db, id).await })
        .await
        .map_err(|_| {
            Error::internal("OAuth logout interrupted; check the local login and remote grant")
        })?
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OAuthRefreshStatus {
    Refreshed,
    UpToDate,
    ReauthRequired,
    Retryable,
    Uncertain,
}

pub struct OAuthRefreshOutcome {
    pub status: OAuthRefreshStatus,
    pub server: Option<mygo_state::cluster::ledger::McpServerWire>,
    pub error: Option<String>,
}

pub async fn refresh_shared(
    db: &Db,
    id: McpServerId,
    generation: &str,
    rejected_token_hash: Option<[u8; 32]>,
) -> Result<OAuthRefreshOutcome> {
    let gate = db.mcp_refresh_gate(generation).await?;
    let _guard = gate.lock_owned().await;
    let pre = db
        .mcp_refresh_precheck(id, generation, rejected_token_hash)
        .await?;
    let status = match pre {
        Precheck::Uncertain(server) => {
            return Ok(OAuthRefreshOutcome {
                status: OAuthRefreshStatus::Uncertain,
                server,
                error: None,
            });
        }
        Precheck::Early { server, error } => {
            return Ok(OAuthRefreshOutcome {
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
                    Ok(_) | Err(token::TokenError::Retired) => OAuthRefreshStatus::Refreshed,
                    Err(token::TokenError::ReauthRequired) => OAuthRefreshStatus::ReauthRequired,
                    Err(token::TokenError::Transient) => OAuthRefreshStatus::Retryable,
                    Err(token::TokenError::Uncertain) => OAuthRefreshStatus::Uncertain,
                }
            }
        }
    };

    let server = db.mcp_refresh_wire(id, None).await?;
    Ok(OAuthRefreshOutcome {
        status,
        server,
        error: None,
    })
}
