use super::token::TokenError;
use super::*;
use crate::client::McpError;
use mygo_state::store::mcp::oauth::{Access, Authorization};
use tokio_util::task::TaskTracker;

#[derive(Clone)]
pub(crate) struct HttpClient {
    pub(crate) http: reqwest::Client,
    authorization: Option<Arc<Authorization>>,
    coordinator: Arc<dyn Coordinator>,
    workers: TaskTracker,
}

impl HttpClient {
    pub(crate) async fn new(
        mcp: &Mcp,
        id: McpServerId,
        revision: i64,
        oauth_enabled: bool,
        allow_disabled: bool,
    ) -> std::result::Result<Self, String> {
        let authorization = if oauth_enabled {
            Some(Arc::new(
                mcp.db
                    .mcp_authorization(id, revision, allow_disabled)
                    .await
                    .map_err(|e| e.to_string())?,
            ))
        } else {
            None
        };
        Ok(Self {
            http: mcp.client.clone(),
            authorization,
            coordinator: mcp.coordinator.clone(),
            workers: mcp.workers.clone(),
        })
    }

    pub(crate) async fn acquire_token(
        &self,
        uri: &str,
    ) -> std::result::Result<Option<String>, McpError> {
        let Some(auth) = &self.authorization else {
            return Ok(None);
        };
        if auth.endpoint != uri {
            return Err(McpError::AuthRequired);
        }
        let load = || async {
            auth.account
                .load_credentials()
                .await
                .map_err(|_| McpError::TransportClosed)?
                .ok_or(McpError::AuthRequired)
        };
        let token = |access: Access| {
            access
                .creds
                .token_response
                .map(|t| Some(t.access_token))
                .ok_or(McpError::AuthRequired)
        };
        let access = load().await?;
        if !access.needs_refresh(true) {
            return token(access);
        }
        let guard = auth.gate.clone().lock_owned().await;
        if auth.is_refresher {
            return token::owner(auth.clone(), guard, &self.workers, None)
                .await
                .map(|(_, at)| Some(at))
                .map_err(|err| match err {
                    TokenError::ReauthRequired | TokenError::Uncertain => McpError::AuthRequired,
                    TokenError::Transient | TokenError::Retired => McpError::TransportClosed,
                });
        }
        let access = load().await?;
        if !access.needs_refresh(true) {
            return token(access);
        }
        let rejected = access
            .creds
            .token_response
            .as_ref()
            .filter(|_| access.rejected)
            .map(|t| *blake3::hash(t.access_token.as_bytes()).as_bytes());
        let status = self
            .coordinator
            .coordinate_refresh(
                &auth.refresher_node_id,
                auth.account.id,
                &auth.account.generation,
                rejected,
            )
            .await
            .map_err(|_| McpError::RefreshRetry)?;
        match status {
            OAuthRefreshStatus::Offline => {
                Err(McpError::RefresherOffline(auth.refresher_name.clone()))
            }
            OAuthRefreshStatus::Retryable => Err(McpError::RefreshRetry),
            OAuthRefreshStatus::ReauthRequired | OAuthRefreshStatus::Uncertain => {
                Err(McpError::AuthRequired)
            }
            OAuthRefreshStatus::UpToDate | OAuthRefreshStatus::Refreshed => {
                let latest = load().await?;
                if latest.needs_refresh(false) {
                    return Err(McpError::RefreshRetry);
                }
                token(latest)
            }
        }
    }

    pub(crate) fn attach_bearer(
        headers: &mut reqwest::header::HeaderMap,
        token: &str,
    ) -> std::result::Result<(), McpError> {
        client::attach_bearer(headers, token).map_err(|()| McpError::InvalidResponse)
    }

    pub(crate) async fn on_unauthorized(&self, token: Option<String>) {
        if let (Some(auth), Some(token)) = (&self.authorization, token) {
            let _ = auth.account.reject(token).await;
        }
    }
}
