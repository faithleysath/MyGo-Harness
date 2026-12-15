use super::client::OAuthHttp;
use super::token::TokenError;
use super::*;
use crate::client::McpError;
use mygo_state::store::mcp::oauth::{self, needs_refresh};
use tokio_util::task::TaskTracker;

struct Authorization {
    endpoint: String,
    oauth_http: OAuthHttp,
    binding: Binding,
    account: Account,
    gate: Arc<tokio::sync::Mutex<()>>,
    coordinator: Arc<dyn Coordinator>,
    workers: TaskTracker,
}

#[derive(Clone)]
pub(crate) struct HttpClient {
    pub(crate) http: reqwest::Client,
    authorization: Option<Arc<Authorization>>,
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
            let oauth::Authorization {
                account,
                binding,
                endpoint,
                gate,
            } = mcp
                .db
                .mcp_authorization(id, revision, allow_disabled)
                .await
                .map_err(|e| e.to_string())?;
            let base = flow::discovery_base(&endpoint).map_err(|e| e.to_string())?;
            let oauth_http = OAuthHttp::new(&base)?;
            Some(Arc::new(Authorization {
                endpoint,
                oauth_http,
                binding,
                account,
                gate,
                coordinator: mcp.coordinator.clone(),
                workers: mcp.workers.clone(),
            }))
        } else {
            None
        };
        Ok(Self {
            http: mcp.client.clone(),
            authorization,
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
        if let Ok(Some((creds, rejected))) = auth.account.load_credentials().await
            && needs_refresh(&creds, rejected)
        {
            let rejected_hash = rejected
                .then_some(creds.token_response.as_ref())
                .flatten()
                .map(|tr| *blake3::hash(tr.access_token.as_bytes()).as_bytes());
            match auth
                .coordinator
                .coordinate_refresh(auth.account.id, &auth.account.generation, rejected_hash)
                .await
            {
                Ok(RefreshCoordination::Delegated {
                    reauth_required: true,
                })
                | Err(_) => return Err(McpError::AuthRequired),
                Ok(RefreshCoordination::PendingConfirmation) => return Err(McpError::AuthRequired),
                Ok(RefreshCoordination::Delegated {
                    reauth_required: false,
                }) => {
                    if let Ok(Some((creds, rejected))) = auth.account.load_credentials().await
                        && !needs_refresh(&creds, rejected)
                        && let Some(tr) = creds.token_response
                    {
                        return Ok(Some(tr.access_token));
                    }
                    // Never fall back to local refresh after delegating unless the coordinator
                    // explicitly returned control via RefreshCoordination::Local (P1 #5).
                    return Err(McpError::TransportClosed);
                }
                Ok(RefreshCoordination::Local) => {}
            }
        }
        // Queued requests recheck expiry after the previous refresh commits. Once token
        // acquisition starts, finish a possible refresh even if this MCP operation times out:
        // an issuer can rotate its refresh token before the HTTP response reaches us.
        let guard = auth.gate.clone().lock_owned().await;
        let workers = auth.workers.clone();
        let job = auth.clone();
        let result = workers
            .spawn(async move {
                let _guard = guard;
                tokio::time::timeout(
                    Duration::from_secs(45),
                    token::acquire_valid_token(&job.oauth_http, &job.binding, &job.account),
                )
                .await
                .map_err(|_| TokenError::Uncertain)?
            })
            .await
            .map_err(|_| McpError::TransportClosed)?;
        let token = match result {
            Ok(token) => token,
            Err(TokenError::Retired | TokenError::Transient) => {
                return Err(McpError::TransportClosed);
            }
            Err(TokenError::ReauthRequired) => return Err(McpError::AuthRequired),
            Err(TokenError::Uncertain) => {
                // The worker has released its gate. Reconcile before prompting
                // for a new login, without sending another issuer request.
                let _ = auth
                    .coordinator
                    .coordinate_refresh(auth.account.id, &auth.account.generation, None)
                    .await;
                let Some((creds, rejected)) = auth.account.load_credentials().await.ok().flatten()
                else {
                    return Err(McpError::AuthRequired);
                };
                if needs_refresh(&creds, rejected) {
                    return Err(McpError::AuthRequired);
                }
                creds
                    .token_response
                    .ok_or(McpError::AuthRequired)?
                    .access_token
            }
        };
        Ok(Some(token))
    }

    pub(crate) fn attach_bearer(
        headers: &mut reqwest::header::HeaderMap,
        token: &str,
    ) -> std::result::Result<(), McpError> {
        client::attach_bearer(headers, token).map_err(|()| McpError::InvalidResponse)
    }

    pub(crate) async fn on_unauthorized(&self, token: Option<String>) {
        if let (Some(auth), Some(token)) = (&self.authorization, token) {
            auth.account.reject(token).await;
        }
    }
}
