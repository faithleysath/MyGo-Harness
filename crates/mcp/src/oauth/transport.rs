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
                Ok(
                    RefreshCoordination::PendingConfirmation
                    | RefreshCoordination::Delegated {
                        reauth_required: false,
                    },
                ) => {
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
        let auth = auth.clone();
        let token = workers
            .spawn(async move {
                let _guard = guard;
                tokio::time::timeout(
                    Duration::from_secs(45),
                    token::acquire_valid_token(&auth.oauth_http, &auth.binding, &auth.account),
                )
                .await
                .map_err(|_| TokenError::Transient)?
            })
            .await
            .map_err(|_| McpError::TransportClosed)?
            .map_err(|err| match err {
                TokenError::ReauthRequired => McpError::AuthRequired,
                TokenError::Transient => McpError::TransportClosed,
            })?;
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
