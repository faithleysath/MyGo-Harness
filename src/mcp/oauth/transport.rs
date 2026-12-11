use super::client::OAuthHttp;
use super::storage::TokenError;
use super::*;
use crate::cluster::Cluster;
use crate::mcp::client::McpError;
use tokio_util::task::TaskTracker;

struct Authorization {
    endpoint: String,
    oauth_http: OAuthHttp,
    binding: Binding,
    account: Account,
    gate: Arc<tokio::sync::Mutex<()>>,
    cluster: Arc<Cluster>,
    workers: TaskTracker,
}

#[derive(Clone)]
pub(in crate::mcp) struct HttpClient {
    pub(in crate::mcp) http: reqwest::Client,
    authorization: Option<Arc<Authorization>>,
}

impl HttpClient {
    #[allow(
        clippy::too_many_arguments,
        reason = "OAuth HTTP client constructor takes client, DB, cluster, server identity, and transport config explicitly"
    )]
    pub(in crate::mcp) async fn new(
        http: reqwest::Client,
        db: Db,
        cluster: Arc<Cluster>,
        workers: TaskTracker,
        id: McpServerId,
        revision: i64,
        oauth_enabled: bool,
        allow_disabled: bool,
    ) -> std::result::Result<Self, String> {
        let authorization = if oauth_enabled {
            let (generation, binding, endpoint, gate, auth_config_ts, auth_fingerprint) = db
                .call(move |s| {
                    let sql = format!(
                        "SELECT o.generation, o.binding, m.transport, m.config_json,
                                m.auth_config_ts, o.auth_config_ts, o.auth_fingerprint
                         FROM mcp_oauth o JOIN mcp_servers m ON m.id=o.server_id
                         WHERE m.id=? AND m.deleted=0 AND m.revision=? AND (m.enabled OR ?) AND {}",
                        storage::AUTHORIZED_SQL
                    );
                    let (generation, raw, transport, config_json, m_auth_ts, o_auth_ts, o_fp): (
                        String,
                        String,
                        String,
                        String,
                        String,
                        String,
                        String,
                    ) = s
                        .conn
                        .query_row(&sql, params![id, revision, allow_disabled], |row| {
                            Ok((
                                row.get(0)?,
                                row.get(1)?,
                                row.get(2)?,
                                row.get(3)?,
                                row.get(4)?,
                                row.get(5)?,
                                row.get(6)?,
                            ))
                        })
                        .map_err(|e| match e {
                            rusqlite::Error::QueryReturnedNoRows => {
                                Error::bad("MCP OAuth login required")
                            }
                            other => other.into(),
                        })?;
                    let endpoint = storage::verified_endpoint(
                        &transport,
                        &config_json,
                        &m_auth_ts,
                        &o_auth_ts,
                        &o_fp,
                    )
                    .ok_or_else(|| Error::bad("MCP OAuth login required"))?;
                    let gate = s.runtime.mcp.refresh_gate(&generation);
                    Ok((
                        generation,
                        decode::<Binding>(&raw)?,
                        endpoint,
                        gate,
                        m_auth_ts,
                        o_fp,
                    ))
                })
                .await
                .map_err(|e| e.to_string())?;
            let account = Account {
                db,
                id,
                revision,
                generation,
                auth_config_ts,
                auth_fingerprint,
                allow_disabled,
            };
            let base = flow::discovery_base(&endpoint).map_err(|e| e.to_string())?;
            let oauth_http = OAuthHttp::new(&base)?;
            Some(Arc::new(Authorization {
                endpoint,
                oauth_http,
                binding,
                account,
                gate,
                cluster,
                workers,
            }))
        } else {
            None
        };
        Ok(Self {
            http,
            authorization,
        })
    }

    pub(in crate::mcp) async fn acquire_token(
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
            && storage::needs_refresh(&creds, rejected)
        {
            let rejected_hash = rejected
                .then_some(creds.token_response.as_ref())
                .flatten()
                .map(|tr| *blake3::hash(tr.access_token.as_bytes()).as_bytes());
            match super::coord::coordinate_refresh(
                &auth.cluster.sync,
                auth.account.id,
                &auth.account.generation,
                rejected_hash,
            )
            .await
            {
                Ok(super::coord::RefreshCoordination::Delegated {
                    reauth_required: true,
                })
                | Err(_) => return Err(McpError::AuthRequired),
                Ok(
                    super::coord::RefreshCoordination::PendingConfirmation
                    | super::coord::RefreshCoordination::Delegated {
                        reauth_required: false,
                    },
                ) => {
                    if let Ok(Some((creds, rejected))) = auth.account.load_credentials().await
                        && !storage::needs_refresh(&creds, rejected)
                        && let Some(tr) = creds.token_response
                    {
                        return Ok(Some(tr.access_token));
                    }
                    // Never fall back to local refresh after delegating unless the coordinator
                    // explicitly returned control via RefreshCoordination::Local (P1 #5).
                    return Err(McpError::TransportClosed);
                }
                Ok(super::coord::RefreshCoordination::Local) => {}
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
                    storage::acquire_valid_token(&auth.oauth_http, &auth.binding, &auth.account),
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

    pub(in crate::mcp) fn attach_bearer(
        headers: &mut reqwest::header::HeaderMap,
        token: &str,
    ) -> std::result::Result<(), McpError> {
        client::attach_bearer(headers, token).map_err(|()| McpError::InvalidResponse)
    }

    pub(in crate::mcp) async fn on_unauthorized(&self, token: Option<String>) {
        if let (Some(auth), Some(token)) = (&self.authorization, token) {
            auth.account.reject(token).await;
        }
    }
}
