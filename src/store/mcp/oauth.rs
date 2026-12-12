mod account;
mod coord;
mod login;
use crate::{Error, Result, id::McpServerId, store::Db};
pub(crate) use account::{Account, Authorization, needs_refresh};
pub(crate) use coord::{Precheck, ReconciledOAuth, RefreshCoordination, RefreshPlan};
pub(crate) use login::{Grant, LoginStart, PendingLogin, Status};
use reqwest::Url;
use rusqlite::{OptionalExtension, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::time::{SystemTime, UNIX_EPOCH};
use std::{
    collections::HashMap,
    sync::{Arc, Weak},
    time::Duration,
};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub(crate) struct AuthorizationMetadata {
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    #[serde(default)]
    pub registration_endpoint: Option<String>,
    #[serde(default)]
    pub issuer: Option<String>,
    #[serde(default)]
    pub scopes_supported: Option<Vec<String>>,
    #[serde(default)]
    pub response_types_supported: Option<Vec<String>>,
    #[serde(default)]
    pub code_challenge_methods_supported: Option<Vec<String>>,
    #[serde(flatten)]
    pub additional_fields: HashMap<String, Value>,
}

#[derive(Clone, Deserialize, Serialize)]
pub(crate) struct TokenResponse {
    pub access_token: String,
    pub token_type: String,
    #[serde(default)]
    pub expires_in: Option<u64>,
    #[serde(default)]
    pub refresh_token: Option<String>,
    #[serde(default)]
    pub scope: Option<String>,
}

#[derive(Clone, Deserialize, Serialize)]
pub(crate) struct StoredCredentials {
    pub client_id: String,
    #[serde(default)]
    pub token_response: Option<TokenResponse>,
    #[serde(default)]
    pub granted_scopes: Vec<String>,
    #[serde(default)]
    pub token_received_at: Option<u64>,
    #[serde(default)]
    pub issuer: Option<String>,
}

#[derive(Clone, Deserialize, Serialize)]
pub(crate) struct PendingState {
    pub pkce_verifier: String,
    pub csrf_token: String,
    #[serde(default)]
    pub expected_issuer: Option<String>,
    #[serde(default)]
    pub require_issuer: bool,
    pub created_at: u64,
    #[serde(default)]
    pub requested_scopes: Vec<String>,
}

pub(crate) fn now_epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub(crate) const LOGIN_TTL: u32 = 600;
const PENDING_REFRESH_STALE_SECS: i64 = 300;

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct PendingRefreshState {
    pub coordinator: String,
    pub fp: String,
    #[serde(default)]
    pub created_at: i64,
}

impl PendingRefreshState {
    fn is_stale_or_orphaned(&self, conn: &rusqlite::Connection, now_secs: i64) -> Result<bool> {
        let peer_known: bool = conn
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM cluster_peers WHERE node_id=?1)")?
            .query_row([&self.coordinator], |r| r.get(0))?;
        if !peer_known {
            return Ok(true);
        }
        Ok(self.created_at <= 0
            || now_secs.saturating_sub(self.created_at) >= PENDING_REFRESH_STALE_SECS)
    }

    fn clear_if_current(
        &self,
        conn: &rusqlite::Connection,
        id: McpServerId,
        generation: &str,
    ) -> Result<()> {
        conn.execute(
            "UPDATE mcp_oauth SET pending_refresh=NULL WHERE server_id=?1 AND generation=?2
             AND json_extract(pending_refresh,'$.coordinator')=?3 AND json_extract(pending_refresh,'$.fp')=?4",
            params![id, generation, self.coordinator, self.fp],
        )?;
        Ok(())
    }
}

pub(crate) fn clear_all_pending_refreshes(conn: &rusqlite::Connection) -> Result<()> {
    conn.execute(
        "UPDATE mcp_oauth SET pending_refresh=NULL WHERE pending_refresh IS NOT NULL",
        [],
    )?;
    Ok(())
}

pub(crate) fn clear_pending_refreshes_for_coordinator(
    conn: &rusqlite::Connection,
    coordinator_node_id: &str,
) -> Result<()> {
    conn.execute(
        "UPDATE mcp_oauth SET pending_refresh=NULL
         WHERE json_extract(pending_refresh,'$.coordinator')=?1",
        [coordinator_node_id],
    )?;
    Ok(())
}

fn credentials_fingerprint(raw_credentials: Option<&str>) -> Option<String> {
    let raw = raw_credentials?;
    let creds = decode::<StoredCredentials>(raw).ok()?;
    let tr = creds.token_response.as_ref()?;
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"mygo-oauth-cred-fp-v1\0");
    let update_opt_str = |h: &mut blake3::Hasher, s: Option<&str>| match s {
        Some(v) => {
            h.update(&[1]);
            h.update(&(v.len() as u64).to_le_bytes());
            h.update(v.as_bytes());
        }
        None => {
            h.update(&[0]);
        }
    };
    update_opt_str(&mut hasher, tr.refresh_token.as_deref());
    update_opt_str(&mut hasher, Some(tr.access_token.as_str()));
    match tr.expires_in {
        Some(v) => {
            hasher.update(&[1]);
            hasher.update(&v.to_le_bytes());
        }
        None => {
            hasher.update(&[0]);
        }
    }
    match creds.token_received_at {
        Some(v) => {
            hasher.update(&[1]);
            hasher.update(&v.to_le_bytes());
        }
        None => {
            hasher.update(&[0]);
        }
    }
    Some(hasher.finalize().to_hex().to_string())
}

fn credentials_need_refresh(raw_credentials: Option<&str>, rejected: bool) -> bool {
    let Some(raw) = raw_credentials else {
        return false;
    };
    let Ok(creds) = decode::<StoredCredentials>(raw) else {
        return false;
    };
    needs_refresh(&creds, rejected)
}

#[derive(Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Config {
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    #[serde(default)]
    pub scopes: Vec<String>,
    pub redirect_uri: Option<String>,
}

pub(crate) fn validate_endpoint(url: &Url) -> Result<()> {
    let host = url.host_str().unwrap_or_default();
    if (url.scheme() != "https"
        && !(url.scheme() == "http" && mygo_host::outbound::is_loopback_host(url)))
        || host.is_empty()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(Error::bad(
            "OAuth requires HTTPS or HTTP loopback without user info or fragment",
        ));
    }
    Ok(())
}

impl Config {
    pub(super) fn validate(&self) -> Result<()> {
        if self
            .client_id
            .as_ref()
            .is_some_and(|id| id.trim().is_empty())
            || (self.client_secret.is_some() && self.client_id.is_none())
        {
            return Err(Error::bad(
                "expected an OAuth client ID when providing client credentials",
            ));
        }
        if self.scopes.iter().any(|scope| {
            scope.is_empty()
                || !scope
                    .bytes()
                    .all(|c| matches!(c, 0x21 | 0x23..=0x5b | 0x5d..=0x7e))
        }) {
            return Err(Error::bad("invalid OAuth scope"));
        }
        if let Some(uri) = &self.redirect_uri {
            let url = parse(uri)?;
            validate_endpoint(&url)?;
            if url.query().is_some() {
                return Err(Error::bad("OAuth redirect URI cannot include a query"));
            }
        }
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Runtime {
    listeners: HashMap<McpServerId, (String, CancellationToken)>,
    refresh: HashMap<String, Weak<Mutex<()>>>,
}
impl Runtime {
    pub(super) fn cancel_login(&mut self, id: McpServerId) {
        if let Some((_, stop)) = self.listeners.remove(&id) {
            stop.cancel();
        }
    }
}

impl super::Connections {
    fn refresh_gate(&mut self, generation: &str) -> Arc<Mutex<()>> {
        let refresh = &mut self.oauth.refresh;
        refresh.retain(|_, gate| gate.strong_count() > 0);
        if let Some(gate) = refresh.get(generation).and_then(Weak::upgrade) {
            return gate;
        }
        let gate = Arc::new(Mutex::new(()));
        refresh.insert(generation.to_owned(), Arc::downgrade(&gate));
        gate
    }
}

// Called on the SQLite worker in the same operation that copies the grant.
// The generation gate also covers an issuer request whose response is still in flight.
pub(super) fn guard_grant_copy(
    conn: &rusqlite::Connection,
    mcp: &mut super::Connections,
    id: McpServerId,
) -> Result<Option<tokio::sync::OwnedMutexGuard<()>>> {
    let row: Option<(String, Option<String>)> = conn
        .prepare_cached(
            "SELECT generation,pending_refresh FROM mcp_oauth
             JOIN mcp_servers ON id=server_id WHERE server_id=? AND shared=1 AND deleted=0",
        )?
        .query_row([id], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    let Some((generation, pending_raw)) = row else {
        return Ok(None);
    };
    if let Some(raw) = pending_raw {
        let now_secs = crate::utc::now_secs();
        let clear = match serde_json::from_str::<PendingRefreshState>(&raw) {
            Ok(pr) => pr.is_stale_or_orphaned(conn, now_secs)?,
            Err(_) => true,
        };
        if clear {
            conn.execute(
                "UPDATE mcp_oauth SET pending_refresh=NULL WHERE server_id=?1 AND generation=?2",
                params![id, generation],
            )?;
        } else {
            return Err(Error::conflict(
                "OAuth refresh is awaiting confirmation; retry detaching later",
            ));
        }
    }
    mcp.refresh_gate(&generation)
        .try_lock_owned()
        .map(Some)
        .map_err(|_| Error::conflict("OAuth refresh in progress; retry detaching later"))
}

pub(crate) fn parse(value: &str) -> Result<Url> {
    Url::parse(value).map_err(|_| Error::bad("invalid OAuth URL"))
}
fn encode(value: &impl Serialize) -> Result<String> {
    serde_json::to_string(value).map_err(|_| Error::internal("failed to encode MCP OAuth data"))
}
pub(crate) fn decode<T: DeserializeOwned>(raw: &str) -> Result<T> {
    serde_json::from_str(raw).map_err(|_| Error::internal("invalid stored MCP OAuth data"))
}

// Restore the exact token endpoint, issuer, client and resource selected during authorization.
// Discovery never silently retargets a previously granted refresh token.
#[derive(Serialize, Deserialize)]
pub(crate) struct Binding {
    pub resource: String,
    pub metadata: AuthorizationMetadata,
    pub client_id: String,
    pub client_secret: Option<String>,
    pub redirect_uri: String,
}
