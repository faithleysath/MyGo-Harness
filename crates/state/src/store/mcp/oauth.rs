pub(super) mod account;

mod login;
use crate::{Error, Result, store::Db};
pub use account::{Access, Account, Authorization, RefreshSave, RefreshSnapshot};

pub use login::{Grant, LoginAttempt, LoginStart, PendingLogin, Status};
use mygo_types::id::McpServerId;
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
use url::Url;

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct AuthorizationMetadata {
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
    pub additional_fields: std::collections::BTreeMap<String, Value>,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct TokenResponse {
    pub access_token: String,
    pub token_type: String,
    #[serde(default)]
    pub expires_in: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    #[serde(default)]
    pub scope: Option<String>,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct StoredCredentials {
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
pub struct PendingState {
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

pub fn now_epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub const LOGIN_TTL: u32 = 600;

impl StoredCredentials {
    fn split(mut self) -> Result<(String, Option<String>)> {
        let refresh = self
            .token_response
            .as_mut()
            .and_then(|t| t.refresh_token.take());
        Ok((encode(&self)?, refresh))
    }
}

pub(crate) fn clear_login(conn: &rusqlite::Connection, id: McpServerId) -> Result<()> {
    conn.prepare_cached("DELETE FROM mcp_pending_login WHERE server_id=?")?
        .execute([id])?;
    Ok(())
}

pub(crate) fn clear(conn: &rusqlite::Connection, id: McpServerId) -> Result<()> {
    clear_login(conn, id)?;
    conn.prepare_cached("DELETE FROM mcp_oauth WHERE server_id=?")?
        .execute([id])?;
    Ok(())
}

fn stage(tx: &mut crate::store::DbTx<'_>, id: McpServerId) -> Result<()> {
    if tx
        .prepare_cached("SELECT 1 FROM mcp_servers WHERE id=? AND shared AND NOT deleted")?
        .exists([id])?
    {
        tx.stage_catalog();
    }
    Ok(())
}

fn revoke(tx: &mut crate::store::DbTx<'_>, id: McpServerId) -> Result<()> {
    let ts = tx.tick_hlc()?;
    tx.execute("UPDATE mcp_oauth SET revoked=1,refreshable=0,refresh_token=NULL,credentials=NULL,binding=NULL,pending_refresh=NULL,rejected=0,hlc_ts=? WHERE server_id=?", (ts, id))?;
    stage(tx, id)
}

pub(crate) fn validate_grant(
    g: &mut crate::cluster::ledger::McpOAuthGrantWire,
    config: &Config,
    endpoint: &str,
) -> Result<()> {
    let invalid = || Error::bad("invalid replicated OAuth grant");
    if !mygo_trust::crypto::is_valid_node_id(&g.refresher_node_id)
        || g.generation.rsplit(':').next() != Some(&g.refresher_node_id)
    {
        return Err(invalid());
    }
    if g.revoked {
        return if g.credentials.is_none() && !g.refreshable && g.generation < g.hlc_ts {
            Ok(())
        } else {
            Err(invalid())
        };
    }
    let creds: StoredCredentials =
        decode(g.credentials.as_deref().ok_or_else(invalid)?).map_err(|_| invalid())?;
    let token = creds.token_response.as_ref().ok_or_else(invalid)?;
    let issuer = parse(creds.issuer.as_deref().ok_or_else(invalid)?)?;
    validate_endpoint(&issuer)?;
    if (parse(endpoint)?.scheme() == "https" && issuer.scheme() != "https")
        || config
            .client_id
            .as_ref()
            .is_some_and(|id| id != &creds.client_id)
        || creds.client_id.trim().is_empty()
        || token.access_token.is_empty()
        || !token.token_type.eq_ignore_ascii_case("bearer")
        || token.refresh_token.is_some()
    {
        return Err(invalid());
    }
    g.credentials = Some(encode(&creds)?);
    Ok(())
}

pub fn is_resource_id_valid(expected: &Url, actual: &Url) -> bool {
    let exp = expected.path();
    let act = actual.path();
    expected.origin() == actual.origin()
        && (exp == act
            || (exp.starts_with(act)
                && (act.ends_with('/') || exp.as_bytes().get(act.len()) == Some(&b'/'))))
}

#[derive(Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    #[serde(default)]
    pub scopes: Vec<String>,
    pub redirect_uri: Option<String>,
}

pub fn validate_endpoint(url: &Url) -> Result<()> {
    let host = url.host_str().unwrap_or_default();
    if (url.scheme() != "https"
        && !(url.scheme() == "http" && mygo_base::url_host::is_loopback_host(url)))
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
    pub(super) refresh: HashMap<String, Weak<Mutex<()>>>,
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

pub fn parse(value: &str) -> Result<Url> {
    Url::parse(value).map_err(|_| Error::bad("invalid OAuth URL"))
}
fn encode(value: &impl Serialize) -> Result<String> {
    serde_json::to_string(value).map_err(|_| Error::internal("failed to encode MCP OAuth data"))
}
pub fn decode<T: DeserializeOwned>(raw: &str) -> Result<T> {
    serde_json::from_str(raw).map_err(|_| Error::internal("invalid stored MCP OAuth data"))
}

// Restore the exact token endpoint, issuer, client and resource selected during authorization.
// Discovery never silently retargets a previously granted refresh token.
#[derive(Serialize, Deserialize)]
pub struct Binding {
    pub resource: String,
    pub metadata: AuthorizationMetadata,
    pub client_id: String,
    pub client_secret: Option<String>,
    pub redirect_uri: String,
}
