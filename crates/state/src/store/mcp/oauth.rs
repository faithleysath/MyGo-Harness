mod account;
mod coord;
mod login;
use crate::{Error, Result, store::Db};
pub use account::{Account, Authorization, RefreshSave, RefreshSnapshot, needs_refresh};
pub use coord::{Precheck, ReconciledOAuth, RefreshCoordination, RefreshPlan};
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
    #[serde(default)]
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

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct PendingRefreshState {
    pub coordinator: String,
    pub fp: String,
}

impl PendingRefreshState {
    fn clear_if_current(
        &self,
        conn: &rusqlite::Connection,
        id: McpServerId,
        generation: &str,
    ) -> Result<()> {
        conn.execute("UPDATE mcp_oauth SET pending_refresh=NULL WHERE server_id=?1 AND generation=?2
             AND json_extract(pending_refresh,'$.coordinator')=?3 AND json_extract(pending_refresh,'$.fp')=?4", params![id, generation, self.coordinator, self.fp])?;
        Ok(())
    }
}

// Credentials are always serialized from the same typed representation.
fn credentials_fingerprint(raw: &str) -> String {
    blake3::hash(raw.as_bytes()).to_hex().to_string()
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
    tx.execute("UPDATE mcp_oauth SET revoked=1,credentials=NULL,binding=NULL,pending_refresh=NULL,rejected=0,hlc_ts=? WHERE server_id=?", (ts, id))?;
    stage(tx, id)
}

pub(crate) fn validate_grant(
    g: &mut crate::cluster::ledger::McpOAuthGrantWire,
    config: &Config,
    endpoint: &str,
) -> Result<()> {
    let invalid = || Error::bad("invalid replicated OAuth grant");
    if g.revoked {
        return if g.binding.is_none()
            && g.credentials.is_none()
            && !g.rejected
            && g.generation < g.hlc_ts
        {
            Ok(())
        } else {
            Err(invalid())
        };
    }
    let binding: Binding =
        decode(g.binding.as_deref().ok_or_else(invalid)?).map_err(|_| invalid())?;
    let creds: StoredCredentials =
        decode(g.credentials.as_deref().ok_or_else(invalid)?).map_err(|_| invalid())?;
    let token = creds.token_response.as_ref().ok_or_else(invalid)?;
    let meta = &binding.metadata;
    let mut base = parse(endpoint)?;
    base.set_query(None);
    let resource = parse(&binding.resource)?;
    validate_endpoint(&resource)?;
    let redirect = parse(&binding.redirect_uri)?;
    validate_endpoint(&redirect)?;
    if !is_resource_id_valid(&base, &resource)
        || redirect.query().is_some()
        || config
            .redirect_uri
            .as_deref()
            .is_some_and(|u| Url::parse(u).ok().as_ref() != Some(&redirect))
        || config.client_id.as_ref().is_some_and(|id| {
            id != &binding.client_id || config.client_secret != binding.client_secret
        })
        || binding.client_id.trim().is_empty()
        || creds.client_id != binding.client_id
        || meta.issuer.is_none()
        || creds.issuer != meta.issuer
        || token.access_token.is_empty()
        || !token.token_type.eq_ignore_ascii_case("bearer")
        || (g.rejected && token.refresh_token.is_none())
    {
        return Err(invalid());
    }
    for raw in [
        meta.issuer.as_deref(),
        Some(&meta.authorization_endpoint),
        Some(&meta.token_endpoint),
        meta.registration_endpoint.as_deref(),
    ]
    .into_iter()
    .flatten()
    {
        let url = parse(raw)?;
        validate_endpoint(&url)?;
        if base.scheme() == "https" && url.scheme() != "https" {
            return Err(invalid());
        }
    }
    g.binding = Some(encode(&binding)?);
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

// A grant comparison for a short one-hop detach reservation. Configuration
// edits unrelated to the authorization do not invalidate the reservation.
pub struct GrantCopy {
    pub stamp: [u8; 32],
    mgen: i64,
    expires: std::time::Instant,
}

impl GrantCopy {
    pub(crate) fn check(
        grant: &crate::cluster::ledger::McpOAuthGrantWire,
        conn: &rusqlite::Connection,
        id: McpServerId,
        approval: Option<&Self>,
    ) -> Result<()> {
        if grant.revoked || !published(conn, id)? {
            return Ok(());
        }
        if let Some(copy) = approval
            && std::time::Instant::now() < copy.expires
            && grant_stamp(grant)? == copy.stamp
        {
            return crate::cluster::identity::assert_membership_gen(conn, copy.mgen);
        }
        Err(Error::conflict(
            "OAuth authorization changed; sync and retry detaching",
        ))
    }
}

fn published(conn: &rusqlite::Connection, id: McpServerId) -> Result<bool> {
    Ok(conn.prepare_cached("SELECT 1 FROM sync_digests WHERE scope='secrets' AND item_key=json_array('mcp_servers',?)")?.exists([id])?)
}

fn grant_stamp(grant: &crate::cluster::ledger::McpOAuthGrantWire) -> Result<[u8; 32]> {
    Ok(*blake3::hash(encode(grant)?.as_bytes()).as_bytes())
}

impl Db {
    pub async fn mcp_grant_copy(&self, id: McpServerId, mgen: i64) -> Result<Option<GrantCopy>> {
        self.call(move |s| {
            crate::cluster::identity::assert_membership_gen(&s.conn, mgen)?;
            if !published(&s.conn, id)? {
                return Ok(None);
            }
            let Some(grant) = crate::cluster::ledger::load_mcp_wire(&s.conn, id)?
                .and_then(|m| m.oauth)
                .filter(|g| !g.revoked)
            else {
                return Ok(None);
            };
            let _guard = guard_grant_copy(&s.conn, &mut s.runtime.mcp, id)?;
            Ok(Some(GrantCopy {
                stamp: grant_stamp(&grant)?,
                mgen,
                expires: std::time::Instant::now() + Duration::from_secs(3),
            }))
        })
        .await
    }
}

pub(crate) fn reserve_grant(
    conn: &rusqlite::Connection,
    mcp: &mut super::Connections,
    id: McpServerId,
    stamp: [u8; 32],
) -> Result<Option<tokio::sync::OwnedMutexGuard<()>>> {
    if !published(conn, id)? {
        return Ok(None);
    }
    let grant = crate::cluster::ledger::load_mcp_wire(conn, id)?
        .and_then(|m| m.oauth)
        .ok_or_else(|| Error::conflict("OAuth authorization not synchronized"))?;
    if grant_stamp(&grant)? != stamp {
        return Err(Error::conflict("OAuth authorization not synchronized"));
    }
    guard_grant_copy(conn, mcp, id)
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
    if pending_raw.is_some() {
        return Err(Error::conflict(
            "OAuth refresh is awaiting confirmation; sync or sign in again before detaching",
        ));
    }
    mcp.refresh_gate(&generation)
        .try_lock_owned()
        .map(Some)
        .map_err(|_| Error::conflict("OAuth refresh in progress; retry detaching later"))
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
