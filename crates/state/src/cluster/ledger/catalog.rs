use super::{
    McpChange, McpOAuthGrantWire, McpServerWire, ModelWire, ProviderSecretWire, ProviderWire,
};
use crate::{
    Error, Result,
    catalog::provider_origin,
    store::{
        DbTx,
        mcp::{config, oauth},
    },
};
use mygo_types::id::{self, McpServerId};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;

pub(crate) fn random_ref() -> Result<String> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes)?;
    Ok(mygo_base::hex_encode(&bytes))
}

pub(crate) fn valid_ref(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|c| matches!(c,b'0'..=b'9'|b'a'..=b'f'))
}

fn observe(tx: &mut DbTx<'_>, ts: &str) -> Result<()> {
    if ts.is_empty() {
        return Err(Error::bad("missing configuration clock"));
    }
    tx.observe_hlc(ts)
}

// Compare canonical synchronized fields only. A full HLC collision is exceptional.
fn wins<T: Serialize + PartialEq, K: Ord>(a: &T, b: &T, ka: K, kb: K) -> Result<bool> {
    if ka != kb || a == b {
        return Ok(ka > kb);
    }
    let digest = |v: &T| {
        serde_json::to_vec(v)
            .map(|raw| *blake3::hash(&raw).as_bytes())
            .map_err(|_| Error::internal("cannot encode configuration"))
    };
    Ok(digest(a)? > digest(b)?)
}

pub(crate) fn merge_public_provider(tx: &mut DbTx<'_>, w: &ProviderWire) -> Result<()> {
    provider_origin(&w.base_url)?;
    if w.name.trim().is_empty()
        || !valid_ref(&w.endpoint_ref)
        || w.archived_at.is_some_and(|n| n < 0)
    {
        return Err(Error::bad("invalid provider configuration"));
    }
    observe(tx, &w.hlc_ts)?;
    id::observe_id(w.id);
    let old = tx
        .prepare_cached("SELECT id,name,base_url,endpoint_ref,protocol,archived_at,hlc_ts FROM llm_providers WHERE id=?")?
        .query_row([w.id], |r| {
            from_row_fields!(
                r,
                ProviderWire {
                    id,
                    name,
                    base_url,
                    endpoint_ref,
                    protocol,
                    archived_at,
                    hlc_ts
                }
            )
        })
        .optional()?;
    if let Some(p) = old
        && !wins(w, &p, &w.hlc_ts, &p.hlc_ts)?
    {
        return Ok(());
    }
    w.write(tx)
}

impl ProviderWire {
    pub(crate) fn write(&self, conn: &Connection) -> Result<()> {
        let origin = provider_origin(&self.base_url)?;
        conn.prepare_cached("INSERT INTO llm_providers(id,name,base_url,origin,endpoint_ref,protocol,archived_at,hlc_ts)
             VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET name=excluded.name,
             base_url=excluded.base_url,origin=excluded.origin,endpoint_ref=excluded.endpoint_ref,
             protocol=excluded.protocol,archived_at=excluded.archived_at,hlc_ts=excluded.hlc_ts")?.execute(params![
            self.id,
            self.name,
            self.base_url,
            origin,
            self.endpoint_ref,
            self.protocol,
            self.archived_at,
            self.hlc_ts
        ])?;
        Ok(())
    }
}

pub(crate) fn merge_provider_secret(tx: &mut DbTx<'_>, w: &ProviderSecretWire) -> Result<()> {
    if provider_origin(&w.origin)? != w.origin
        || !valid_ref(&w.endpoint_ref)
        || w.api_key.as_deref() == Some("")
    {
        return Err(Error::bad("invalid provider secret"));
    }
    observe(tx, &w.hlc_ts)?;
    id::observe_id(w.provider_id);
    let old = tx
        .prepare_cached("SELECT provider_id,origin,endpoint_ref,api_key,hlc_ts FROM llm_provider_secrets WHERE provider_id=?")?
        .query_row([w.provider_id], |r| {
            from_row_fields!(
                r,
                ProviderSecretWire {
                    provider_id,
                    origin,
                    endpoint_ref,
                    api_key,
                    hlc_ts
                }
            )
        })
        .optional()?;
    if let Some(p) = old
        && !wins(w, &p, &w.hlc_ts, &p.hlc_ts)?
    {
        return Ok(());
    }
    w.write(tx)
}

impl ProviderSecretWire {
    pub(crate) fn write(&self, conn: &Connection) -> Result<()> {
        conn.prepare_cached(
            "INSERT INTO llm_provider_secrets(provider_id,origin,endpoint_ref,api_key,hlc_ts)
             VALUES(?,?,?,?,?) ON CONFLICT(provider_id) DO UPDATE SET origin=excluded.origin,
             endpoint_ref=excluded.endpoint_ref,api_key=excluded.api_key,hlc_ts=excluded.hlc_ts",
        )?
        .execute(params![
            self.provider_id,
            self.origin,
            self.endpoint_ref,
            self.api_key,
            self.hlc_ts
        ])?;
        Ok(())
    }
}

impl ModelWire {
    pub(crate) fn write(&self, conn: &Connection) -> Result<()> {
        conn.prepare_cached("INSERT INTO llm_models(id,provider_id,model_key,context_window_tokens,
            max_output_tokens,input_modalities,reasoning_efforts,cache_ttls,pricing,archived_at,hlc_ts)
            VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET
            provider_id=excluded.provider_id, model_key=excluded.model_key,
            context_window_tokens=excluded.context_window_tokens,max_output_tokens=excluded.max_output_tokens,
            input_modalities=excluded.input_modalities,reasoning_efforts=excluded.reasoning_efforts,
            cache_ttls=excluded.cache_ttls,pricing=excluded.pricing,archived_at=excluded.archived_at,hlc_ts=excluded.hlc_ts")?.execute(params![
            self.id,
            self.provider_id,
            self.model_key,
            self.context_window_tokens,
            self.max_output_tokens,
            self.input_modalities,
            self.reasoning_efforts,
            self.cache_ttls,
            self.pricing,
            self.archived_at,
            self.hlc_ts
        ])?;
        Ok(())
    }
}

pub(crate) fn merge_model_wire(tx: &mut DbTx<'_>, w: &ModelWire) -> Result<()> {
    if w.archived_at.is_some_and(|n| n < 0) {
        return Err(Error::bad("invalid archive timestamp"));
    }
    observe(tx, &w.hlc_ts)?;
    id::observe_id(w.id);
    id::observe_id(w.provider_id);
    let old = tx
        .prepare_cached("SELECT id,provider_id,model_key,context_window_tokens,max_output_tokens,
        input_modalities,reasoning_efforts,cache_ttls,pricing,archived_at,hlc_ts FROM llm_models WHERE id=?")?
        .query_row([w.id], |r| {
            from_row_fields!(
                r,
                ModelWire {
                    id,
                    provider_id,
                    model_key,
                    context_window_tokens,
                    max_output_tokens,
                    input_modalities,
                    reasoning_efforts,
                    cache_ttls,
                    pricing,
                    archived_at,
                    hlc_ts
                }
            )
        })
        .optional()?;
    // Signed receipts can arrive before the catalog, including an offline first run.
    // The identity lock applies to local edits only.
    if let Some(m) = old
        && !wins(w, &m, &w.hlc_ts, &m.hlc_ts)?
    {
        return Ok(());
    }
    w.write(tx)
}

pub(crate) fn auth_config_fingerprint(transport: &str, config: &str, headers: &str) -> String {
    let mut hash = blake3::Hasher::new_derive_key("MyGo MCP authorization binding v1");
    for part in [transport, config, headers] {
        hash.update(&(part.len() as u64).to_le_bytes());
        hash.update(part.as_bytes());
    }
    hash.finalize().to_hex().to_string()
}

impl McpServerWire {
    fn tombstone(id: McpServerId, hlc_ts: String) -> Self {
        Self {
            id,
            hlc_ts,
            name: String::new(),
            description: String::new(),
            enabled: false,
            transport: "streamable-http".into(),
            allowed_tools: None,
            config_json: "{}".into(),
            headers_json: "{}".into(),
            timeout_ms: 1,
            auth_ref: String::new(),
            oauth: None,
            deleted: true,
        }
    }

    pub(crate) fn write(&self, conn: &Connection, shared: bool, bump: bool) -> Result<()> {
        conn.prepare_cached("INSERT INTO mcp_servers(id,name,description,enabled,shared,transport,allowed_tools,
            config_json,headers_json,timeout_ms,auth_ref,hlc_ts,deleted,revision)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,1) ON CONFLICT(id) DO UPDATE SET
            name=excluded.name,description=excluded.description,enabled=excluded.enabled,
            shared=excluded.shared,transport=excluded.transport,allowed_tools=excluded.allowed_tools,
            config_json=excluded.config_json,headers_json=excluded.headers_json,timeout_ms=excluded.timeout_ms,
            auth_ref=excluded.auth_ref,hlc_ts=excluded.hlc_ts,deleted=excluded.deleted,
            revision=mcp_servers.revision+?14")?.execute(params![
            self.id,
            self.name,
            self.description,
            self.enabled,
            shared,
            self.transport,
            self.allowed_tools,
            self.config_json,
            self.headers_json,
            self.timeout_ms,
            self.auth_ref,
            self.hlc_ts,
            self.deleted,
            bump
        ])?;
        Ok(())
    }

    fn same_auth(&self, other: &Self) -> bool {
        self.auth_ref == other.auth_ref
            && self.transport == other.transport
            && self.config_json == other.config_json
            && self.headers_json == other.headers_json
    }
}

pub(crate) fn tombstone_shared_mcp(tx: &mut DbTx<'_>, id: McpServerId, ts: String) -> Result<()> {
    McpServerWire::tombstone(id, ts).write(tx, true, true)?;
    oauth::clear(tx, id)?;
    tx.stage_catalog();
    Ok(())
}

fn read_mcp(conn: &Connection, id: McpServerId) -> Result<Option<(McpServerWire, bool)>> {
    Ok(conn
        .prepare_cached("SELECT m.id,m.name,m.description,m.enabled,m.transport,m.allowed_tools,
        m.config_json,m.headers_json,m.timeout_ms,m.auth_ref,m.hlc_ts,m.deleted,m.shared,
        o.generation,o.hlc_ts,o.auth_ref,o.revoked,o.auth_fingerprint,o.binding,o.credentials,o.rejected
        FROM mcp_servers m LEFT JOIN mcp_oauth o ON o.server_id=m.id WHERE m.id=?")?
        .query_row([id], |r| {
            let oauth = match r.get(13)? {
                None => None,
                Some(generation) => Some(McpOAuthGrantWire {
                    generation,
                    hlc_ts: r.get(14)?,
                    auth_ref: r.get(15)?,
                    revoked: r.get(16)?,
                    auth_fingerprint: r.get(17)?,
                    binding: r.get(18)?,
                    credentials: r.get(19)?,
                    rejected: r.get(20)?,
                }),
            };
            Ok((
                McpServerWire {
                    id: r.get(0)?,
                    name: r.get(1)?,
                    description: r.get(2)?,
                    enabled: r.get(3)?,
                    transport: r.get(4)?,
                    allowed_tools: r.get(5)?,
                    config_json: r.get(6)?,
                    headers_json: r.get(7)?,
                    timeout_ms: r.get(8)?,
                    auth_ref: r.get(9)?,
                    hlc_ts: r.get(10)?,
                    deleted: r.get(11)?,
                    oauth,
                },
                r.get(12)?,
            ))
        })
        .optional()?)
}

pub(crate) fn load_mcp_wire(conn: &Connection, id: McpServerId) -> Result<Option<McpServerWire>> {
    Ok(read_mcp(conn, id)?.and_then(|(row, shared)| shared.then_some(row)))
}

impl McpOAuthGrantWire {
    pub(crate) fn write(&self, conn: &Connection, id: McpServerId) -> Result<()> {
        conn.prepare_cached("INSERT INTO mcp_oauth(server_id,generation,hlc_ts,auth_ref,auth_fingerprint,binding,credentials,rejected,revoked)
            VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(server_id) DO UPDATE SET generation=excluded.generation,
            hlc_ts=excluded.hlc_ts,auth_ref=excluded.auth_ref,auth_fingerprint=excluded.auth_fingerprint,
            binding=excluded.binding,credentials=excluded.credentials,rejected=excluded.rejected,
            revoked=excluded.revoked,pending_refresh=CASE WHEN generation=excluded.generation AND credentials=excluded.credentials
            AND binding=excluded.binding THEN pending_refresh END")?.execute(params![
            id,
            self.generation,
            self.hlc_ts,
            self.auth_ref,
            self.auth_fingerprint,
            self.binding,
            self.credentials,
            self.rejected,
            self.revoked
        ])?;
        Ok(())
    }
    // A 401 is evidence about this exact token, not a newer credential.
    // Combine it only for equal grant versions. It must never break a tie
    // between two different credentials or outrank a successful rotation.
    fn supersedes(&self, previous: &Self) -> Result<bool> {
        if self.order() != previous.order() {
            return Ok(self.order() > previous.order());
        }
        let value = self.credential_value();
        let old = previous.credential_value();
        if value == old {
            return Ok(self.rejected && !previous.rejected);
        }
        wins(&value, &old, (), ())
    }

    fn credential_value(&self) -> (&str, &str, Option<&str>, Option<&str>) {
        (
            &self.auth_ref,
            &self.auth_fingerprint,
            self.binding.as_deref(),
            self.credentials.as_deref(),
        )
    }

    fn order(&self) -> (&str, bool, &str) {
        (&self.generation, self.revoked, &self.hlc_ts)
    }
}

pub(crate) fn merge_mcp_server_wire(
    tx: &mut DbTx<'_>,
    mut w: McpServerWire,
) -> Result<(bool, Option<McpChange>)> {
    let id = w.id;
    if w.deleted {
        if w != McpServerWire::tombstone(id, w.hlc_ts.clone()) {
            return Err(Error::bad("invalid MCP tombstone"));
        }
    } else {
        config::validate_wire(&mut w)?;
    }
    let grant = w.oauth.take();
    if let Some(g) = &grant {
        observe(tx, &g.generation)?;
        observe(tx, &g.hlc_ts)?;
    }
    observe(tx, &w.hlc_ts)?;
    id::observe_id(id);

    let mut old = match read_mcp(tx, id)? {
        Some((_, false)) => return Ok((false, None)),
        Some((row, true)) => Some(row),
        None => None,
    };
    let local_grant = old.as_mut().and_then(|m| m.oauth.take());
    let take = match &old {
        None => true,
        Some(m) => wins(&w, m, (w.deleted, &w.hlc_ts), (m.deleted, &m.hlc_ts))?,
    };
    let same_auth = old.as_ref().is_some_and(|m| w.same_auth(m));
    let reset = take && !same_auth;
    let mut cancel_login = reset;
    let mut evict_pool = reset;
    if take && let Some(m) = &old {
        cancel_login |= m.enabled && !w.enabled;
        evict_pool |= m.enabled != w.enabled
            || m.allowed_tools != w.allowed_tools
            || m.timeout_ms != w.timeout_ms;
    }
    if reset {
        oauth::clear(tx, id)?;
    }
    let mut changed = take;
    // The incoming grant was validated against its own configuration. It may
    // also win under a newer local description with exactly the same binding.
    if (take || same_auth)
        && let Some(g) = grant
    {
        let current = local_grant.filter(|_| same_auth);
        let take_grant = match &current {
            None => true,
            Some(prev) => g.supersedes(prev)?,
        };
        if take_grant {
            let binding_changed = current.as_ref().is_none_or(|prev| {
                prev.generation != g.generation
                    || prev.revoked != g.revoked
                    || prev.binding != g.binding
            });
            cancel_login |= binding_changed
                || current.as_ref().is_some_and(|prev| {
                    prev.credentials != g.credentials || prev.rejected != g.rejected
                });
            evict_pool |= binding_changed;
            g.write(tx, id)?;
            changed = true;
        }
    }
    if take {
        w.write(tx, true, evict_pool)?;
    } else if evict_pool {
        tx.execute(
            "UPDATE mcp_servers SET revision=revision+1 WHERE id=?",
            [id],
        )?;
    }
    if cancel_login && !reset {
        oauth::clear_login(tx, id)?;
    }
    Ok((
        changed,
        (cancel_login || evict_pool).then_some(McpChange {
            id,
            cancel_login,
            evict_pool,
        }),
    ))
}
