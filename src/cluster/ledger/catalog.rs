use super::{
    ExtKvWire, ExtensionFileWire, ExtensionWire, McpChange, McpOAuthGrantWire, McpServerWire,
    ModelWire, ProviderWire, lww_take, lww_take_pair,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use crate::{
    Error, Result, blobs,
    extensions::registry,
    id::{self, McpServerId, ModelId, ProviderId},
    store::DbTx,
};

pub(crate) fn auth_config_fingerprint(transport: &str, config_json: &str) -> String {
    let val = serde_json::from_str::<Value>(config_json).unwrap_or(Value::Null);
    let url = val.get("url").and_then(Value::as_str).unwrap_or("");
    let oauth = val.get("oauth").cloned().unwrap_or(Value::Null);
    let canonical = json!({
        "transport": transport,
        "url": url,
        "oauth": oauth,
    });
    let bytes = serde_json::to_vec(&canonical).unwrap_or_default();
    blake3::hash(&bytes).to_hex().to_string()
}

fn canonical_json_object(raw: &str) -> (serde_json::Map<String, Value>, String) {
    let map = serde_json::from_str::<Value>(raw)
        .ok()
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    let encoded =
        serde_json::to_string(&Value::Object(map.clone())).unwrap_or_else(|_| "{}".into());
    (map, encoded)
}

fn upsert_tombstoned_mcp(conn: &Connection, id: McpServerId) -> Result<()> {
    conn.prepare_cached(
        "INSERT INTO mcp_servers(
            id, name, name_ts, description, description_ts, enabled, enabled_ts,
            shared, transport, allowed_tools, allowed_tools_ts, config_json, headers_json,
            timeout_ms, timeout_ts, revision, headers_epoch_ts, headers_ts,
            auth_config_ts, oauth_epoch_ts, oauth_ts, deleted
         ) VALUES(?1,'','','','',0,'',1,'streamable-http',NULL,'','{}','{}',1,'',1,'','','','','',1)
         ON CONFLICT(id) DO UPDATE SET
            deleted=1, name='', name_ts='', description='', description_ts='',
            enabled=0, enabled_ts='', transport='streamable-http', config_json='{}', headers_json='{}',
            revision=mcp_servers.revision+1, headers_epoch_ts='', headers_ts='',
            auth_config_ts='', oauth_epoch_ts='', allowed_tools=NULL,
            allowed_tools_ts='', timeout_ms=1, timeout_ts='', oauth_ts=''",
    )?
    .execute(params![id])?;
    conn.prepare_cached("DELETE FROM mcp_oauth WHERE server_id=?")?
        .execute([id])?;
    Ok(())
}

pub fn tombstone_shared_mcp(tx: &mut DbTx<'_>, id: McpServerId) -> Result<bool> {
    let Some((shared, deleted)) = tx
        .prepare_cached("SELECT shared, deleted FROM mcp_servers WHERE id=?")?
        .query_row([id], |r| Ok((r.get::<_, bool>(0)?, r.get::<_, bool>(1)?)))
        .optional()?
    else {
        return Ok(false);
    };
    if !shared {
        let changed = tx
            .prepare_cached("DELETE FROM mcp_servers WHERE id=? AND shared=0")?
            .execute([id])?;
        tx.prepare_cached("DELETE FROM mcp_oauth WHERE server_id=?")?
            .execute([id])?;
        return Ok(changed > 0);
    }
    if deleted {
        return Ok(false);
    }
    upsert_tombstoned_mcp(tx, id)?;
    tx.record(crate::cluster::ops::Record::Mcp, &[id.as_str()])?;
    tx.stage_catalog();
    Ok(true)
}

const MCP_WIRE_COLUMNS: &str = "m.id, m.name, m.name_ts, m.description, m.description_ts,
                m.enabled, m.enabled_ts, m.transport, m.allowed_tools, m.allowed_tools_ts,
                m.config_json, m.headers_json, m.timeout_ms, m.timeout_ts, m.headers_epoch_ts, m.headers_ts,
                m.auth_config_ts, m.oauth_epoch_ts, m.oauth_ts, m.deleted,
                o.generation, o.auth_config_ts, o.auth_fingerprint, o.binding, o.credentials, o.rejected";

fn mcp_wire_from_row_ex(
    r: &rusqlite::Row<'_>,
    include_pending_oauth: bool,
) -> rusqlite::Result<McpServerWire> {
    let deleted: bool = r.get(19)?;
    let oauth_gen: Option<String> = r.get(20)?;
    let credentials: Option<String> = r.get(24)?;
    let rejected: Option<bool> = r.get(25)?;
    let oauth = if (!deleted || include_pending_oauth)
        && let Some(generation) = oauth_gen
        && (include_pending_oauth || credentials.is_some() || rejected == Some(true))
    {
        Some(McpOAuthGrantWire {
            generation,
            auth_config_ts: r.get::<_, Option<String>>(21)?.unwrap_or_default(),
            auth_fingerprint: r.get::<_, Option<String>>(22)?.unwrap_or_default(),
            binding: r.get(23)?,
            credentials,
            rejected: rejected.unwrap_or(false),
        })
    } else {
        None
    };
    Ok(McpServerWire {
        id: r.get(0)?,
        name: r.get(1)?,
        name_ts: r.get(2)?,
        description: r.get(3)?,
        description_ts: r.get(4)?,
        enabled: r.get(5)?,
        enabled_ts: r.get(6)?,
        transport: r.get(7)?,
        allowed_tools: r.get(8)?,
        allowed_tools_ts: r.get(9)?,
        config_json: r.get(10)?,
        headers_json: r.get(11)?,
        timeout_ms: r.get(12)?,
        timeout_ts: r.get(13)?,
        headers_epoch_ts: r.get(14)?,
        headers_ts: r.get(15)?,
        auth_config_ts: r.get(16)?,
        oauth_epoch_ts: r.get(17)?,
        oauth,
        oauth_ts: r.get(18)?,
        deleted,
    })
}

fn mcp_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<McpServerWire> {
    mcp_wire_from_row_ex(r, false)
}

pub fn load_mcp_wire(conn: &Connection, id: McpServerId) -> Result<Option<McpServerWire>> {
    let sql = format!(
        "SELECT {MCP_WIRE_COLUMNS} FROM mcp_servers m LEFT JOIN mcp_oauth o ON o.server_id = m.id WHERE m.id=?1 AND m.shared=1"
    );
    Ok(conn
        .prepare_cached(&sql)?
        .query_row([id], mcp_wire_from_row)
        .optional()?)
}

fn provider_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<ProviderWire> {
    from_row_fields!(
        r,
        ProviderWire {
            id,
            name,
            name_ts,
            base_url,
            api_key,
            endpoint_ts,
            protocol,
            protocol_ts,
            archived_at,
            archived_ts,
        }
    )
}

pub fn merge_provider_wire_with_secret_policy(
    tx: &mut DbTx<'_>,
    w: &ProviderWire,
    allow_endpoint_secrets: bool,
) -> Result<(bool, Option<ProviderId>)> {
    id::observe_id(w.id);
    observe_hlcs!(
        tx,
        &w.name_ts,
        &w.endpoint_ts,
        &w.protocol_ts,
        &w.archived_ts
    );
    let conn = tx.conn;

    let mut local = conn
        .prepare_cached(provider_wire_sql!(" FROM llm_providers WHERE id=?1"))?
        .query_row([w.id], provider_wire_from_row)
        .optional()?;
    let mut sanitized_new = w.clone();
    if !allow_endpoint_secrets {
        sanitized_new.api_key = None;
        // A redacted endpoint cannot claim the clock of a key this node has never received.
        sanitized_new.endpoint_ts.clear();
    }
    let merged = match local.as_mut() {
        None => &sanitized_new,
        Some(p) => {
            let mut changed = lww_take(&mut p.name, &mut p.name_ts, w.name.clone(), &w.name_ts);
            if allow_endpoint_secrets {
                changed |= lww_take_pair(
                    &mut p.base_url,
                    &mut p.api_key,
                    &mut p.endpoint_ts,
                    w.base_url.clone(),
                    w.api_key.clone(),
                    &w.endpoint_ts,
                );
            }
            changed |= lww_take(
                &mut p.protocol,
                &mut p.protocol_ts,
                w.protocol,
                &w.protocol_ts,
            );
            changed |= lww_take(
                &mut p.archived_at,
                &mut p.archived_ts,
                w.archived_at,
                &w.archived_ts,
            );
            if !changed {
                return Ok((false, None));
            }
            p
        }
    };

    conn.prepare_cached(
        "INSERT INTO llm_providers(id,name,name_ts,base_url,api_key,endpoint_ts,protocol,protocol_ts,archived_at,archived_ts)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
         ON CONFLICT(id) DO UPDATE SET
           name=excluded.name, name_ts=excluded.name_ts,
           base_url=excluded.base_url, api_key=excluded.api_key, endpoint_ts=excluded.endpoint_ts,
           protocol=excluded.protocol, protocol_ts=excluded.protocol_ts,
           archived_at=excluded.archived_at, archived_ts=excluded.archived_ts",
    )?
    .execute(params![
        merged.id, merged.name, merged.name_ts, merged.base_url, merged.api_key, merged.endpoint_ts,
        merged.protocol, merged.protocol_ts, merged.archived_at, merged.archived_ts
    ])?;
    Ok((true, Some(w.id)))
}

pub fn merge_model_wire(tx: &mut DbTx<'_>, w: &ModelWire) -> Result<(bool, Option<ModelId>)> {
    id::observe_id(w.id);
    id::observe_id(w.provider_id);
    observe_hlcs!(
        tx,
        &w.identity_ts,
        &w.context_window_ts,
        &w.max_output_ts,
        &w.input_modalities_ts,
        &w.reasoning_efforts_ts,
        &w.cache_ttls_ts,
        &w.pricing_ts,
        &w.archived_ts
    );
    let conn = tx.conn;
    let wire_cache_ttls =
        if serde_json::from_str::<Value>(&w.cache_ttls).is_ok_and(|v| v.is_array()) {
            w.cache_ttls.clone()
        } else {
            "[]".to_owned()
        };

    let mut local = conn
        .prepare_cached(model_wire_sql!(" FROM llm_models WHERE id=?1"))?
        .query_row([w.id], model_wire_from_row)
        .optional()?;
    let mut incoming;
    let merged = match local.as_mut() {
        None => {
            incoming = w.clone();
            incoming.cache_ttls = wire_cache_ttls;
            &incoming
        }
        Some(m) => {
            let mut changed = lww_take_pair(
                &mut m.provider_id,
                &mut m.model_key,
                &mut m.identity_ts,
                w.provider_id,
                w.model_key.clone(),
                &w.identity_ts,
            );
            changed |= lww_take(
                &mut m.context_window_tokens,
                &mut m.context_window_ts,
                w.context_window_tokens,
                &w.context_window_ts,
            );
            changed |= lww_take(
                &mut m.max_output_tokens,
                &mut m.max_output_ts,
                w.max_output_tokens,
                &w.max_output_ts,
            );
            changed |= lww_take(
                &mut m.input_modalities,
                &mut m.input_modalities_ts,
                w.input_modalities.clone(),
                &w.input_modalities_ts,
            );
            changed |= lww_take(
                &mut m.reasoning_efforts,
                &mut m.reasoning_efforts_ts,
                w.reasoning_efforts.clone(),
                &w.reasoning_efforts_ts,
            );
            changed |= lww_take(
                &mut m.cache_ttls,
                &mut m.cache_ttls_ts,
                wire_cache_ttls,
                &w.cache_ttls_ts,
            );
            changed |= lww_take(
                &mut m.pricing,
                &mut m.pricing_ts,
                w.pricing.clone(),
                &w.pricing_ts,
            );
            changed |= lww_take(
                &mut m.archived_at,
                &mut m.archived_ts,
                w.archived_at,
                &w.archived_ts,
            );
            if !changed {
                return Ok((false, None));
            }
            &*m
        }
    };

    conn.prepare_cached(
        "INSERT INTO llm_models(
            id, provider_id, model_key, identity_ts,
            context_window_tokens, context_window_ts, max_output_tokens, max_output_ts,
            input_modalities, input_modalities_ts, reasoning_efforts, reasoning_efforts_ts,
            cache_ttls, cache_ttls_ts, pricing, pricing_ts, archived_at, archived_ts
         ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
         ON CONFLICT(id) DO UPDATE SET
            provider_id=excluded.provider_id, model_key=excluded.model_key, identity_ts=excluded.identity_ts,
            context_window_tokens=excluded.context_window_tokens, context_window_ts=excluded.context_window_ts,
            max_output_tokens=excluded.max_output_tokens, max_output_ts=excluded.max_output_ts,
            input_modalities=excluded.input_modalities, input_modalities_ts=excluded.input_modalities_ts,
            reasoning_efforts=excluded.reasoning_efforts, reasoning_efforts_ts=excluded.reasoning_efforts_ts,
            cache_ttls=excluded.cache_ttls, cache_ttls_ts=excluded.cache_ttls_ts,
            pricing=excluded.pricing, pricing_ts=excluded.pricing_ts,
            archived_at=excluded.archived_at, archived_ts=excluded.archived_ts",
    )?
    .execute(params![
        w.id, merged.provider_id, merged.model_key, merged.identity_ts,
        merged.context_window_tokens, merged.context_window_ts,
        merged.max_output_tokens, merged.max_output_ts,
        merged.input_modalities, merged.input_modalities_ts,
        merged.reasoning_efforts, merged.reasoning_efforts_ts,
        merged.cache_ttls, merged.cache_ttls_ts,
        merged.pricing, merged.pricing_ts, merged.archived_at, merged.archived_ts
    ])?;
    Ok((true, Some(w.id)))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EpochLwwAction {
    KeepLocal,
    TakeIncoming,
    Reset,
}

fn resolve_epoch_lww(
    local_eligible: bool,
    incoming_eligible: bool,
    local_ts: &str,
    incoming_ts: &str,
    local_needs_reset: bool,
) -> EpochLwwAction {
    match (local_eligible, incoming_eligible) {
        (true, true) => {
            if incoming_ts > local_ts {
                EpochLwwAction::TakeIncoming
            } else {
                EpochLwwAction::KeepLocal
            }
        }
        (true, false) => EpochLwwAction::KeepLocal,
        (false, true) => EpochLwwAction::TakeIncoming,
        (false, false) => {
            if local_needs_reset {
                EpochLwwAction::Reset
            } else {
                EpochLwwAction::KeepLocal
            }
        }
    }
}

pub fn merge_mcp_server_wire(
    tx: &mut DbTx<'_>,
    w: &McpServerWire,
) -> Result<(bool, Option<McpChange>)> {
    id::observe_id(w.id);
    tx.savepoint("merge_mcp_server", |tx| {
        observe_hlcs!(
            tx, &w.name_ts, &w.description_ts, &w.enabled_ts, &w.allowed_tools_ts,
            &w.timeout_ts, &w.headers_epoch_ts, &w.headers_ts, &w.auth_config_ts,
            &w.oauth_epoch_ts, &w.oauth_ts
        );
        if let Some(ref g) = w.oauth {
            tx.observe_hlc(&g.auth_config_ts)?;
        }
        let conn = tx.conn;
        let sql = format!(
            "SELECT {MCP_WIRE_COLUMNS}, m.shared FROM mcp_servers m LEFT JOIN mcp_oauth o ON o.server_id = m.id WHERE m.id=?1"
        );
        let existing: Option<(McpServerWire, bool)> = conn
            .prepare_cached(&sql)?
            .query_row([w.id], |r| Ok((mcp_wire_from_row_ex(r, true)?, r.get::<_, bool>(26)?)))
            .optional()?;

        if existing.as_ref().is_some_and(|(r, shared)| r.deleted || !shared) {
            return Ok((false, None));
        }
        if w.deleted {
            upsert_tombstoned_mcp(conn, w.id)?;
            return Ok((true, Some(McpChange { id: w.id, cancel_login: true, evict_pool: true })));
        }

        let is_new = existing.is_none();
        let (w_core_map, w_core_json) = canonical_json_object(&w.config_json);
        let (w_hdr_map, w_hdr_json) = if w.transport == "stdio" {
            (serde_json::Map::new(), "{}".to_owned())
        } else {
            canonical_json_object(&w.headers_json)
        };
        let mut cur = match existing {
            Some((cur, _)) => cur,
            None => {
                let mut init = w.clone();
                init.config_json = w_core_json.clone();
                init.headers_json = "{}".to_owned();
                init.headers_epoch_ts.clear();
                init.headers_ts.clear();
                init.oauth_epoch_ts.clear();
                init.oauth_ts.clear();
                init.oauth = None;
                init
            }
        };
        let (
            mut headers_map, scalar_changed, enabled_changed,
            allowed_tools_changed, timeout_changed, auth_changed,
        ) = if is_new {
            (serde_json::Map::new(), true, false, false, false, false)
        } else {
            let name_changed = lww_take(&mut cur.name, &mut cur.name_ts, w.name.clone(), &w.name_ts);
            let desc_changed = lww_take(&mut cur.description, &mut cur.description_ts, w.description.clone(), &w.description_ts);
            let enabled_changed = lww_take(&mut cur.enabled, &mut cur.enabled_ts, w.enabled, &w.enabled_ts);
            let allowed_tools_changed = lww_take(&mut cur.allowed_tools, &mut cur.allowed_tools_ts, w.allowed_tools.clone(), &w.allowed_tools_ts);
            let timeout_changed = lww_take(&mut cur.timeout_ms, &mut cur.timeout_ts, w.timeout_ms, &w.timeout_ts);
            let (cur_core_map, _) = canonical_json_object(&cur.config_json);
            let (headers_map, _) = if cur.transport == "stdio" {
                (serde_json::Map::new(), "{}".to_owned())
            } else {
                canonical_json_object(&cur.headers_json)
            };
            let mut auth_changed = false;
            let mut auth_meta_changed = false;
            if w.auth_config_ts > cur.auth_config_ts {
                auth_changed = cur.transport != w.transport || cur_core_map != w_core_map;
                cur.transport = w.transport.clone();
                cur.config_json = w_core_json;
                cur.auth_config_ts = w.auth_config_ts.clone();
                auth_meta_changed = true;
            }
            let scalar_changed = name_changed
                || desc_changed
                || enabled_changed
                || allowed_tools_changed
                || timeout_changed
                || auth_meta_changed;
            (headers_map, scalar_changed, enabled_changed, allowed_tools_changed, timeout_changed, auth_changed)
        };

        let local_hdr_eligible = !is_new && cur.transport != "stdio" && cur.headers_epoch_ts == cur.auth_config_ts;
        let incoming_hdr_eligible = cur.transport != "stdio" && w.transport == cur.transport && w.headers_epoch_ts == cur.auth_config_ts;
        let hdr_needs_reset = is_new || !headers_map.is_empty() || cur.headers_epoch_ts != cur.auth_config_ts || cur.headers_ts != cur.auth_config_ts;
        let (mut headers_changed, mut headers_meta_changed) = (false, false);
        match resolve_epoch_lww(local_hdr_eligible, incoming_hdr_eligible, &cur.headers_ts, &w.headers_ts, hdr_needs_reset) {
            EpochLwwAction::KeepLocal => {}
            EpochLwwAction::TakeIncoming => {
                headers_changed = headers_map != w_hdr_map;
                cur.headers_json = w_hdr_json;
                cur.headers_epoch_ts = cur.auth_config_ts.clone();
                cur.headers_ts = w.headers_ts.clone();
                headers_meta_changed = true;
            }
            EpochLwwAction::Reset => {
                headers_changed = !headers_map.is_empty();
                headers_map.clear();
                cur.headers_json = "{}".to_owned();
                cur.headers_epoch_ts = cur.auth_config_ts.clone();
                cur.headers_ts = cur.auth_config_ts.clone();
                headers_meta_changed = true;
            }
        }

        let winning_fp = auth_config_fingerprint(&cur.transport, &cur.config_json);
        let grant_matches = |g: &McpOAuthGrantWire| g.auth_config_ts == cur.auth_config_ts && g.auth_fingerprint == winning_fp;
        let local_oauth_eligible = !is_new && cur.oauth_epoch_ts == cur.auth_config_ts && cur.oauth.as_ref().is_none_or(grant_matches);
        let incoming_oauth_eligible = w.oauth_epoch_ts == cur.auth_config_ts && w.oauth.as_ref().is_none_or(grant_matches);
        let oauth_needs_reset = is_new || cur.oauth.is_some() || cur.oauth_epoch_ts != cur.auth_config_ts || cur.oauth_ts != cur.auth_config_ts;

        let (mut oauth_changed, mut oauth_binding_changed) = (false, false);
        let next_grant: Option<Option<&McpOAuthGrantWire>> = match resolve_epoch_lww(
            local_oauth_eligible, incoming_oauth_eligible, &cur.oauth_ts, &w.oauth_ts, oauth_needs_reset,
        ) {
            EpochLwwAction::KeepLocal => None,
            EpochLwwAction::TakeIncoming => {
                cur.oauth_ts = w.oauth_ts.clone();
                cur.oauth_epoch_ts = cur.auth_config_ts.clone();
                oauth_changed = true;
                if local_oauth_eligible {
                    let same_binding = match (&cur.oauth, &w.oauth) {
                        (None, None) => true,
                        (Some(l), Some(r)) => {
                            l.generation == r.generation
                                && l.binding == r.binding
                                && l.auth_config_ts == r.auth_config_ts
                                && l.auth_fingerprint == r.auth_fingerprint
                        }
                        _ => false,
                    };
                    let same_cred = match (&cur.oauth, &w.oauth) {
                        (None, None) => true,
                        (Some(l), Some(r)) => same_binding && l.credentials == r.credentials && l.rejected == r.rejected,
                        _ => false,
                    };
                    if same_cred {
                        None
                    } else {
                        oauth_binding_changed = !same_binding;
                        Some(w.oauth.as_ref())
                    }
                } else {
                    oauth_binding_changed = !is_new;
                    Some(w.oauth.as_ref())
                }
            }
            EpochLwwAction::Reset => {
                cur.oauth_ts = cur.auth_config_ts.clone();
                cur.oauth_epoch_ts = cur.auth_config_ts.clone();
                oauth_changed = true;
                oauth_binding_changed = !is_new && cur.oauth.is_some();
                if is_new { None } else { Some(None) }
            }
        };

        if !is_new && !scalar_changed && !headers_meta_changed && !oauth_changed {
            return Ok((false, None));
        }

        let evict_pool = is_new || enabled_changed || allowed_tools_changed || timeout_changed || auth_changed || headers_changed || oauth_binding_changed;
        let cancel_login = !is_new && ((enabled_changed && !cur.enabled) || auth_changed || oauth_binding_changed);

        conn.prepare_cached(
            "INSERT INTO mcp_servers(
                id, name, name_ts, description, description_ts, enabled, enabled_ts,
                shared, transport, allowed_tools, allowed_tools_ts, config_json, headers_json,
                timeout_ms, timeout_ts, revision, headers_epoch_ts, headers_ts,
                auth_config_ts, oauth_epoch_ts, oauth_ts, deleted
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,1,?8,?9,?10,?11,?12,?13,?14,1,?15,?16,?17,?18,?19,0)
             ON CONFLICT(id) DO UPDATE SET
                name=excluded.name, name_ts=excluded.name_ts,
                description=excluded.description, description_ts=excluded.description_ts,
                enabled=excluded.enabled, enabled_ts=excluded.enabled_ts,
                transport=excluded.transport,
                allowed_tools=excluded.allowed_tools, allowed_tools_ts=excluded.allowed_tools_ts,
                config_json=excluded.config_json, headers_json=excluded.headers_json,
                timeout_ms=excluded.timeout_ms, timeout_ts=excluded.timeout_ts,
                revision=mcp_servers.revision+?20,
                headers_epoch_ts=excluded.headers_epoch_ts, headers_ts=excluded.headers_ts,
                auth_config_ts=excluded.auth_config_ts,
                oauth_epoch_ts=excluded.oauth_epoch_ts, oauth_ts=excluded.oauth_ts",
        )?
        .execute(params![
            w.id, cur.name, cur.name_ts, cur.description, cur.description_ts,
            cur.enabled, cur.enabled_ts, cur.transport, cur.allowed_tools, cur.allowed_tools_ts,
            cur.config_json, cur.headers_json, cur.timeout_ms, cur.timeout_ts,
            cur.headers_epoch_ts, cur.headers_ts, cur.auth_config_ts,
            cur.oauth_epoch_ts, cur.oauth_ts, i64::from(evict_pool)
        ])?;

        match next_grant {
            Some(Some(g)) => {
                conn.prepare_cached(
                    "INSERT INTO mcp_oauth(server_id, generation, auth_config_ts, auth_fingerprint, binding, pending, credentials, pending_refresh, rejected)
                     VALUES(?1, ?2, ?3, ?4, ?5, NULL, ?6, NULL, ?7)
                     ON CONFLICT(server_id) DO UPDATE SET
                       generation=excluded.generation, auth_config_ts=excluded.auth_config_ts,
                       auth_fingerprint=excluded.auth_fingerprint, binding=excluded.binding,
                       pending=NULL, credentials=excluded.credentials,
                       pending_refresh=NULL, rejected=excluded.rejected",
                )?
                .execute(params![w.id, &g.generation, &g.auth_config_ts, &g.auth_fingerprint, &g.binding, &g.credentials, g.rejected])?;
            }
            Some(None) => {
                conn.prepare_cached("DELETE FROM mcp_oauth WHERE server_id=?")?.execute([w.id])?;
            }
            None => {}
        }

        let change = (cancel_login || evict_pool).then_some(McpChange { id: w.id, cancel_login, evict_pool });
        Ok((true, change))
    })
}

pub fn merge_extension_wire(tx: &mut DbTx<'_>, w: &ExtensionWire) -> Result<bool> {
    tx.observe_hlc(&w.hlc_ts)?;
    let conn = tx.conn;
    let existing: Option<(String, String)> = conn
        .prepare_cached("SELECT scope, hlc_ts FROM extensions WHERE id=?1")?
        .query_row([&w.id], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    if existing.is_some_and(|(scope, cur_ts)| scope != "cluster" || w.hlc_ts <= cur_ts) {
        return Ok(false);
    }

    conn.prepare_cached(
        "INSERT INTO extensions(id, scope, content_hash, manifest_json, enabled, auto_attach, pin_node_id, config_json, deleted, hlc_ts)
         VALUES(?1, 'cluster', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(id) DO UPDATE SET
            content_hash=excluded.content_hash, manifest_json=excluded.manifest_json,
            enabled=excluded.enabled, auto_attach=excluded.auto_attach,
            pin_node_id=excluded.pin_node_id, config_json=excluded.config_json,
            deleted=excluded.deleted, hlc_ts=excluded.hlc_ts",
    )?
    .execute(params![
        w.id,
        w.content_hash,
        w.manifest_json,
        i64::from(w.enabled),
        i64::from(w.auto_attach),
        w.pin_node_id,
        w.config_json,
        i64::from(w.deleted),
        w.hlc_ts,

    ])?;
    registry::sync_file_refs(conn, &w.id, None)?;
    Ok(true)
}

#[allow(
    clippy::too_many_arguments,
    reason = "internal HLC merge helper parameterized over child table SQL and columns"
)]
fn merge_hlc_ext_child<V: rusqlite::ToSql>(
    tx: &mut DbTx<'_>,
    select_sql: &str,
    upsert_sql: &str,
    ext_id: &str,
    key: &str,
    val: V,
    deleted: bool,
    hlc_ts: &str,
) -> Result<bool> {
    tx.observe_hlc(hlc_ts)?;
    let cur_ts: Option<String> = tx
        .prepare_cached(select_sql)?
        .query_row(params![ext_id, key], |r| r.get(0))
        .optional()?;
    if cur_ts.as_deref().is_some_and(|t| hlc_ts <= t) {
        return Ok(false);
    }

    tx.prepare_cached(upsert_sql)?
        .execute(params![ext_id, key, val, deleted, hlc_ts])?;
    Ok(true)
}

pub(crate) fn merge_extension_file_wire(
    tx: &mut DbTx<'_>,
    w: &ExtensionFileWire,
    verified: Option<&blobs::PreparedBlob>,
) -> Result<bool> {
    registry::validate_file_path(&w.path)?;
    let ext_scope: Option<String> = tx
        .prepare_cached("SELECT scope FROM extensions WHERE id=?1")?
        .query_row([&w.ext_id], |r| r.get(0))
        .optional()?;
    if ext_scope.as_deref() == Some("local")
        || (ext_scope.is_none() && crate::extensions::builtin::find_builtin(&w.ext_id).is_some())
    {
        return Ok(false);
    }
    tx.observe_hlc(&w.hlc_ts)?;
    let cur_ts: Option<String> = tx
        .prepare_cached("SELECT hlc_ts FROM extension_files WHERE ext_id=?1 AND path=?2")?
        .query_row(params![&w.ext_id, &w.path], |r| r.get(0))
        .optional()?;
    if cur_ts.as_deref().is_some_and(|t| w.hlc_ts.as_str() <= t) {
        return Ok(false);
    }
    if !w.deleted {
        // A remote writer must supply bytes; a claimed hash cannot turn private local data into a catalog file.
        let content = verified
            .filter(|b| b.hash() == &w.content_hash && b.len() as i64 == w.byte_len)
            .ok_or_else(|| Error::bad("extension file lacks verified content"))?;
        blobs::store_prepared(tx.conn, content)?;
    }

    tx.prepare_cached(
        "INSERT INTO extension_files(ext_id,path,content_hash,byte_len,deleted,hlc_ts)
         VALUES(?1,?2,?3,?4,?5,?6)
         ON CONFLICT(ext_id,path) DO UPDATE SET content_hash=excluded.content_hash,
            byte_len=excluded.byte_len,deleted=excluded.deleted,hlc_ts=excluded.hlc_ts",
    )?
    .execute(params![
        &w.ext_id,
        &w.path,
        w.content_hash,
        w.byte_len,
        w.deleted,
        &w.hlc_ts
    ])?;
    registry::sync_file_refs(tx.conn, &w.ext_id, Some(&w.path))?;
    Ok(true)
}

pub fn merge_ext_kv_wire(tx: &mut DbTx<'_>, w: &ExtKvWire) -> Result<bool> {
    let ext_scope: Option<String> = tx
        .prepare_cached("SELECT scope FROM extensions WHERE id=?1")?
        .query_row([&w.ext_id], |r| r.get(0))
        .optional()?;
    if ext_scope.as_deref() == Some("local")
        || (ext_scope.is_none() && crate::extensions::builtin::find_builtin(&w.ext_id).is_some())
    {
        return Ok(false);
    }
    merge_hlc_ext_child(
        tx,
        "SELECT hlc_ts FROM ext_kv WHERE ext_id=?1 AND key=?2",
        "INSERT INTO ext_kv(ext_id, key, value_json, deleted, hlc_ts)
         VALUES(?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(ext_id, key) DO UPDATE SET
            value_json=excluded.value_json, deleted=excluded.deleted, hlc_ts=excluded.hlc_ts",
        &w.ext_id,
        &w.key,
        &w.value_json,
        w.deleted,
        &w.hlc_ts,
    )
}

fn model_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<ModelWire> {
    from_row_fields!(
        r,
        ModelWire {
            id,
            provider_id,
            model_key,
            identity_ts,
            context_window_tokens,
            context_window_ts,
            max_output_tokens,
            max_output_ts,
            input_modalities,
            input_modalities_ts,
            reasoning_efforts,
            reasoning_efforts_ts,
            cache_ttls,
            cache_ttls_ts,
            pricing,
            pricing_ts,
            archived_at,
            archived_ts,
        }
    )
}
