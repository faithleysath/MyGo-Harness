use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use super::{
    CatalogDelta, CatalogMergeOutcome, DELTA_PAGE_LIMIT, ExtKvWire, ExtensionFileWire,
    ExtensionWire, MAX_DELTA_BYTES, McpChange, McpOAuthGrantWire, McpServerWire, ModelWire,
    ProviderWire, collect_bounded_metas, current_catalog_rev, est_wire_bytes, legacy_byte_lengths,
    lww_take, lww_take_pair, next_catalog_rev, page_rows,
};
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
    let rev = next_catalog_rev(conn)?;
    conn.prepare_cached(
        "INSERT INTO mcp_servers(
            id, name, name_ts, description, description_ts, enabled, enabled_ts,
            shared, transport, allowed_tools, allowed_tools_ts, config_json, headers_json,
            timeout_ms, timeout_ts, revision, headers_epoch_ts, headers_ts,
            auth_config_ts, oauth_epoch_ts, oauth_ts, deleted, sync_rev
         ) VALUES(?1,'','','','',0,'',1,'streamable-http',NULL,'','{}','{}',1,'',1,'','','','','',1,?2)
         ON CONFLICT(id) DO UPDATE SET
            deleted=1, name='', name_ts='', description='', description_ts='',
            enabled=0, enabled_ts='', transport='streamable-http', config_json='{}', headers_json='{}',
            revision=mcp_servers.revision+1, headers_epoch_ts='', headers_ts='',
            auth_config_ts='', oauth_epoch_ts='', allowed_tools=NULL,
            allowed_tools_ts='', timeout_ms=1, timeout_ts='', oauth_ts='',
            sync_rev=excluded.sync_rev",
    )?
    .execute(params![id, rev])?;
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
    tx.stage_catalog();
    Ok(true)
}

const MCP_WIRE_COLUMNS: &str = "m.id, m.name, m.name_ts, m.description, m.description_ts,
                m.enabled, m.enabled_ts, m.transport, m.allowed_tools, m.allowed_tools_ts,
                m.config_json, m.headers_json, m.timeout_ms, m.timeout_ts, m.headers_epoch_ts, m.headers_ts,
                m.auth_config_ts, m.oauth_epoch_ts, m.oauth_ts, m.deleted, m.sync_rev,
                o.generation, o.auth_config_ts, o.auth_fingerprint, o.binding, o.credentials, o.rejected";

fn mcp_wire_from_row_ex(
    r: &rusqlite::Row<'_>,
    include_pending_oauth: bool,
) -> rusqlite::Result<McpServerWire> {
    let deleted: bool = r.get(19)?;
    let oauth_gen: Option<String> = r.get(21)?;
    let credentials: Option<String> = r.get(25)?;
    let rejected: Option<bool> = r.get(26)?;
    let oauth = if (!deleted || include_pending_oauth)
        && let Some(generation) = oauth_gen
        && (include_pending_oauth || credentials.is_some() || rejected == Some(true))
    {
        Some(McpOAuthGrantWire {
            generation,
            auth_config_ts: r.get::<_, Option<String>>(22)?.unwrap_or_default(),
            auth_fingerprint: r.get::<_, Option<String>>(23)?.unwrap_or_default(),
            binding: r.get(24)?,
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
        sync_rev: r.get(20)?,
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
            sync_rev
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

    let rev = next_catalog_rev(conn)?;
    conn.prepare_cached(
        "INSERT INTO llm_providers(id,name,name_ts,base_url,api_key,endpoint_ts,protocol,protocol_ts,archived_at,archived_ts,sync_rev)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)
         ON CONFLICT(id) DO UPDATE SET
           name=excluded.name, name_ts=excluded.name_ts,
           base_url=excluded.base_url, api_key=excluded.api_key, endpoint_ts=excluded.endpoint_ts,
           protocol=excluded.protocol, protocol_ts=excluded.protocol_ts,
           archived_at=excluded.archived_at, archived_ts=excluded.archived_ts,
           sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        merged.id, merged.name, merged.name_ts, merged.base_url, merged.api_key, merged.endpoint_ts,
        merged.protocol, merged.protocol_ts, merged.archived_at, merged.archived_ts, rev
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

    let rev = next_catalog_rev(conn)?;
    conn.prepare_cached(
        "INSERT INTO llm_models(
            id, provider_id, model_key, identity_ts,
            context_window_tokens, context_window_ts, max_output_tokens, max_output_ts,
            input_modalities, input_modalities_ts, reasoning_efforts, reasoning_efforts_ts,
            cache_ttls, cache_ttls_ts, pricing, pricing_ts, archived_at, archived_ts, sync_rev
         ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
         ON CONFLICT(id) DO UPDATE SET
            provider_id=excluded.provider_id, model_key=excluded.model_key, identity_ts=excluded.identity_ts,
            context_window_tokens=excluded.context_window_tokens, context_window_ts=excluded.context_window_ts,
            max_output_tokens=excluded.max_output_tokens, max_output_ts=excluded.max_output_ts,
            input_modalities=excluded.input_modalities, input_modalities_ts=excluded.input_modalities_ts,
            reasoning_efforts=excluded.reasoning_efforts, reasoning_efforts_ts=excluded.reasoning_efforts_ts,
            cache_ttls=excluded.cache_ttls, cache_ttls_ts=excluded.cache_ttls_ts,
            pricing=excluded.pricing, pricing_ts=excluded.pricing_ts,
            archived_at=excluded.archived_at, archived_ts=excluded.archived_ts,
            sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        w.id, merged.provider_id, merged.model_key, merged.identity_ts,
        merged.context_window_tokens, merged.context_window_ts,
        merged.max_output_tokens, merged.max_output_ts,
        merged.input_modalities, merged.input_modalities_ts,
        merged.reasoning_efforts, merged.reasoning_efforts_ts,
        merged.cache_ttls, merged.cache_ttls_ts,
        merged.pricing, merged.pricing_ts, merged.archived_at, merged.archived_ts, rev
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
            .query_row([w.id], |r| Ok((mcp_wire_from_row_ex(r, true)?, r.get::<_, bool>(27)?)))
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
        let rev = next_catalog_rev(conn)?;
        conn.prepare_cached(
            "INSERT INTO mcp_servers(
                id, name, name_ts, description, description_ts, enabled, enabled_ts,
                shared, transport, allowed_tools, allowed_tools_ts, config_json, headers_json,
                timeout_ms, timeout_ts, revision, headers_epoch_ts, headers_ts,
                auth_config_ts, oauth_epoch_ts, oauth_ts, deleted, sync_rev
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,1,?8,?9,?10,?11,?12,?13,?14,1,?15,?16,?17,?18,?19,0,?21)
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
                oauth_epoch_ts=excluded.oauth_epoch_ts, oauth_ts=excluded.oauth_ts,
                sync_rev=excluded.sync_rev",
        )?
        .execute(params![
            w.id, cur.name, cur.name_ts, cur.description, cur.description_ts,
            cur.enabled, cur.enabled_ts, cur.transport, cur.allowed_tools, cur.allowed_tools_ts,
            cur.config_json, cur.headers_json, cur.timeout_ms, cur.timeout_ts,
            cur.headers_epoch_ts, cur.headers_ts, cur.auth_config_ts,
            cur.oauth_epoch_ts, cur.oauth_ts, i64::from(evict_pool), rev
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
    let rev = next_catalog_rev(conn)?;
    conn.prepare_cached(
        "INSERT INTO extensions(id, scope, content_hash, manifest_json, enabled, auto_attach, pin_node_id, config_json, deleted, hlc_ts, sync_rev)
         VALUES(?1, 'cluster', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
         ON CONFLICT(id) DO UPDATE SET
            content_hash=excluded.content_hash, manifest_json=excluded.manifest_json,
            enabled=excluded.enabled, auto_attach=excluded.auto_attach,
            pin_node_id=excluded.pin_node_id, config_json=excluded.config_json,
            deleted=excluded.deleted, hlc_ts=excluded.hlc_ts, sync_rev=excluded.sync_rev",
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
        rev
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
    let rev = next_catalog_rev(tx)?;
    tx.prepare_cached(upsert_sql)?
        .execute(params![ext_id, key, val, deleted, hlc_ts, rev])?;
    Ok(true)
}

fn merge_extension_file_wire(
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
    let rev = next_catalog_rev(tx)?;
    tx.prepare_cached(
        "INSERT INTO extension_files(ext_id,path,content_hash,byte_len,deleted,hlc_ts,sync_rev)
         VALUES(?1,?2,?3,?4,?5,?6,?7)
         ON CONFLICT(ext_id,path) DO UPDATE SET content_hash=excluded.content_hash,
            byte_len=excluded.byte_len,deleted=excluded.deleted,hlc_ts=excluded.hlc_ts,sync_rev=excluded.sync_rev",
    )?.execute(params![&w.ext_id, &w.path, w.content_hash, w.byte_len, w.deleted, &w.hlc_ts, rev])?;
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
        "INSERT INTO ext_kv(ext_id, key, value_json, deleted, hlc_ts, sync_rev)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(ext_id, key) DO UPDATE SET
            value_json=excluded.value_json, deleted=excluded.deleted, hlc_ts=excluded.hlc_ts, sync_rev=excluded.sync_rev",
        &w.ext_id, &w.key, &w.value_json, w.deleted, &w.hlc_ts,
    )
}

pub fn apply_catalog_delta(
    tx: &mut DbTx<'_>,
    delta: &CatalogDelta,
    verified_files: &[Option<blobs::PreparedBlob>],
    sender_scopes: &crate::cluster::gov::DataScopes,
) -> Result<CatalogMergeOutcome> {
    tx.savepoint("merge_catalog_delta", |tx| {
        let mut out = CatalogMergeOutcome::default();
        let mut mark_cat = |changed: bool| {
            if changed {
                out.changed = true;
                out.catalog_changed = true;
            }
        };
        if sender_scopes.catalog_write || sender_scopes.secrets_write {
            for p in &delta.providers {
                mark_cat(
                    merge_provider_wire_with_secret_policy(tx, p, sender_scopes.secrets_write)?.0,
                );
            }
        }
        if sender_scopes.catalog_write {
            for m in &delta.models {
                mark_cat(merge_model_wire(tx, m)?.0);
            }
            for e in &delta.extensions {
                if merge_extension_wire(tx, e)? {
                    mark_cat(true);
                    out.extensions_changed = true;
                }
            }
            if verified_files.len() != delta.extension_files.len() {
                return Err(Error::internal("catalog file verification count mismatch"));
            }
            for (f, verified) in delta.extension_files.iter().zip(verified_files) {
                if merge_extension_file_wire(tx, f, verified.as_ref())? {
                    mark_cat(true);
                    out.extensions_changed = true;
                }
            }
            for kv in &delta.ext_kv {
                mark_cat(merge_ext_kv_wire(tx, kv)?);
            }
        }
        if sender_scopes.secrets_write {
            for s in &delta.mcp_servers {
                let (changed, ch) = merge_mcp_server_wire(tx, s)?;
                if changed {
                    out.changed = true;
                }
                if let Some(ch) = ch {
                    out.mcp_changes.push(ch);
                }
            }
        }
        Ok(out)
    })
}

enum CatalogKey {
    Provider(ProviderId),
    Model(ModelId),
    Mcp(McpServerId),
    Extension(String),
    ExtensionFile(String, String),
    ExtKv(String, String),
}

struct CatalogMeta {
    sync_rev: i64,
    est_bytes: usize,
    key: CatalogKey,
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
            sync_rev
        }
    )
}

fn extension_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<ExtensionWire> {
    from_row_fields!(
        r,
        ExtensionWire {
            id,
            content_hash,
            manifest_json,
            enabled: |r: &rusqlite::Row<'_>, i| Ok(r.get::<_, i64>(i)? != 0),
            auto_attach: |r: &rusqlite::Row<'_>, i| Ok(r.get::<_, i64>(i)? != 0),
            pin_node_id,
            config_json,
            deleted: |r: &rusqlite::Row<'_>, i| Ok(r.get::<_, i64>(i)? != 0),
            hlc_ts,
            sync_rev
        }
    )
}

fn load_pair_rows<T>(
    conn: &Connection,
    sql: &str,
    keys: Vec<(String, String)>,
    decode: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
) -> Result<Vec<T>> {
    if keys.is_empty() {
        return Ok(Vec::new());
    }
    let mut stmt = conn.prepare_cached(sql)?;
    let mut out = Vec::with_capacity(keys.len());
    for (a, b) in keys {
        if let Some(row) = stmt.query_row(params![a, b], &decode).optional()? {
            out.push(row);
        }
    }
    Ok(out)
}

fn push_catalog_metas<P: rusqlite::Params>(
    conn: &Connection,
    sql: &str,
    params: P,
    decode: impl Fn(&rusqlite::Row<'_>) -> rusqlite::Result<CatalogMeta>,
    metas: &mut Vec<CatalogMeta>,
    safe_ceiling: &mut i64,
) -> Result<()> {
    let mut stmt = conn.prepare_cached(sql)?;
    let list = stmt
        .query_map(params, decode)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    collect_bounded_metas(list, |m| m.sync_rev, metas, safe_ceiling);
    Ok(())
}

pub fn read_catalog_delta(
    conn: &Connection,
    has_octet_length: bool,
    since_rev: i64,
    peer_scopes: &crate::cluster::gov::DataScopes,
) -> Result<CatalogDelta> {
    let db_epoch: String =
        conn.query_row("SELECT db_epoch FROM local_node WHERE id=1", [], |r| {
            r.get(0)
        })?;
    let head_rev = current_catalog_rev(conn)?;
    if !peer_scopes.catalog_read && !peer_scopes.secrets_read {
        return Ok(CatalogDelta {
            db_epoch,
            next_rev: head_rev,
            has_more: false,
            ..Default::default()
        });
    }
    let mut metas: Vec<CatalogMeta> = Vec::new();
    let mut safe_ceiling = i64::MAX;
    let page = params![since_rev, DELTA_PAGE_LIMIT as i64];

    let mut push_cat = |sql: &str,
                        decode: fn(&rusqlite::Row<'_>) -> rusqlite::Result<CatalogMeta>|
     -> Result<()> {
        push_catalog_metas(conn, sql, page, decode, &mut metas, &mut safe_ceiling)
    };
    if peer_scopes.catalog_read || peer_scopes.secrets_read {
        push_cat(
            size_sql!(
                has_octet_length,
                "SELECT id, sync_rev, octet_length(name) + octet_length(base_url)
                        + coalesce(octet_length(api_key), 0) + length(protocol) + length(protocol_ts) + 192
                 FROM llm_providers WHERE sync_rev > ?1 ORDER BY sync_rev ASC, id ASC LIMIT (?2+0)"
            ),
            |r| Ok(CatalogMeta { sync_rev: r.get(1)?, est_bytes: est_wire_bytes(r.get(2)?, 256, 2, 192), key: CatalogKey::Provider(r.get(0)?) }),
        )?;
    }

    if peer_scopes.catalog_read {
        push_cat(
            size_sql!(
                has_octet_length,
                "SELECT id, sync_rev, octet_length(model_key) + octet_length(input_modalities)
                        + octet_length(reasoning_efforts) + octet_length(max_output_ts)
                        + coalesce(octet_length(pricing), 0) + 320
                 FROM llm_models WHERE sync_rev > ?1 ORDER BY sync_rev ASC, id ASC LIMIT (?2+0)"
            ),
            |r| {
                Ok(CatalogMeta {
                    sync_rev: r.get(1)?,
                    est_bytes: est_wire_bytes(r.get(2)?, 256, 2, 256),
                    key: CatalogKey::Model(r.get(0)?),
                })
            },
        )?;
        push_cat(
            size_sql!(
                has_octet_length,
                "SELECT id, sync_rev, octet_length(manifest_json) + octet_length(config_json) + 384
                 FROM extensions WHERE scope = 'cluster' AND sync_rev > ?1 ORDER BY sync_rev ASC, id ASC LIMIT (?2+0)"
            ),
            |r| Ok(CatalogMeta { sync_rev: r.get(1)?, est_bytes: est_wire_bytes(r.get(2)?, 512, 2, 256), key: CatalogKey::Extension(r.get(0)?) }),
        )?;
        push_cat(
            "SELECT f.ext_id, f.path, f.sync_rev, CASE WHEN f.deleted=0 THEN f.byte_len ELSE 0 END
                 + length(CAST(f.path AS BLOB)) + length(CAST(f.ext_id AS BLOB)) + 256
             FROM extension_files f JOIN extensions e ON e.id=f.ext_id AND e.scope='cluster'
             WHERE f.sync_rev>?1 AND (e.deleted=0 OR f.deleted=1)
             ORDER BY f.sync_rev,f.ext_id,f.path LIMIT (?2+0)",
            |r| {
                Ok(CatalogMeta {
                    sync_rev: r.get(2)?,
                    est_bytes: est_wire_bytes(r.get(3)?, 512, 1, 256),
                    key: CatalogKey::ExtensionFile(r.get(0)?, r.get(1)?),
                })
            },
        )?;
        push_cat(
            size_sql!(
                has_octet_length,
                "SELECT k.ext_id, k.key, k.sync_rev, octet_length(k.value_json) + 256
                 FROM ext_kv k
                 JOIN extensions e ON e.id = k.ext_id
                 WHERE e.scope = 'cluster' AND k.sync_rev > ?1
                 ORDER BY k.sync_rev ASC, k.ext_id ASC, k.key ASC LIMIT (?2+0)"
            ),
            |r| {
                Ok(CatalogMeta {
                    sync_rev: r.get(2)?,
                    est_bytes: est_wire_bytes(r.get(3)?, 256, 2, 192),
                    key: CatalogKey::ExtKv(r.get(0)?, r.get(1)?),
                })
            },
        )?;
    }

    if peer_scopes.secrets_read {
        push_cat(
            size_sql!(
                has_octet_length,
                "SELECT m.id, m.sync_rev, octet_length(m.name) + octet_length(m.description)
                        + octet_length(m.config_json) + octet_length(m.headers_json)
                        + coalesce(octet_length(m.allowed_tools), 0)
                        + coalesce(octet_length(o.binding), 0) + coalesce(octet_length(o.credentials), 0) + 512
                 FROM mcp_servers m LEFT JOIN mcp_oauth o ON o.server_id = m.id
                 WHERE m.shared = 1 AND m.sync_rev > ?1 ORDER BY m.sync_rev ASC, m.id ASC LIMIT (?2+0)"
            ),
            |r| Ok(CatalogMeta { sync_rev: r.get(1)?, est_bytes: est_wire_bytes(r.get(2)?, 512, 2, 512), key: CatalogKey::Mcp(r.get(0)?) }),
        )?;
    }

    metas.retain(|r| r.sync_rev <= safe_ceiling);
    metas.sort_by_key(|m| m.sync_rev);

    let mut delta = CatalogDelta {
        db_epoch,
        next_rev: since_rev,
        has_more: safe_ceiling < i64::MAX,
        ..Default::default()
    };

    let mut total_bytes = 0usize;
    let mut providers = Vec::new();
    let mut models = Vec::new();
    let mut servers = Vec::new();
    let mut extensions = Vec::new();
    let mut ext_files = Vec::new();
    let mut ext_kvs = Vec::new();
    for (idx, meta) in metas.into_iter().enumerate() {
        if meta.est_bytes > crate::cluster::net::RPC_RESP_HEADER_MAX {
            return Err(Error::conflict("catalog row exceeds transfer budget"));
        }
        if idx == DELTA_PAGE_LIMIT
            || (idx > 0 && total_bytes.saturating_add(meta.est_bytes) > MAX_DELTA_BYTES)
        {
            delta.has_more = true;
            break;
        }
        total_bytes += meta.est_bytes;
        delta.next_rev = meta.sync_rev;
        match meta.key {
            CatalogKey::Provider(id) => providers.push(id),
            CatalogKey::Model(id) => models.push(id),
            CatalogKey::Mcp(id) => servers.push(id),
            CatalogKey::Extension(id) => extensions.push(id),
            CatalogKey::ExtensionFile(eid, path) => ext_files.push((eid, path)),
            CatalogKey::ExtKv(eid, k) => ext_kvs.push((eid, k)),
        }
    }
    delta.providers = page_rows(
        conn,
        provider_wire_sql!(
            ", j.key FROM json_each(?1) j CROSS JOIN llm_providers WHERE llm_providers.id=j.value"
        ),
        &providers,
        provider_wire_from_row,
    )?;
    if !peer_scopes.secrets_read {
        for p in &mut delta.providers {
            p.api_key = None;
            p.endpoint_ts.clear();
        }
    }
    delta.models = page_rows(
        conn,
        model_wire_sql!(
            ", j.key FROM json_each(?1) j CROSS JOIN llm_models WHERE llm_models.id=j.value"
        ),
        &models,
        model_wire_from_row,
    )?;
    if !servers.is_empty() {
        delta.mcp_servers = page_rows(
            conn,
            &format!(
                "SELECT {MCP_WIRE_COLUMNS}, j.key FROM json_each(?1) j CROSS JOIN mcp_servers m LEFT JOIN mcp_oauth o ON o.server_id=m.id WHERE m.id=j.value"
            ),
            &servers,
            mcp_wire_from_row,
        )?;
    }
    delta.extensions = page_rows(
        conn,
        "SELECT e.id, content_hash, manifest_json, enabled, auto_attach, pin_node_id, config_json, deleted, hlc_ts, sync_rev, j.key
         FROM json_each(?1) j CROSS JOIN extensions e WHERE e.id=j.value AND e.scope='cluster'",
        &extensions,
        extension_wire_from_row,
    )?;
    delta.extension_files = load_pair_rows(
        conn,
        "SELECT f.ext_id, f.path, f.content_hash, f.byte_len, f.deleted, f.hlc_ts, f.sync_rev,
                CASE WHEN f.deleted=0 AND b.byte_len<=2097152 THEN b.data END
         FROM extension_files f
         JOIN extensions e ON e.id=f.ext_id AND e.scope='cluster'
         LEFT JOIN blob_refs r ON r.owner_kind='ext_file' AND r.owner_id=f.ext_id AND r.slot=f.path
             AND r.scope='catalog' AND r.expires_at IS NULL AND r.blob_hash=f.content_hash AND r.byte_len=f.byte_len
         LEFT JOIN blobs b ON e.deleted=0 AND b.content_hash=r.blob_hash AND b.byte_len=r.byte_len
         WHERE f.ext_id=?1 AND f.path=?2",
        ext_files,
        |r| {
            Ok(ExtensionFileWire {
                ext_id: r.get(0)?,
                path: r.get(1)?,
                content_hash: r.get(2)?,
                byte_len: r.get(3)?,
                deleted: r.get::<_, i64>(4)? != 0,
                hlc_ts: r.get(5)?,
                sync_rev: r.get(6)?,
                data: r.get(7)?,
            })
        },
    )?;
    delta.ext_kv = load_pair_rows(
        conn,
        "SELECT ext_id, key, value_json, deleted, hlc_ts, sync_rev FROM ext_kv WHERE ext_id=?1 AND key=?2",
        ext_kvs,
        |r| {
            from_row_fields!(
                r,
                ExtKvWire {
                    ext_id,
                    key,
                    value_json,
                    deleted,
                    hlc_ts,
                    sync_rev
                }
            )
        },
    )?;
    if delta
        .extension_files
        .iter()
        .any(|file| !file.deleted && file.data.is_none())
    {
        return Err(Error::conflict(
            "catalog file bytes unavailable from the current source",
        ));
    }
    if !delta.has_more {
        delta.next_rev = head_rev;
    }
    Ok(delta)
}
