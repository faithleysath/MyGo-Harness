use std::collections::{BTreeMap, HashMap};

use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

use super::{
    ActiveContextChange, ArtifactSnapshotWire, BranchMergeResult, BranchWire, CALLS_SCOPE,
    CanvasLinkWire, CanvasNodeWire, CatalogDelta, CatalogMergeOutcome, DELTA_PAGE_LIMIT, ExtKvWire,
    ExtensionFileWire, ExtensionWire, LlmCallWire, MAX_DELTA_BYTES, McpChange, McpOAuthGrantWire,
    McpServerWire, ModelWire, NodeCommentWire, ProviderWire, VfsEntryWire, advance_vector,
    collect_bounded_metas, current_catalog_rev, est_wire_bytes, legacy_byte_lengths, lww_take,
    lww_take_pair, lww_take_triple, next_catalog_rev, page_rows, read_vector,
    reconcile_branch_context, sanitize_cache_ttl, upsert_tombstoned_branch,
};
use crate::{
    Error, Result,
    id::{
        self, ArtifactSnapshotId, BranchId, CallId, CanvasNodeId, McpServerId, ModelId,
        NodeCommentId, ProviderId,
    },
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

fn reconcile_context_flags(tx: &mut DbTx<'_>, bid: BranchId) -> Result<(bool, bool)> {
    match reconcile_branch_context(tx, bid)? {
        ActiveContextChange::Switched(_) | ActiveContextChange::Cleared => Ok((true, false)),
        ActiveContextChange::Appended(_) => Ok((false, true)),
        ActiveContextChange::Unchanged | ActiveContextChange::Incomplete => Ok((false, false)),
    }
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
        "INSERT INTO extensions(id, scope, content_hash, manifest_json, enabled_default, pin_node_id, config_json, deleted, hlc_ts, sync_rev)
         VALUES(?1, 'cluster', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(id) DO UPDATE SET
            content_hash=excluded.content_hash, manifest_json=excluded.manifest_json,
            enabled_default=excluded.enabled_default, pin_node_id=excluded.pin_node_id,
            config_json=excluded.config_json, deleted=excluded.deleted,
            hlc_ts=excluded.hlc_ts, sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        w.id, w.content_hash, w.manifest_json, w.enabled_default,
        w.pin_node_id, w.config_json, w.deleted, w.hlc_ts, rev
    ])?;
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

pub fn merge_extension_file_wire(tx: &mut DbTx<'_>, w: &ExtensionFileWire) -> Result<bool> {
    merge_hlc_ext_child(
        tx,
        "SELECT hlc_ts FROM extension_files WHERE ext_id=?1 AND path=?2",
        "INSERT INTO extension_files(ext_id, path, content, deleted, hlc_ts, sync_rev)
         VALUES(?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(ext_id, path) DO UPDATE SET
            content=excluded.content, deleted=excluded.deleted, hlc_ts=excluded.hlc_ts, sync_rev=excluded.sync_rev",
        &w.ext_id, &w.path, &w.content, w.deleted, &w.hlc_ts,
    )
}

pub fn merge_ext_kv_wire(tx: &mut DbTx<'_>, w: &ExtKvWire) -> Result<bool> {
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

pub fn merge_branch_wire(tx: &mut DbTx<'_>, w: &BranchWire) -> Result<BranchMergeResult> {
    id::observe_id(w.id);
    if !w.model_id.is_empty() {
        let _ = id::observe_id_str(&w.model_id);
    }
    if let Some(head) = w.head_commit_id {
        id::observe_id(head);
    }
    observe_hlcs!(
        tx,
        &w.title_ts,
        &w.status_ts,
        &w.selection_ts,
        &w.extensions_ts,
        &w.head_ts
    );
    let conn = tx.conn;

    let mut local = conn
        .prepare_cached(branch_wire_sql!(" FROM branches WHERE id=?1"))?
        .query_row([w.id], branch_wire_from_row)
        .optional()?;

    if local.as_ref().is_some_and(|s| s.deleted) {
        return Ok(BranchMergeResult::Unchanged);
    }
    if w.deleted {
        upsert_tombstoned_branch(tx, w.id)?;
        return Ok(BranchMergeResult::Updated {
            deleted: true,
            head_switched: false,
        });
    }

    let wire_status = if w.status == "paused" {
        "paused"
    } else {
        "idle"
    };
    let wire_cache_ttl = sanitize_cache_ttl(w.cache_ttl.as_deref());
    let wire_exts = if serde_json::from_str::<Value>(&w.extensions_json).is_ok_and(|v| v.is_array())
    {
        w.extensions_json.clone()
    } else {
        "[]".to_owned()
    };
    let wire_err = if wire_status == "paused" {
        crate::calls::truncate_utf8(
            w.last_error.as_str(),
            crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES,
        )
    } else {
        String::new()
    };

    let mut incoming;
    let (merged, check_context) = match local.as_mut() {
        None => {
            incoming = w.clone();
            incoming.status = wire_status.to_owned();
            incoming.last_error = wire_err;
            incoming.cache_ttl = wire_cache_ttl;
            incoming.extensions_json = wire_exts;
            (&incoming, w.head_commit_id.is_some())
        }
        Some(s) => {
            let mut changed = lww_take(&mut s.title, &mut s.title_ts, w.title.clone(), &w.title_ts);
            let next_created =
                if s.created_at == 0 || (w.created_at > 0 && w.created_at < s.created_at) {
                    w.created_at
                } else {
                    s.created_at
                };
            if next_created != s.created_at {
                s.created_at = next_created;
                changed = true;
            }
            if w.updated_at > s.updated_at {
                s.updated_at = w.updated_at;
                changed = true;
            }
            changed |= lww_take_pair(
                &mut s.status,
                &mut s.last_error,
                &mut s.status_ts,
                wire_status.to_owned(),
                wire_err,
                &w.status_ts,
            );
            if !w.model_id.is_empty() {
                changed |= lww_take_triple(
                    &mut s.model_id,
                    &mut s.reasoning_effort,
                    &mut s.cache_ttl,
                    &mut s.selection_ts,
                    w.model_id.clone(),
                    w.reasoning_effort.clone(),
                    wire_cache_ttl,
                    &w.selection_ts,
                );
            }
            changed |= lww_take(
                &mut s.extensions_json,
                &mut s.extensions_ts,
                wire_exts,
                &w.extensions_ts,
            );
            let head_changed = lww_take(
                &mut s.head_commit_id,
                &mut s.head_ts,
                w.head_commit_id,
                &w.head_ts,
            );
            if !(changed || head_changed) {
                return Ok(BranchMergeResult::Unchanged);
            }
            (&*s, head_changed)
        }
    };

    let rev = next_catalog_rev(conn)?;
    conn.prepare_cached(
        "INSERT INTO branches(
            id, title, title_ts, created_at, updated_at,
            status, last_error, status_ts, model_id, reasoning_effort, cache_ttl, selection_ts,
            extensions_json, extensions_ts, head_commit_id, head_ts, deleted, sync_rev
         ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,0,?17)
         ON CONFLICT(id) DO UPDATE SET
            title=excluded.title, title_ts=excluded.title_ts,
            created_at=excluded.created_at, updated_at=excluded.updated_at,
            status=excluded.status, last_error=excluded.last_error, status_ts=excluded.status_ts,
            model_id=excluded.model_id, reasoning_effort=excluded.reasoning_effort,
            cache_ttl=excluded.cache_ttl, selection_ts=excluded.selection_ts,
            extensions_json=excluded.extensions_json, extensions_ts=excluded.extensions_ts,
            head_commit_id=excluded.head_commit_id, head_ts=excluded.head_ts,
            sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        w.id,
        merged.title,
        merged.title_ts,
        merged.created_at,
        merged.updated_at,
        merged.status,
        merged.last_error,
        merged.status_ts,
        merged.model_id,
        merged.reasoning_effort,
        merged.cache_ttl,
        merged.selection_ts,
        merged.extensions_json,
        merged.extensions_ts,
        merged.head_commit_id,
        merged.head_ts,
        rev
    ])?;

    let (head_switched, _) = if check_context {
        reconcile_context_flags(tx, w.id)?
    } else {
        (false, false)
    };
    Ok(BranchMergeResult::Updated {
        deleted: false,
        head_switched,
    })
}

pub fn merge_llm_call_wire(conn: &Connection, w: &LlmCallWire) -> Result<bool> {
    let changed = merge_llm_call_row(conn, w)?;
    advance_vector(conn, CALLS_SCOPE, &w.origin_node_id, w.origin_seq)?;
    Ok(changed)
}

fn merge_llm_call_row(conn: &Connection, w: &LlmCallWire) -> Result<bool> {
    id::observe_id(w.id);
    id::observe_id(w.model_id);
    if let Some(bid) = w.branch_id {
        id::observe_id(bid);
    }
    if let Some(head) = w.input_head {
        id::observe_id(head);
    }
    if !matches!(
        w.status.as_str(),
        "in_flight" | "succeeded" | "failed" | "cancelled" | "interrupted"
    ) {
        return Err(Error::bad("invalid llm_calls status"));
    }

    let effective_bid = match w.branch_id {
        Some(bid) => {
            let deleted: bool = conn
                .prepare_cached("SELECT coalesce((SELECT deleted FROM branches WHERE id=?), 0)")?
                .query_row([bid], |r| r.get(0))?;
            (!deleted).then_some(bid)
        }
        None => None,
    };

    let existing: Option<(Option<BranchId>, String, i64)> = conn
        .prepare_cached("SELECT branch_id, status, origin_seq FROM llm_calls WHERE id=?")?
        .query_row([w.id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .optional()?;

    let (write_bid, write_seq) = match existing {
        None => (effective_bid, w.origin_seq),
        Some((cur_bid, cur_status, cur_seq)) => {
            let cur_terminal = cur_status != "in_flight";
            let in_terminal = w.status != "in_flight";
            let upgrade_status = (!cur_terminal && in_terminal)
                || (cur_terminal && in_terminal && w.origin_seq > cur_seq);
            let detach_bid = cur_bid.is_some() && effective_bid.is_none();
            if !upgrade_status && !detach_bid {
                return Ok(false);
            }
            if !upgrade_status {
                conn.prepare_cached("UPDATE llm_calls SET branch_id=NULL WHERE id=?")?
                    .execute([w.id])?;
                return Ok(true);
            }
            let next_bid = effective_bid.and(cur_bid);
            (next_bid, w.origin_seq.max(cur_seq))
        }
    };

    let bounded_err = w
        .error_summary
        .as_deref()
        .map(|s| crate::calls::truncate_utf8(s, crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES));
    let bounded_usage = crate::calls::clamp_raw_usage_str(w.raw_usage.clone());
    let bounded_resp_id = crate::calls::clamp_response_id(w.upstream_response_id.clone());
    let bounded_metrics = crate::calls::clamp_metrics_str(w.metrics.clone());
    let nn = |v: Option<i64>| v.filter(|x| *x >= 0);
    let cache_ttl = sanitize_cache_ttl(w.cache_ttl.as_deref());
    let retry_count = w.retry_count.unwrap_or(0).max(0);

    conn.prepare_cached(
        "INSERT INTO llm_calls(
            id, branch_id, model_id, reasoning_effort, cache_ttl, input_end_position, input_head,
            started_at, finished_at, status, upstream_response_id, http_status,
            error_summary, raw_usage, input_uncached_tokens, cache_read_tokens,
            cache_write_tokens, cache_write_1h_tokens, output_tokens, pricing_snapshot, cost_nano_usd,
            request_bytes, response_bytes, ttfb_ms, ttft_ms, reasoning_tokens,
            retry_count, metrics, origin_node_id, origin_seq
         ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
         ON CONFLICT(id) DO UPDATE SET
            branch_id=excluded.branch_id, finished_at=excluded.finished_at, status=excluded.status,
            upstream_response_id=excluded.upstream_response_id, http_status=excluded.http_status,
            error_summary=excluded.error_summary, raw_usage=excluded.raw_usage,
            input_uncached_tokens=excluded.input_uncached_tokens, cache_read_tokens=excluded.cache_read_tokens,
            cache_write_tokens=excluded.cache_write_tokens, cache_write_1h_tokens=excluded.cache_write_1h_tokens,
            output_tokens=excluded.output_tokens, pricing_snapshot=excluded.pricing_snapshot,
            cost_nano_usd=excluded.cost_nano_usd, request_bytes=excluded.request_bytes,
            response_bytes=excluded.response_bytes, ttfb_ms=excluded.ttfb_ms, ttft_ms=excluded.ttft_ms,
            reasoning_tokens=excluded.reasoning_tokens, retry_count=excluded.retry_count,
            metrics=excluded.metrics, origin_seq=excluded.origin_seq",
    )?
    .execute(params![
        w.id, write_bid, w.model_id, &w.reasoning_effort, &cache_ttl, w.input_end_position, w.input_head,
        w.started_at, w.finished_at, &w.status, &bounded_resp_id, w.http_status,
        &bounded_err, &bounded_usage, w.input_uncached_tokens, w.cache_read_tokens,
        w.cache_write_tokens, nn(w.cache_write_1h_tokens), w.output_tokens, &w.pricing_snapshot, w.cost_nano_usd,
        nn(w.request_bytes), nn(w.response_bytes), nn(w.ttfb_ms), nn(w.ttft_ms), nn(w.reasoning_tokens),
        retry_count, &bounded_metrics, &w.origin_node_id, write_seq
    ])?;
    Ok(true)
}

fn merge_vfs_entry_wire(tx: &mut DbTx<'_>, w: &VfsEntryWire) -> Result<bool> {
    tx.observe_hlc(&w.hlc_ts)?;
    if let (Some(hash), Some(bytes)) = (&w.content_hash, &w.data)
        && bytes.len() <= crate::vfs::MAX_VFS_FILE_BYTES
        && blake3::hash(bytes).as_bytes() == hash
    {
        tx.prepare_cached(
            "INSERT INTO vfs_blobs(content_hash, byte_len, data)
             VALUES(?1, ?2, ?3) ON CONFLICT(content_hash) DO NOTHING",
        )?
        .execute(params![hash.as_slice(), bytes.len() as i64, bytes])?;
    }
    let existing: Option<(String, i64)> = tx
        .prepare_cached("SELECT hlc_ts, rev FROM vfs_entries WHERE path=?1")?
        .query_row([&w.path], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()?;
    if let Some((cur_ts, _)) = &existing
        && cur_ts.as_str() >= w.hlc_ts.as_str()
    {
        return Ok(false);
    }
    let next_rev = existing.map(|(_, r)| r.max(w.rev)).unwrap_or(w.rev).max(1);
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "INSERT INTO vfs_entries(
            path, entry_type, mime_type, content_hash, byte_len, rev, updated_at, deleted, hlc_ts, sync_rev
         ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
         ON CONFLICT(path) DO UPDATE SET
            entry_type=excluded.entry_type, mime_type=excluded.mime_type,
            content_hash=excluded.content_hash, byte_len=excluded.byte_len,
            rev=max(vfs_entries.rev, excluded.rev), updated_at=excluded.updated_at,
            deleted=excluded.deleted, hlc_ts=excluded.hlc_ts, sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        &w.path,
        &w.entry_type,
        &w.mime_type,
        w.content_hash.as_ref().map(|h| h.as_slice()),
        w.byte_len,
        next_rev,
        w.updated_at,
        i64::from(w.deleted),
        &w.hlc_ts,
        srev
    ])?;
    Ok(true)
}

fn merge_canvas_node_wire(tx: &mut DbTx<'_>, w: &CanvasNodeWire) -> Result<bool> {
    id::observe_id(w.id);
    observe_hlcs!(tx, &w.title_ts, &w.data_ts, &w.layout_ts, &w.deleted_ts);
    let existing: Option<CanvasNodeWire> = tx
        .prepare_cached(
            "SELECT id, kind, title, title_ts, data_json, data_ts, rev, x, y, w, h,
                    collapsed, color, layout_ts, created_at, updated_at, deleted, deleted_ts, sync_rev
             FROM canvas_nodes WHERE id=?1",
        )?
        .query_row([w.id], canvas_node_wire_from_row)
        .optional()?;
    let Some(mut cur) = existing else {
        let srev = next_catalog_rev(tx.conn)?;
        tx.prepare_cached(
            "INSERT INTO canvas_nodes(
                id, kind, title, title_ts, data_json, data_ts, rev, x, y, w, h,
                collapsed, color, layout_ts, created_at, updated_at, deleted, deleted_ts, sync_rev
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)",
        )?
        .execute(params![
            w.id,
            &w.kind,
            &w.title,
            &w.title_ts,
            &w.data_json,
            &w.data_ts,
            w.rev,
            w.x,
            w.y,
            w.w,
            w.h,
            i64::from(w.collapsed),
            &w.color,
            &w.layout_ts,
            w.created_at,
            w.updated_at,
            i64::from(w.deleted),
            &w.deleted_ts,
            srev
        ])?;
        return Ok(true);
    };
    let mut changed = false;
    changed |= lww_take(
        &mut cur.title,
        &mut cur.title_ts,
        w.title.clone(),
        &w.title_ts,
    );
    changed |= lww_take(
        &mut cur.data_json,
        &mut cur.data_ts,
        w.data_json.clone(),
        &w.data_ts,
    );
    if w.layout_ts > cur.layout_ts {
        cur.x = w.x;
        cur.y = w.y;
        cur.w = w.w;
        cur.h = w.h;
        cur.collapsed = w.collapsed;
        cur.color = w.color.clone();
        cur.layout_ts = w.layout_ts.clone();
        changed = true;
    }
    changed |= lww_take(
        &mut cur.deleted,
        &mut cur.deleted_ts,
        w.deleted,
        &w.deleted_ts,
    );
    if w.rev > cur.rev {
        cur.rev = w.rev;
        changed = true;
    }
    if w.updated_at > cur.updated_at {
        cur.updated_at = w.updated_at;
    }
    if !changed {
        return Ok(false);
    }
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "UPDATE canvas_nodes
         SET title=?2, title_ts=?3, data_json=?4, data_ts=?5, rev=?6,
             x=?7, y=?8, w=?9, h=?10, collapsed=?11, color=?12, layout_ts=?13,
             updated_at=?14, deleted=?15, deleted_ts=?16, sync_rev=?17
         WHERE id=?1",
    )?
    .execute(params![
        w.id,
        &cur.title,
        &cur.title_ts,
        &cur.data_json,
        &cur.data_ts,
        cur.rev,
        cur.x,
        cur.y,
        cur.w,
        cur.h,
        i64::from(cur.collapsed),
        &cur.color,
        &cur.layout_ts,
        cur.updated_at,
        i64::from(cur.deleted),
        &cur.deleted_ts,
        srev
    ])?;
    Ok(true)
}

fn merge_node_comment_wire(tx: &mut DbTx<'_>, w: &NodeCommentWire) -> Result<bool> {
    id::observe_id(w.id);
    id::observe_id(w.node_id);
    if let Some(c) = w.resolved_by_commit_id {
        id::observe_id(c);
    }
    tx.observe_hlc(&w.hlc_ts)?;
    let existing_ts: Option<String> = tx
        .prepare_cached("SELECT hlc_ts FROM node_comments WHERE id=?1")?
        .query_row([w.id], |r| r.get(0))
        .optional()?;
    if let Some(cur_ts) = existing_ts
        && cur_ts.as_str() >= w.hlc_ts.as_str()
    {
        return Ok(false);
    }
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "INSERT INTO node_comments(
            id, node_id, author, anchor_json, body, status, reply,
            resolved_by_commit_id, created_at, updated_at, deleted, hlc_ts, sync_rev
         ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)
         ON CONFLICT(id) DO UPDATE SET
            author=excluded.author, anchor_json=excluded.anchor_json, body=excluded.body,
            status=excluded.status, reply=excluded.reply,
            resolved_by_commit_id=excluded.resolved_by_commit_id,
            updated_at=excluded.updated_at, deleted=excluded.deleted,
            hlc_ts=excluded.hlc_ts, sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        w.id,
        w.node_id,
        &w.author,
        &w.anchor_json,
        &w.body,
        &w.status,
        &w.reply,
        w.resolved_by_commit_id,
        w.created_at,
        w.updated_at,
        i64::from(w.deleted),
        &w.hlc_ts,
        srev
    ])?;
    Ok(true)
}

fn merge_artifact_snapshot_wire(tx: &mut DbTx<'_>, w: &ArtifactSnapshotWire) -> Result<bool> {
    id::observe_id(w.id);
    id::observe_id(w.node_id);
    if let Some(c) = w.commit_id {
        id::observe_id(c);
    }
    if let Some(b) = w.branch_id {
        id::observe_id(b);
    }
    let srev = next_catalog_rev(tx.conn)?;
    let ins = tx
        .prepare_cached(
            "INSERT INTO artifact_snapshots(
                id, node_id, version, commit_id, branch_id, label, manifest_json, created_at, sync_rev
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
             ON CONFLICT(id) DO NOTHING",
        )?
        .execute(params![
            w.id, w.node_id, w.version, w.commit_id, w.branch_id, &w.label, &w.manifest_json,
            w.created_at, srev
        ])?;
    Ok(ins > 0)
}

fn merge_canvas_link_wire(tx: &mut DbTx<'_>, w: &CanvasLinkWire) -> Result<bool> {
    tx.observe_hlc(&w.hlc_ts)?;
    let existing_ts: Option<String> = tx
        .prepare_cached("SELECT hlc_ts FROM canvas_links WHERE from_id=?1 AND to_id=?2")?
        .query_row(params![&w.from_id, &w.to_id], |r| r.get(0))
        .optional()?;
    if let Some(cur_ts) = existing_ts
        && cur_ts.as_str() >= w.hlc_ts.as_str()
    {
        return Ok(false);
    }
    let srev = next_catalog_rev(tx.conn)?;
    tx.prepare_cached(
        "INSERT INTO canvas_links(from_id, to_id, label, deleted, hlc_ts, sync_rev)
         VALUES(?1,?2,?3,?4,?5,?6)
         ON CONFLICT(from_id, to_id) DO UPDATE SET
            label=excluded.label, deleted=excluded.deleted,
            hlc_ts=excluded.hlc_ts, sync_rev=excluded.sync_rev",
    )?
    .execute(params![
        &w.from_id,
        &w.to_id,
        &w.label,
        i64::from(w.deleted),
        &w.hlc_ts,
        srev
    ])?;
    Ok(true)
}

pub fn apply_catalog_delta(
    tx: &mut DbTx<'_>,
    delta: &CatalogDelta,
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
                mark_cat(merge_extension_wire(tx, e)?);
            }
            for f in &delta.extension_files {
                mark_cat(merge_extension_file_wire(tx, f)?);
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
        if sender_scopes.sessions_write {
            for br in &delta.branches {
                if !br.deleted {
                    out.resync_graph = true;
                }
                match merge_branch_wire(tx, br)? {
                    BranchMergeResult::Unchanged => {}
                    BranchMergeResult::Updated {
                        deleted,
                        head_switched,
                    } => {
                        out.changed = true;
                        if deleted {
                            out.deleted_branches.insert(br.id);
                        } else {
                            out.changed_branches.insert(br.id);
                            if head_switched {
                                out.switched_branches.insert(br.id);
                            }
                        }
                    }
                }
            }
            for ve in &delta.vfs_entries {
                if merge_vfs_entry_wire(tx, ve)? {
                    out.changed = true;
                    out.notify_catalog = true;
                }
            }
            for cn in &delta.canvas_nodes {
                if merge_canvas_node_wire(tx, cn)? {
                    out.changed = true;
                    out.notify_catalog = true;
                }
            }
            for nc in &delta.node_comments {
                if merge_node_comment_wire(tx, nc)? {
                    out.changed = true;
                    out.notify_catalog = true;
                }
            }
            for snap in &delta.artifact_snapshots {
                if merge_artifact_snapshot_wire(tx, snap)? {
                    out.changed = true;
                    out.notify_catalog = true;
                }
            }
            for lnk in &delta.canvas_links {
                if merge_canvas_link_wire(tx, lnk)? {
                    out.changed = true;
                    out.notify_catalog = true;
                }
            }
            let mut origin_ok_cache: HashMap<String, bool> = HashMap::new();
            let mut origin_allowed = |conn: &Connection, origin: &str| -> Result<bool> {
                if let Some(&allowed) = origin_ok_cache.get(origin) {
                    return Ok(allowed);
                }
                let allowed =
                    crate::cluster::gov::node_can_write_data(conn, origin, |d| d.sessions_write)?;
                origin_ok_cache.insert(origin.to_owned(), allowed);
                Ok(allowed)
            };
            if let [call] = delta.calls.as_slice()
                && delta.calls_vector.is_empty()
            {
                if origin_allowed(tx.conn, &call.origin_node_id)? {
                    out.changed |= merge_llm_call_wire(tx, call)?;
                }
            } else {
                let mut maxima: BTreeMap<&str, i64> = BTreeMap::new();
                for (origin, &seq) in &delta.calls_vector {
                    if origin_allowed(tx.conn, origin)? {
                        maxima.insert(origin.as_str(), seq);
                    }
                }
                for call in &delta.calls {
                    if !origin_allowed(tx.conn, &call.origin_node_id)? {
                        continue;
                    }
                    out.changed |= merge_llm_call_row(tx, call)?;
                    let max = maxima.entry(&call.origin_node_id).or_default();
                    *max = (*max).max(call.origin_seq);
                }
                for (origin, seq) in maxima {
                    advance_vector(tx, CALLS_SCOPE, origin, seq)?;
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
    Branch(BranchId),
    VfsEntry(String),
    CanvasNode(CanvasNodeId),
    NodeComment(NodeCommentId),
    ArtifactSnapshot(ArtifactSnapshotId),
    CanvasLink(String, String),
}

fn canvas_node_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<CanvasNodeWire> {
    from_row_fields!(
        r,
        CanvasNodeWire {
            id,
            kind,
            title,
            title_ts,
            data_json,
            data_ts,
            rev,
            x,
            y,
            w,
            h,
            collapsed: |r: &rusqlite::Row<'_>, i| Ok(r.get::<_, i64>(i)? != 0),
            color,
            layout_ts,
            created_at,
            updated_at,
            deleted: |r: &rusqlite::Row<'_>, i| Ok(r.get::<_, i64>(i)? != 0),
            deleted_ts,
            sync_rev
        }
    )
}

fn node_comment_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<NodeCommentWire> {
    from_row_fields!(
        r,
        NodeCommentWire {
            id,
            node_id,
            author,
            anchor_json,
            body,
            status,
            reply,
            resolved_by_commit_id,
            created_at,
            updated_at,
            deleted: |r: &rusqlite::Row<'_>, i| Ok(r.get::<_, i64>(i)? != 0),
            hlc_ts,
            sync_rev
        }
    )
}

fn artifact_snapshot_wire_from_row(
    r: &rusqlite::Row<'_>,
) -> rusqlite::Result<ArtifactSnapshotWire> {
    from_row_fields!(
        r,
        ArtifactSnapshotWire {
            id,
            node_id,
            version,
            commit_id,
            branch_id,
            label,
            manifest_json,
            created_at,
            sync_rev
        }
    )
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
            enabled_default,
            pin_node_id,
            config_json,
            deleted,
            hlc_ts,
            sync_rev
        }
    )
}

fn branch_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<BranchWire> {
    from_row_fields!(
        r,
        BranchWire {
            id,
            title,
            title_ts,
            created_at,
            updated_at,
            status,
            last_error: |r: &rusqlite::Row<'_>, i| Ok(crate::calls::truncate_utf8(
                &r.get::<_, String>(i)?,
                crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES,
            )),
            status_ts,
            model_id,
            reasoning_effort,
            cache_ttl,
            selection_ts,
            extensions_json,
            extensions_ts,
            head_commit_id,
            head_ts,
            deleted,
            sync_rev
        }
    )
}

fn call_wire_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<LlmCallWire> {
    from_row_fields!(
        r,
        LlmCallWire {
            id,
            branch_id,
            model_id,
            reasoning_effort,
            cache_ttl,
            input_end_position,
            input_head,
            started_at,
            finished_at,
            status,
            upstream_response_id: |r: &rusqlite::Row<'_>, i| Ok(crate::calls::clamp_response_id(
                r.get(i)?
            )),
            http_status,
            error_summary: |r: &rusqlite::Row<'_>, i| Ok(r.get::<_, Option<String>>(i)?.map(|s| {
                crate::calls::truncate_utf8(&s, crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES)
            })),
            raw_usage: |r: &rusqlite::Row<'_>, i| Ok(crate::calls::clamp_raw_usage_str(r.get(i)?)),
            input_uncached_tokens,
            cache_read_tokens,
            cache_write_tokens,
            cache_write_1h_tokens,
            output_tokens,
            pricing_snapshot,
            cost_nano_usd,
            request_bytes,
            response_bytes,
            ttfb_ms,
            ttft_ms,
            reasoning_tokens,
            retry_count: |r: &rusqlite::Row<'_>, i| Ok(Some(r.get(i)?)),
            metrics: |r: &rusqlite::Row<'_>, i| Ok(crate::calls::clamp_metrics_str(r.get(i)?)),
            origin_node_id,
            origin_seq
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
    remote_calls_vector: &BTreeMap<String, i64>,
    peer_scopes: &crate::cluster::gov::DataScopes,
) -> Result<CatalogDelta> {
    let db_epoch: String =
        conn.query_row("SELECT db_epoch FROM local_node WHERE id=1", [], |r| {
            r.get(0)
        })?;
    let head_rev = current_catalog_rev(conn)?;
    if !peer_scopes.any_read() {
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
            "SELECT f.ext_id, f.path, f.sync_rev, length(f.content) + 256
             FROM extension_files f JOIN extensions e ON e.id = f.ext_id AND e.scope = 'cluster'
             WHERE f.sync_rev > ?1 ORDER BY f.sync_rev ASC, f.ext_id ASC, f.path ASC LIMIT (?2+0)",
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
                "SELECT ext_id, key, sync_rev, octet_length(value_json) + 256
                 FROM ext_kv WHERE sync_rev > ?1 ORDER BY sync_rev ASC, ext_id ASC, key ASC LIMIT (?2+0)"
            ),
            |r| Ok(CatalogMeta { sync_rev: r.get(2)?, est_bytes: est_wire_bytes(r.get(3)?, 256, 2, 192), key: CatalogKey::ExtKv(r.get(0)?, r.get(1)?) }),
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

    if peer_scopes.sessions_read {
        push_cat(
            "SELECT path, sync_rev, byte_len + 256
             FROM vfs_entries WHERE sync_rev > ?1 ORDER BY sync_rev ASC, path ASC LIMIT (?2+0)",
            |r| {
                Ok(CatalogMeta {
                    sync_rev: r.get(1)?,
                    est_bytes: est_wire_bytes(r.get(2)?, 512, 1, 256),
                    key: CatalogKey::VfsEntry(r.get(0)?),
                })
            },
        )?;
        push_cat(
            size_sql!(
                has_octet_length,
                "SELECT id, sync_rev, octet_length(title) + octet_length(data_json) + 384
                 FROM canvas_nodes WHERE sync_rev > ?1 ORDER BY sync_rev ASC, id ASC LIMIT (?2+0)"
            ),
            |r| {
                Ok(CatalogMeta {
                    sync_rev: r.get(1)?,
                    est_bytes: est_wire_bytes(r.get(2)?, 512, 2, 256),
                    key: CatalogKey::CanvasNode(r.get(0)?),
                })
            },
        )?;
        push_cat(
            size_sql!(
                has_octet_length,
                "SELECT id, sync_rev, octet_length(anchor_json) + octet_length(body) + octet_length(reply) + 256
                 FROM node_comments WHERE sync_rev > ?1 ORDER BY sync_rev ASC, id ASC LIMIT (?2+0)"
            ),
            |r| {
                Ok(CatalogMeta {
                    sync_rev: r.get(1)?,
                    est_bytes: est_wire_bytes(r.get(2)?, 256, 2, 192),
                    key: CatalogKey::NodeComment(r.get(0)?),
                })
            },
        )?;
        push_cat(
            size_sql!(
                has_octet_length,
                "SELECT id, sync_rev, octet_length(manifest_json) + octet_length(label) + 256
                 FROM artifact_snapshots WHERE sync_rev > ?1 ORDER BY sync_rev ASC, id ASC LIMIT (?2+0)"
            ),
            |r| {
                Ok(CatalogMeta {
                    sync_rev: r.get(1)?,
                    est_bytes: est_wire_bytes(r.get(2)?, 256, 2, 192),
                    key: CatalogKey::ArtifactSnapshot(r.get(0)?),
                })
            },
        )?;
        push_cat(
            size_sql!(
                has_octet_length,
                "SELECT from_id, to_id, sync_rev, octet_length(label) + 192
                 FROM canvas_links WHERE sync_rev > ?1 ORDER BY sync_rev ASC, from_id ASC, to_id ASC LIMIT (?2+0)"
            ),
            |r| {
                Ok(CatalogMeta {
                    sync_rev: r.get(2)?,
                    est_bytes: est_wire_bytes(r.get(3)?, 192, 2, 128),
                    key: CatalogKey::CanvasLink(r.get(0)?, r.get(1)?),
                })
            },
        )?;
        push_catalog_metas(
            conn,
            size_sql!(
                has_octet_length,
                "SELECT id, sync_rev, octet_length(title) + min(octet_length(last_error), ?1)
                        + coalesce(octet_length(reasoning_effort), 0) + 512
                 FROM branches WHERE sync_rev > ?2 ORDER BY sync_rev ASC, id ASC LIMIT (?3+0)"
            ),
            params![
                crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES as i64,
                since_rev,
                DELTA_PAGE_LIMIT as i64
            ],
            |r| {
                Ok(CatalogMeta {
                    sync_rev: r.get(1)?,
                    est_bytes: est_wire_bytes(r.get(2)?, 512, 2, 512),
                    key: CatalogKey::Branch(r.get(0)?),
                })
            },
            &mut metas,
            &mut safe_ceiling,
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
    let total_rows = metas.len();
    let mut providers = Vec::new();
    let mut models = Vec::new();
    let mut servers = Vec::new();
    let mut extensions = Vec::new();
    let mut ext_files = Vec::new();
    let mut ext_kvs = Vec::new();
    let mut branches = Vec::new();
    let mut vfs_paths = Vec::new();
    let mut canvas_nodes = Vec::new();
    let mut node_comments = Vec::new();
    let mut artifact_snapshots = Vec::new();
    let mut canvas_links = Vec::new();
    for (idx, meta) in metas.into_iter().enumerate() {
        if idx > 0 && total_bytes.saturating_add(meta.est_bytes) > MAX_DELTA_BYTES {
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
            CatalogKey::Branch(id) => branches.push(id),
            CatalogKey::VfsEntry(p) => vfs_paths.push(p),
            CatalogKey::CanvasNode(id) => canvas_nodes.push(id),
            CatalogKey::NodeComment(id) => node_comments.push(id),
            CatalogKey::ArtifactSnapshot(id) => artifact_snapshots.push(id),
            CatalogKey::CanvasLink(a, b) => canvas_links.push((a, b)),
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
        "SELECT e.id, content_hash, manifest_json, enabled_default, pin_node_id, config_json, deleted, hlc_ts, sync_rev, j.key
         FROM json_each(?1) j CROSS JOIN extensions e WHERE e.id=j.value AND e.scope='cluster'",
        &extensions,
        extension_wire_from_row,
    )?;
    delta.extension_files = load_pair_rows(
        conn,
        "SELECT ext_id, path, content, deleted, hlc_ts, sync_rev FROM extension_files WHERE ext_id=?1 AND path=?2",
        ext_files,
        |r| {
            from_row_fields!(
                r,
                ExtensionFileWire {
                    ext_id,
                    path,
                    content,
                    deleted,
                    hlc_ts,
                    sync_rev
                }
            )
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
    delta.branches = page_rows(
        conn,
        branch_wire_sql!(
            ", j.key FROM json_each(?1) j CROSS JOIN branches WHERE branches.id=j.value"
        ),
        &branches,
        branch_wire_from_row,
    )?;
    if !vfs_paths.is_empty() {
        let mut stmt = conn.prepare_cached(
            "SELECT e.path, e.entry_type, e.mime_type, e.content_hash, e.byte_len, e.rev,
                    e.updated_at, e.deleted, e.hlc_ts, e.sync_rev, b.data
             FROM vfs_entries e
             LEFT JOIN vfs_blobs b ON b.content_hash = e.content_hash
             WHERE e.path = ?1",
        )?;
        for p in vfs_paths {
            if let Some(row) = stmt
                .query_row([&p], |r| {
                    let hash_vec: Option<Vec<u8>> = r.get(3)?;
                    let content_hash = hash_vec.and_then(|v| <[u8; 32]>::try_from(v).ok());
                    let deleted = r.get::<_, i64>(7)? != 0;
                    let data: Option<Vec<u8>> = if deleted { None } else { r.get(10)? };
                    Ok(VfsEntryWire {
                        path: r.get(0)?,
                        entry_type: r.get(1)?,
                        mime_type: r.get(2)?,
                        content_hash,
                        byte_len: r.get(4)?,
                        rev: r.get(5)?,
                        updated_at: r.get(6)?,
                        deleted,
                        hlc_ts: r.get(8)?,
                        sync_rev: r.get(9)?,
                        data,
                    })
                })
                .optional()?
            {
                delta.vfs_entries.push(row);
            }
        }
    }
    delta.canvas_nodes = page_rows(
        conn,
        "SELECT canvas_nodes.id, kind, title, title_ts, data_json, data_ts, rev, x, y, w, h,
                collapsed, color, layout_ts, created_at, updated_at, deleted, deleted_ts, sync_rev, j.key
         FROM json_each(?1) j CROSS JOIN canvas_nodes WHERE canvas_nodes.id=j.value",
        &canvas_nodes,
        canvas_node_wire_from_row,
    )?;
    delta.node_comments = page_rows(
        conn,
        "SELECT node_comments.id, node_id, author, anchor_json, body, status, reply,
                resolved_by_commit_id, created_at, updated_at, deleted, hlc_ts, sync_rev, j.key
         FROM json_each(?1) j CROSS JOIN node_comments WHERE node_comments.id=j.value",
        &node_comments,
        node_comment_wire_from_row,
    )?;
    delta.artifact_snapshots = page_rows(
        conn,
        "SELECT artifact_snapshots.id, node_id, version, commit_id, branch_id, label,
                manifest_json, created_at, sync_rev, j.key
         FROM json_each(?1) j CROSS JOIN artifact_snapshots WHERE artifact_snapshots.id=j.value",
        &artifact_snapshots,
        artifact_snapshot_wire_from_row,
    )?;
    delta.canvas_links = load_pair_rows(
        conn,
        "SELECT from_id, to_id, label, deleted, hlc_ts, sync_rev FROM canvas_links WHERE from_id=?1 AND to_id=?2",
        canvas_links,
        |r| {
            from_row_fields!(
                r,
                CanvasLinkWire {
                    from_id,
                    to_id,
                    label,
                    deleted: |r: &rusqlite::Row<'_>, i| Ok(r.get::<_, i64>(i)? != 0),
                    hlc_ts,
                    sync_rev
                }
            )
        },
    )?;

    if delta.providers.is_empty()
        && delta.models.is_empty()
        && delta.mcp_servers.is_empty()
        && delta.extensions.is_empty()
        && delta.extension_files.is_empty()
        && delta.ext_kv.is_empty()
        && delta.branches.is_empty()
        && delta.vfs_entries.is_empty()
        && delta.canvas_nodes.is_empty()
        && delta.node_comments.is_empty()
        && delta.artifact_snapshots.is_empty()
        && delta.canvas_links.is_empty()
    {
        delta.next_rev = head_rev;
    } else if !delta.has_more && total_rows > 0 {
        delta.next_rev = delta.next_rev.max(head_rev);
    }

    if !peer_scopes.sessions_read {
        return Ok(delta);
    }

    let local_calls_vec = read_vector(conn, CALLS_SCOPE)?;
    let mut call_meta_stmt = conn.prepare_cached(size_sql!(
        has_octet_length,
        "SELECT id, origin_seq,
                min(coalesce(octet_length(raw_usage), 0), ?1)
                + min(coalesce(octet_length(error_summary), 0), ?2)
                + min(coalesce(octet_length(upstream_response_id), 0), ?3)
                + min(coalesce(octet_length(metrics), 0), ?4)
                + coalesce(octet_length(reasoning_effort), 0)
                + octet_length(origin_node_id)
                + coalesce(octet_length(pricing_snapshot), 0) + 320
         FROM llm_calls
         WHERE origin_node_id = ?5 AND origin_seq > ?6
         ORDER BY origin_seq ASC, id ASC LIMIT (?7+0)"
    ))?;

    for (origin_node_id, local_max) in local_calls_vec {
        let remote_seq = remote_calls_vector
            .get(&origin_node_id)
            .copied()
            .unwrap_or(0);
        if local_max <= remote_seq {
            continue;
        }
        if total_bytes >= MAX_DELTA_BYTES {
            delta.has_more = true;
            break;
        }
        let batch = call_meta_stmt
            .query_map(
                params![
                    crate::calls::MAX_STORED_RAW_USAGE_BYTES as i64,
                    crate::calls::MAX_STORED_ERROR_SUMMARY_BYTES as i64,
                    crate::calls::MAX_STORED_RESPONSE_ID_BYTES as i64,
                    crate::calls::MAX_STORED_METRICS_BYTES as i64,
                    &origin_node_id,
                    remote_seq,
                    DELTA_PAGE_LIMIT as i64
                ],
                |r| {
                    let raw_bytes: i64 = r.get(2)?;
                    Ok((
                        r.get::<_, CallId>(0)?,
                        r.get::<_, i64>(1)?,
                        usize::try_from(raw_bytes)
                            .unwrap_or(256)
                            .saturating_mul(2)
                            .saturating_add(256),
                    ))
                },
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let saturated = batch.len() == DELTA_PAGE_LIMIT;
        let mut last_seq = remote_seq;
        let mut broke_early = false;
        let mut selected_calls = Vec::new();
        for (cid, seq, approx) in batch {
            if total_bytes > 0 && total_bytes.saturating_add(approx) > MAX_DELTA_BYTES {
                delta.has_more = true;
                broke_early = true;
                break;
            }
            total_bytes += approx;
            last_seq = last_seq.max(seq);
            selected_calls.push(cid);
        }
        delta.calls.extend(page_rows(
            conn,
            "SELECT llm_calls.id, branch_id, model_id, reasoning_effort, cache_ttl, input_end_position, input_head,
                started_at, finished_at, status, upstream_response_id, http_status,
                error_summary, raw_usage, input_uncached_tokens, cache_read_tokens,
                cache_write_tokens, cache_write_1h_tokens, output_tokens, pricing_snapshot, cost_nano_usd,
                request_bytes, response_bytes, ttfb_ms, ttft_ms, reasoning_tokens,
                retry_count, metrics, origin_node_id, origin_seq, j.key
         FROM json_each(?1) j CROSS JOIN llm_calls WHERE llm_calls.id=j.value",
            &selected_calls,
            call_wire_from_row,
        )?);
        if !broke_early && !saturated {
            last_seq = local_max;
        } else if saturated {
            delta.has_more = true;
        }
        if last_seq > remote_seq {
            delta.calls_vector.insert(origin_node_id, last_seq);
        }
    }

    Ok(delta)
}
