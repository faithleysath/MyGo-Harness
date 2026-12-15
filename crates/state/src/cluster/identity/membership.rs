use super::peers::upsert_peer;
use super::{
    EntryRename, JoinOutcome, JoinRenames, LocalNode, MAX_ENTITY_NAME_BYTES, MAX_NODE_TAG_BYTES,
    NameRename, NamedEntry, OccupiedNames, load_local_node, validate_peer_fields,
};
use crate::{
    Error, Result,
    cluster::gov,
    store::{Db, DbTx},
};
use mygo_trust::{acl::DataScopes, gov::Verified, identity::PeerInfo};
use rusqlite::{Connection, params};
use std::collections::{HashMap, HashSet};

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].trim_end()
}

fn format_suffixed_name(base: &str, suffix: &str, max_bytes: usize) -> String {
    let budget = max_bytes.saturating_sub(suffix.len());
    let prefix = truncate_utf8_bytes(base, budget);
    if prefix.is_empty() {
        suffix.trim_start().to_owned()
    } else {
        format!("{prefix}{suffix}")
    }
}

fn unique_node_name(base: &str, occupied: &HashSet<&str>) -> String {
    let mut n = 2usize;
    loop {
        let suffix = format!("-{n}");
        let candidate = format_suffixed_name(base, &suffix, MAX_ENTITY_NAME_BYTES);
        if !occupied.contains(candidate.as_str()) {
            return candidate;
        }
        n += 1;
    }
}

fn unique_scoped_name(base: &str, node_name: &str, taken: &HashSet<String>) -> String {
    let tag = truncate_utf8_bytes(node_name, MAX_NODE_TAG_BYTES);
    let first_suffix = format!(" ({tag})");
    let first = format_suffixed_name(base, &first_suffix, MAX_ENTITY_NAME_BYTES);
    if !taken.contains(&first) {
        return first;
    }
    let mut n = 2usize;
    loop {
        let suffix = format!(" ({tag})-{n}");
        let candidate = format_suffixed_name(base, &suffix, MAX_ENTITY_NAME_BYTES);
        if !taken.contains(&candidate) {
            return candidate;
        }
        n += 1;
    }
}

pub(crate) fn collect_occupied_names(
    conn: &Connection,
    exclude_node_id: &str,
    include_catalog: bool,
    include_secrets: bool,
) -> Result<OccupiedNames> {
    let mut nodes =
        vec![conn.query_row("SELECT name FROM local_node WHERE id=1", [], |r| r.get(0))?];
    {
        let mut stmt = conn.prepare_cached("SELECT name FROM cluster_peers WHERE node_id != ?1")?;
        let rows = stmt.query_map([exclude_node_id], |r| r.get::<_, String>(0))?;
        for row in rows {
            nodes.push(row?);
        }
    }
    let mut providers = Vec::new();
    if include_catalog {
        let mut stmt = conn.prepare_cached(
            "SELECT p.id,p.name FROM llm_providers p WHERE p.archived_at IS NULL AND EXISTS (
                 SELECT 1 FROM sync_digests d WHERE d.scope='catalog'
                 AND d.item_key=json_array('llm_providers',p.id)) ORDER BY p.id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(NamedEntry {
                id: r.get(0)?,
                name: r.get(1)?,
            })
        })?;
        for row in rows {
            providers.push(row?);
        }
    }
    let mut mcp_servers = Vec::new();
    if include_secrets {
        let mut stmt = conn.prepare_cached(
            "SELECT m.id,m.name FROM mcp_servers m WHERE m.shared=1 AND m.deleted=0 AND EXISTS (
                 SELECT 1 FROM sync_digests d WHERE d.scope='secrets'
                 AND d.item_key=json_array('mcp_servers',m.id)) ORDER BY m.id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(NamedEntry {
                id: r.get(0)?,
                name: r.get(1)?,
            })
        })?;
        for row in rows {
            mcp_servers.push(row?);
        }
    }
    Ok(OccupiedNames {
        nodes,
        providers,
        mcp_servers,
    })
}

fn resolve_entity_collisions<T>(
    local_items: Vec<(String, String, T)>,
    remote_occupied: &[NamedEntry],
    node_name: &str,
    mut on_rename: impl FnMut(&str, &str, T) -> Result<()>,
) -> Result<Vec<EntryRename>> {
    if local_items.is_empty() || remote_occupied.is_empty() {
        return Ok(Vec::new());
    }
    let mut remote_by_name: HashMap<&str, HashSet<&str>> = HashMap::new();
    let mut taken: HashSet<String> = HashSet::new();
    for entry in remote_occupied {
        remote_by_name
            .entry(entry.name.as_str())
            .or_default()
            .insert(entry.id.as_str());
        taken.insert(entry.name.clone());
    }
    for (_, name, _) in &local_items {
        taken.insert(name.clone());
    }
    let mut renames = Vec::new();
    for (id, name, extra) in local_items {
        let collides = remote_by_name
            .get(name.as_str())
            .is_some_and(|ids| ids.iter().any(|rid| *rid != id.as_str()));
        if !collides {
            continue;
        }
        let new_name = unique_scoped_name(&name, node_name, &taken);
        taken.insert(new_name.clone());
        on_rename(&id, &new_name, extra)?;
        renames.push(EntryRename {
            id,
            from: name,
            to: new_name,
        });
    }
    Ok(renames)
}

fn resolve_join_collisions(
    tx: &mut DbTx<'_>,
    local: &mut LocalNode,
    occupied: &OccupiedNames,
) -> Result<JoinRenames> {
    let mut renamed = JoinRenames::default();

    // 1. Disambiguate newcomer node name first so catalog/MCP suffixes carry the final node name.
    let occupied_nodes: HashSet<&str> = occupied.nodes.iter().map(String::as_str).collect();
    if occupied_nodes.contains(local.name.as_str()) {
        let new_name = unique_node_name(&local.name, &occupied_nodes);
        let next_meta_seq = local.meta_seq + 1;
        tx.conn.execute(
            "UPDATE local_node SET name=?1, meta_seq=?2 WHERE id=1",
            params![new_name, next_meta_seq],
        )?;
        renamed.node = Some(NameRename {
            from: local.name.clone(),
            to: new_name.clone(),
        });
        local.name = new_name;
        local.meta_seq = next_meta_seq;
    }

    // 2. Disambiguate active LLM providers whose name collides with a different remote provider ID.
    let local_providers: Vec<(String, String, ())> = tx
        .conn
        .prepare_cached("SELECT id, name FROM llm_providers WHERE archived_at IS NULL ORDER BY id")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, ())))?
        .collect::<rusqlite::Result<_>>()?;
    renamed.providers = resolve_entity_collisions(
        local_providers,
        &occupied.providers,
        &local.name,
        |id, new_name, ()| {
            let ts = tx.tick_hlc()?;

            tx.conn.execute(
                "UPDATE llm_providers SET name=?2, hlc_ts=?3 WHERE id=?1",
                params![id, new_name, ts],
            )?;
            tx.stage_catalog();
            Ok(())
        },
    )?;

    // 3. Disambiguate non-deleted MCP servers (both shared and local-only) against incoming shared MCPs.
    let local_mcps: Vec<(String, String, bool)> = tx
        .conn
        .prepare_cached("SELECT id, name, shared FROM mcp_servers WHERE deleted = 0 ORDER BY id")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get::<_, i64>(2)? != 0)))?
        .collect::<rusqlite::Result<_>>()?;
    renamed.mcp_servers = resolve_entity_collisions(
        local_mcps,
        &occupied.mcp_servers,
        &local.name,
        |id, new_name, shared| {
            let ts = tx.tick_hlc()?;
            tx.conn.execute(
                "UPDATE mcp_servers SET name=?2, hlc_ts=?3, revision=revision+1 WHERE id=?1",
                params![id, new_name, ts],
            )?;
            if shared {
                tx.stage_catalog();
            }
            Ok(())
        },
    )?;

    Ok(renamed)
}

fn clear_cluster_state_tables(tx: &DbTx<'_>) -> Result<()> {
    crate::cluster::records::reset(tx)?;
    let conn = tx.conn;
    conn.execute("DELETE FROM cluster_membership", [])?;
    conn.execute("DELETE FROM cluster_peers", [])?;
    Ok(())
}

fn set_record_publication(
    tx: &DbTx<'_>,
    allowed: &DataScopes,
    import_existing: bool,
) -> Result<()> {
    let sessions = allowed.sessions_read && allowed.sessions_write;
    let scopes = [
        ("workspace", sessions),
        ("calls", sessions),
        ("catalog", allowed.catalog_read && allowed.catalog_write),
        ("secrets", allowed.secrets_read && allowed.secrets_write),
    ];
    let shared: Vec<_> = scopes
        .into_iter()
        .filter_map(|(scope, allowed)| (import_existing && allowed).then_some(scope))
        .collect();
    crate::cluster::records::initialize(tx, &shared)
}

fn apply_init_cluster(tx: &mut DbTx<'_>, genesis: Verified, import_existing: bool) -> Result<i64> {
    let cluster_id = mygo_trust::crypto::derive_cluster_id(&genesis.list().owner_pubkey)?;
    let local = load_local_node(tx.conn)?;
    if local.is_clustered() {
        return Err(Error::conflict(
            "node already belongs to a cluster; leave the current cluster first",
        ));
    }
    let next_gen = local.membership_gen + 1;
    clear_cluster_state_tables(tx)?;
    tx.execute(
        "UPDATE local_node SET cluster_id=?,membership_gen=? WHERE id=1",
        params![cluster_id, next_gen],
    )?;
    gov::install(tx, genesis)?;
    let self_gov = gov::active_peer(tx, &local.node_id)?;
    let allowed = tx.ceiling.apply_to_self_acl(&self_gov.acl).data;
    if allowed.sessions_write {
        crate::cluster::proofs::bind_local_records(tx)?;
    }
    set_record_publication(tx, &allowed, import_existing)?;
    tx.stage_gov();
    tx.stage_peers_changed();
    Ok(next_gen)
}

fn apply_join_cluster(tx: &mut DbTx<'_>, join: JoinCluster) -> Result<(i64, JoinOutcome)> {
    let JoinCluster {
        cluster_id,
        issuer_peer,
        bootstrap_peers,
        membership,
        occupied,
        force,
        import_existing,
    } = join;
    let ceiling = tx.ceiling;
    let mut local = load_local_node(tx.conn)?;
    if local.cluster_id == cluster_id {
        return Err(Error::conflict("cluster changed during admission"));
    }
    if local.is_clustered() && !force {
        return Err(Error::conflict(
            "node already belongs to another cluster; pass force=true to switch clusters",
        ));
    }
    let old_scopes = if import_existing {
        gov::self_effective_acl(tx, ceiling)?.data
    } else {
        DataScopes::none()
    };
    let next_gen = local.membership_gen + 1;
    clear_cluster_state_tables(tx)?;
    tx.execute(
        "UPDATE local_node SET cluster_id=?,membership_gen=? WHERE id=1",
        params![cluster_id, next_gen],
    )?;
    gov::install(tx, membership)?;
    local = load_local_node(tx)?;
    let self_gov = gov::active_peer(tx, &local.node_id)?;
    gov::active_peer(tx, &issuer_peer.node_id)?;
    let renamed = {
        let effective = ceiling.apply_to_self_acl(&self_gov.acl).data;
        let renamed = if let Some(occ) = occupied {
            let scoped = OccupiedNames {
                nodes: occ.nodes,
                providers: if effective.catalog_read {
                    occ.providers
                } else {
                    Vec::new()
                },
                mcp_servers: if effective.secrets_read {
                    occ.mcp_servers
                } else {
                    Vec::new()
                },
            };
            resolve_join_collisions(tx, &mut local, &scoped)?
        } else {
            JoinRenames::default()
        };
        if effective.sessions_write {
            // Locally authored inputs can still be used on this node after a private join.
            crate::cluster::proofs::bind_local_records(tx)?;
        }
        let allowed = effective.intersect(&old_scopes);
        set_record_publication(tx, &allowed, import_existing)?;
        renamed
    };

    let now = mygo_base::utc::now_ms();
    upsert_peer(tx, &local.node_id, &issuer_peer, now, true)?;
    for bp in &bootstrap_peers {
        if bp.node_id != local.node_id
            && bp.node_id != issuer_peer.node_id
            && validate_peer_fields(bp).is_ok()
        {
            let _ = upsert_peer(tx, &local.node_id, bp, now, true);
        }
    }
    tx.stage_gov();
    tx.stage_peers_changed();
    Ok((
        next_gen,
        JoinOutcome {
            cluster_id,
            peer: issuer_peer,
            preset: self_gov.preset,
            acl: self_gov.acl,
            expires_at: self_gov.expires_at,
            renamed,
        },
    ))
}

fn apply_leave(tx: &mut DbTx<'_>) -> Result<(i64, LocalNode)> {
    let local = load_local_node(tx.conn)?;
    let next_gen = local.membership_gen + 1;
    clear_cluster_state_tables(tx)?;
    tx.conn.execute(
        "UPDATE local_node
         SET cluster_id='',membership_gen=?1 WHERE id=1",
        params![next_gen],
    )?;
    if local.is_clustered() {
        crate::cluster::proofs::bind_local_records(tx)?;
    }
    tx.stage_peers_changed();
    let updated = load_local_node(tx.conn)?;
    Ok((next_gen, updated))
}

pub struct JoinCluster {
    pub cluster_id: String,
    pub issuer_peer: PeerInfo,
    pub bootstrap_peers: Vec<PeerInfo>,
    pub membership: Verified,
    pub occupied: Option<OccupiedNames>,
    pub force: bool,
    pub import_existing: bool,
}

impl Db {
    pub async fn commit_genesis(
        &self,
        genesis: Verified,
        import_existing: bool,
        activate: impl FnOnce(i64) + Send + 'static,
    ) -> Result<()> {
        self.write(
            move |tx| apply_init_cluster(tx, genesis, import_existing),
            move |s, generation| {
                activate(generation);
                s.presence.clear_all_remote();
                s.publish_global("cluster.updated", serde_json::json!({}));
                Ok(())
            },
        )
        .await
    }

    pub async fn check_ticket_cluster(&self, cid_check: String, force: bool) -> Result<()> {
        self.call(move |s| {
            let local = load_local_node(&s.conn)?;
            if local.is_clustered() && local.cluster_id != cid_check && !force {
                return Err(Error::conflict(
                    "node already belongs to another cluster; pass force=true to switch clusters",
                ));
            }
            Ok(())
        })
        .await
    }

    pub async fn current_join_outcome(
        &self,
        peer: PeerInfo,
        bootstrap: Vec<PeerInfo>,
        generation: i64,
    ) -> Result<JoinOutcome> {
        self.call(move |s| {
            s.transaction(|tx| {
                super::assert_membership_gen(tx, generation)?;
                let local = load_local_node(tx)?;
                let me = gov::active_peer(tx, &local.node_id)?;
                gov::active_peer(tx, &peer.node_id)?;
                let now = mygo_base::utc::now_ms();
                upsert_peer(tx, &local.node_id, &peer, now, true)?;
                for bp in bootstrap {
                    upsert_peer(tx, &local.node_id, &bp, now, false)?;
                }
                Ok(JoinOutcome {
                    cluster_id: local.cluster_id,
                    peer,
                    preset: me.preset,
                    acl: me.acl,
                    expires_at: me.expires_at,
                    renamed: JoinRenames::default(),
                })
            })
        })
        .await
    }
    pub async fn join_cluster(&self, join: JoinCluster) -> Result<(i64, JoinOutcome)> {
        self.write(
            move |tx| apply_join_cluster(tx, join),
            move |s, (next_gen, outcome)| {
                s.presence.clear_all_remote();
                if !outcome.renamed.providers.is_empty() {
                    s.publish_global("catalog.updated", serde_json::json!({}));
                }
                for r in &outcome.renamed.mcp_servers {
                    s.publish_global("mcp.updated", serde_json::json!({ "id": r.id }));
                }
                s.publish_global("cluster.updated", serde_json::json!({}));
                Ok((next_gen, outcome))
            },
        )
        .await
    }

    pub async fn leave_cluster(&self) -> Result<(i64, LocalNode)> {
        self.write(apply_leave, move |s, res| {
            s.presence.clear_all_remote();
            s.publish_global("cluster.updated", serde_json::json!({}));
            Ok(res)
        })
        .await
    }
}
