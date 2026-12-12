use super::peers::upsert_peer;
use super::{
    EntryRename, JoinOutcome, JoinRenames, LocalNode, MAX_ENTITY_NAME_BYTES, MAX_NODE_TAG_BYTES,
    NameRename, NamedEntry, OccupiedNames, PeerInfo, load_local_node, validate_peer_fields,
};
use crate::{
    Error, Result,
    cluster::{
        crypto::TaggedPubKey,
        gov::{self, DataScopes, LocalAdminVaultRecord, VerifiedEvents},
    },
    store::{Db, DbTx},
};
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

pub fn collect_occupied_names(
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
                "UPDATE llm_providers SET name=?2, name_ts=?3 WHERE id=?1",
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
            if shared {
                tx.conn.execute(
                    "UPDATE mcp_servers SET name=?2, name_ts=?3, revision=revision+1 WHERE id=?1",
                    params![id, new_name, ts],
                )?;
                tx.stage_catalog();
            } else {
                tx.conn.execute(
                    "UPDATE mcp_servers SET name=?2, name_ts=?3, revision=revision+1 WHERE id=?1",
                    params![id, new_name, ts],
                )?;
            }
            Ok(())
        },
    )?;

    Ok(renamed)
}

fn clear_cluster_state_tables(tx: &DbTx<'_>) -> Result<()> {
    crate::cluster::records::reset(tx)?;
    let conn = tx.conn;
    for table in [
        "local_admin_vault",
        "gov_events",
        "gov_admins",
        "gov_nodes",
        "gov_consumed_tickets",
        "cluster_peers",
        "peer_gov_cursors",
    ] {
        conn.execute(&format!("DELETE FROM {table}"), [])?;
    }
    crate::store::mcp::oauth::clear_all_pending_refreshes(conn)?;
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

fn apply_init_cluster(
    tx: &mut DbTx<'_>,
    root_pubkey: &TaggedPubKey,
    admin_vault: LocalAdminVaultRecord,
    genesis_events: VerifiedEvents,
    import_existing: bool,
) -> Result<i64> {
    let cluster_id = &admin_vault.cluster_id;
    let local = load_local_node(tx.conn)?;
    if local.is_clustered() {
        return Err(Error::conflict(
            "node already belongs to a cluster; leave the current cluster first",
        ));
    }
    let next_gen = local.membership_gen + 1;
    clear_cluster_state_tables(tx)?;
    tx.conn.execute(
        "UPDATE local_node
         SET cluster_id=?1, root_pubkey_alg=?2, root_pubkey=?3,
             membership_gen=?4, gov_rev=0, effective_read_mask=0
         WHERE id=1",
        params![
            cluster_id,
            root_pubkey.alg as i64,
            root_pubkey.bytes,
            next_gen,
        ],
    )?;
    admin_vault.insert(tx)?;
    gov::insert_verified(tx, genesis_events)?;
    let self_gov = gov::load_gov_node(tx.conn, &local.node_id)?
        .filter(|n| n.is_active())
        .ok_or_else(|| Error::internal("genesis governance failed to admit local node"))?;
    tx.conn.execute(
        "UPDATE local_node SET effective_read_mask=?1 WHERE id=1",
        [self_gov.acl.data.read_mask()],
    )?;
    let allowed = tx.ceiling.apply_to_self_acl(&self_gov.acl).data;
    if allowed.sessions_write {
        crate::cluster::proofs::bind_local_records(tx)?;
    }
    set_record_publication(tx, &allowed, import_existing)?;
    tx.stage_gov();
    tx.stage_peers_changed();
    Ok(next_gen)
}

fn apply_join_cluster(tx: &mut DbTx<'_>, join: JoinCluster) -> Result<(bool, i64, JoinOutcome)> {
    let JoinCluster {
        cluster_id,
        root_pubkey,
        issuer_peer,
        bootstrap_peers,
        gov_events,
        occupied,
        force,
        import_existing,
    } = join;
    let ceiling = tx.ceiling;
    let mut local = load_local_node(tx.conn)?;
    let cluster_changed =
        local.cluster_id != cluster_id || local.root_pubkey.as_ref() != Some(&root_pubkey);
    if cluster_changed && local.is_clustered() && !force {
        return Err(Error::conflict(
            "node already belongs to another cluster; pass force=true to switch clusters",
        ));
    }
    let old_scopes = if cluster_changed && import_existing {
        gov::self_effective_acl(tx, ceiling)?.data
    } else {
        DataScopes::none()
    };
    let next_gen = if cluster_changed {
        let next_gen = local.membership_gen + 1;
        clear_cluster_state_tables(tx)?;
        tx.conn.execute(
            "UPDATE local_node
             SET cluster_id=?1, root_pubkey_alg=?2, root_pubkey=?3,
                 membership_gen=?4, gov_rev=0, effective_read_mask=0
             WHERE id=1",
            params![
                cluster_id,
                root_pubkey.alg as i64,
                root_pubkey.bytes,
                next_gen,
            ],
        )?;
        local.cluster_id = cluster_id.clone();
        local.root_pubkey = Some(root_pubkey.clone());
        local.membership_gen = next_gen;
        next_gen
    } else {
        local.membership_gen
    };

    gov::insert_verified(tx, gov_events)?;
    let self_gov = gov::load_gov_node(tx.conn, &local.node_id)?
        .filter(|n| {
            n.is_active()
                && n.node_pq_pubkey == local.node_pq_pubkey
                && n.iroh_endpoint_id == local.iroh_endpoint_id
        })
        .ok_or_else(|| Error::forbidden("governance log does not admit this node identity"))?;

    if !gov::load_gov_node(tx, &issuer_peer.node_id)?
        .is_some_and(|n| n.is_active() && n.iroh_endpoint_id == issuer_peer.iroh_endpoint_id)
    {
        return Err(Error::forbidden(
            "governance proof does not admit the issuer",
        ));
    }
    let renamed = if cluster_changed {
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
    } else {
        JoinRenames::default()
    };

    let now = crate::utc::now_ms();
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
        cluster_changed,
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
         SET cluster_id='', root_pubkey_alg=0, root_pubkey=X'',
             membership_gen=?1, gov_rev=0, effective_read_mask=0
         WHERE id=1",
        params![next_gen],
    )?;
    if local.is_clustered() {
        crate::cluster::proofs::bind_local_records(tx)?;
    }
    tx.stage_peers_changed();
    let updated = load_local_node(tx.conn)?;
    Ok((next_gen, updated))
}

pub(crate) struct JoinCluster {
    pub(crate) cluster_id: String,
    pub(crate) root_pubkey: TaggedPubKey,
    pub(crate) issuer_peer: PeerInfo,
    pub(crate) bootstrap_peers: Vec<PeerInfo>,
    pub(crate) gov_events: VerifiedEvents,
    pub(crate) occupied: Option<OccupiedNames>,
    pub(crate) force: bool,
    pub(crate) import_existing: bool,
}

impl Db {
    pub(crate) async fn prepare_genesis(&self) -> Result<(LocalNode, String, String, String)> {
        self.call(|s| {
            let local = load_local_node(&s.conn)?;
            if local.is_clustered() {
                return Err(Error::conflict(
                    "node already belongs to a cluster; leave the current cluster first",
                ));
            }
            s.transaction(|tx| {
                let t1 = tx.tick_hlc()?;
                let t2 = tx.tick_hlc()?;
                let t3 = tx.tick_hlc()?;
                Ok((local, t1, t2, t3))
            })
        })
        .await
    }

    // Creation installs transport membership before the next queued job can run.
    pub(crate) async fn commit_genesis(
        &self,
        vault: LocalAdminVaultRecord,
        root: TaggedPubKey,
        events: VerifiedEvents,
        import_existing: bool,
        activate: impl FnOnce(i64, TaggedPubKey) + Send + 'static,
    ) -> Result<()> {
        self.write(
            move |tx| {
                let generation = apply_init_cluster(tx, &root, vault, events, import_existing)?;
                Ok((generation, root))
            },
            move |s, (generation, root)| {
                activate(generation, root);
                s.presence.clear_all_remote();
                s.publish_global("cluster.updated", serde_json::json!({}));
                Ok(())
            },
        )
        .await
    }

    pub(crate) async fn check_ticket_cluster(&self, cid_check: String, force: bool) -> Result<()> {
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

    pub(crate) async fn join_cluster(&self, join: JoinCluster) -> Result<(bool, i64, JoinOutcome)> {
        self.write(
            move |tx| apply_join_cluster(tx, join),
            move |s, (changed, next_gen, outcome)| {
                if changed {
                    s.presence.clear_all_remote();
                }
                if !outcome.renamed.providers.is_empty() {
                    s.publish_global("catalog.updated", serde_json::json!({}));
                }
                for r in &outcome.renamed.mcp_servers {
                    s.publish_global("mcp.updated", serde_json::json!({ "id": r.id }));
                }
                s.publish_global("cluster.updated", serde_json::json!({}));
                Ok((changed, next_gen, outcome))
            },
        )
        .await
    }

    pub(crate) async fn leave_cluster(&self) -> Result<(i64, LocalNode)> {
        self.write(apply_leave, move |s, res| {
            s.presence.clear_all_remote();
            s.publish_global("cluster.updated", serde_json::json!({}));
            Ok(res)
        })
        .await
    }
}
