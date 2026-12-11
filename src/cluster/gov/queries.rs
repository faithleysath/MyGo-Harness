use super::acl::{
    AclPreset, CapPrimitives, CapScopes, DataScopes, ExecScopes, LocalCapCeiling, NodeAcl,
    NodeSelector,
};
use super::{
    GovAction, GovAdminRecord, GovDelta, GovNodeRecord, LocalAdminVaultRecord,
    MAX_GOV_EVENTS_PER_PAGE, MAX_GOV_PAGE_BYTES, SignedGovEvent,
};
use super::{GovEventBody, decode_gov_body};
use crate::cluster::crypto::TaggedSig;
use crate::{Error, Result, cluster::crypto::TaggedPubKey};
use rusqlite::{Connection, OptionalExtension, params};

pub fn next_gov_rev(conn: &Connection) -> Result<i64> {
    conn.query_row(
        "UPDATE local_node SET gov_rev = gov_rev + 1 WHERE id = 1 RETURNING gov_rev",
        [],
        |r| r.get(0),
    )
    .map_err(Into::into)
}

pub fn max_root_seq(conn: &Connection, cluster_id: &str) -> Result<u64> {
    let seq: i64 = conn.query_row(
        "SELECT coalesce(max(signer_seq), 0) FROM gov_events WHERE cluster_id=?1 AND signer_kind='root' AND signer_id='root'",
        [cluster_id],
        |r| r.get(0),
    )?;
    Ok(seq.max(0) as u64)
}

pub fn load_local_admin_vault(
    conn: &Connection,
    cluster_id: &str,
) -> Result<Option<LocalAdminVaultRecord>> {
    conn.prepare_cached(
        "SELECT admin_key_id, cluster_id, alg, public_key, vault_envelope, next_admin_seq, created_at
         FROM local_admin_vault WHERE cluster_id=?1 LIMIT 1",
    )?
    .query_row([cluster_id], |r| {
        let alg: i64 = r.get(2)?;
        let pk_bytes: Vec<u8> = r.get(3)?;
        let next_seq: i64 = r.get(5)?;
        Ok(LocalAdminVaultRecord {
            admin_key_id: r.get(0)?,
            cluster_id: r.get(1)?,
            public_key: TaggedPubKey {
                alg: alg as u8,
                bytes: pk_bytes,
            },
            vault_envelope: r.get(4)?,
            next_admin_seq: next_seq.max(1) as u64,
            created_at: r.get(6)?,
        })
    })
    .optional()
    .map_err(Into::into)
}

pub fn allocate_local_admin_seq(conn: &Connection, admin_key_id: &str) -> Result<u64> {
    let seq: i64 = conn.query_row(
        "UPDATE local_admin_vault SET next_admin_seq = next_admin_seq + 1
         WHERE admin_key_id=?1 RETURNING next_admin_seq - 1",
        [admin_key_id],
        |r| r.get(0),
    )?;
    Ok(seq.max(1) as u64)
}

pub(super) fn load_cluster_root_binding(
    conn: &Connection,
) -> Result<(String, Option<TaggedPubKey>, String, i64)> {
    conn.query_row(
        "SELECT cluster_id, root_pubkey_alg, root_pubkey, node_id, effective_read_mask
         FROM local_node WHERE id=1",
        [],
        |r| {
            let cid: String = r.get(0)?;
            let alg: i64 = r.get(1)?;
            let pk_bytes: Vec<u8> = r.get(2)?;
            let self_id: String = r.get(3)?;
            let read_mask: i64 = r.get(4)?;
            let pk = if cid.is_empty() {
                None
            } else {
                Some(TaggedPubKey {
                    alg: alg as u8,
                    bytes: pk_bytes,
                })
            };
            Ok((cid, pk, self_id, read_mask))
        },
    )
    .map_err(Into::into)
}

pub fn read_gov_delta(conn: &Connection, since_rev: i64) -> Result<GovDelta> {
    let (cluster_id, db_epoch): (String, String) = conn.query_row(
        "SELECT cluster_id, db_epoch FROM local_node WHERE id=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if cluster_id.is_empty() {
        return Ok(GovDelta {
            db_epoch,
            next_gov_rev: since_rev.max(0),
            has_more: false,
            events: Vec::new(),
        });
    }
    let mut stmt = conn.prepare_cached(
        "SELECT event_id, body_bytes, sig_alg, sig_bytes, sync_rev
         FROM gov_events
         WHERE cluster_id=?1 AND sync_rev > ?2
         ORDER BY sync_rev ASC, event_id ASC
         LIMIT ?3",
    )?;
    let mut rows = stmt.query(params![
        cluster_id,
        since_rev,
        (MAX_GOV_EVENTS_PER_PAGE + 1) as i64
    ])?;
    let mut events = Vec::new();
    let mut next_gov_rev = since_rev;
    let mut total_bytes = 0usize;
    let mut has_more = false;
    while let Some(r) = rows.next()? {
        let ev = signed_gov_event_from_row(r)?;
        let sync_rev: i64 = r.get(4)?;
        let est = ev.event_id.len() + ev.body_bytes.len() + ev.signature.bytes.len() + 32;
        if !events.is_empty()
            && (events.len() >= MAX_GOV_EVENTS_PER_PAGE || total_bytes + est > MAX_GOV_PAGE_BYTES)
        {
            has_more = true;
            break;
        }
        total_bytes += est;
        next_gov_rev = next_gov_rev.max(sync_rev);
        events.push(ev);
    }
    Ok(GovDelta {
        db_epoch,
        next_gov_rev,
        has_more,
        events,
    })
}

/// Fetch the winning inputs for each node field and their authority by indexed key.
/// Multiple changes to the same field cost one proof slot regardless of history length.
pub fn admission_proof(
    conn: &Connection,
    cluster_id: &str,
    nodes: &[&str],
) -> Result<Vec<SignedGovEvent>> {
    use std::collections::BTreeSet;
    if cluster_id.is_empty() {
        return Ok(Vec::new());
    }
    let mut ids = BTreeSet::<String>::new();
    let mut epochs = BTreeSet::from([1]);
    let mut subjects: BTreeSet<String> = nodes.iter().map(|id| (*id).to_owned()).collect();
    let (latest_id, latest) = {
        let mut stmt = conn.prepare_cached(
            "SELECT event_id,body_bytes FROM gov_events
            WHERE cluster_id=? AND signer_kind='root' AND signer_id='root'
            ORDER BY signer_seq DESC,event_id LIMIT 1",
        )?;
        let mut rows = stmt.query([cluster_id])?;
        stored_gov_body(
            rows.next()?
                .ok_or_else(|| Error::conflict("missing Root epoch"))?,
        )?
    };
    ids.insert(latest_id);
    // The epoch witness itself can introduce a node or an extension approval. Carry its
    // current state too, so an unrelated old admission or approval cannot revive on bootstrap.
    match latest.action {
        GovAction::AdmitNode { node_id, .. } => {
            subjects.insert(node_id);
        }
        GovAction::ExtApprove { ext_id, .. } | GovAction::ExtRevoke { ext_id, .. } => {
            ids.extend(
                conn.prepare_cached("SELECT last_event_id FROM gov_ext_approvals WHERE ext_id=?")?
                    .query_row([ext_id], |r| r.get::<_, String>(0))
                    .optional()?,
            );
        }
        _ => {}
    }
    let mut node = conn.prepare_cached("SELECT admit_event_id,acl_event_id,transport_event_id,last_event_id,root_admit_event_id,root_epoch,revoked,expires_at FROM gov_nodes WHERE node_id=?")?;
    for id in subjects {
        let mut rows = node.query([&id])?;
        let row = rows
            .next()?
            .ok_or_else(|| Error::conflict("missing admission proof subject"))?;
        if nodes.contains(&id.as_str())
            && (row.get::<_, bool>(6)?
                || row
                    .get::<_, Option<i64>>(7)?
                    .is_some_and(|t| t <= crate::utc::now_ms()))
        {
            return Err(Error::forbidden(
                "admission proof subject is revoked or expired",
            ));
        }
        for i in 0..5 {
            ids.extend(row.get::<_, Option<String>>(i)?);
        }
        epochs.insert(row.get(5)?);
    }
    let mut signer = conn.prepare_cached("SELECT a.granted_root_seq,a.revoked_root_seq FROM gov_events e JOIN gov_admins a ON a.admin_key_id=e.signer_id WHERE e.event_id=? AND e.signer_kind<>'root'")?;
    for id in &ids {
        if let Some((grant, revoke)) = signer
            .query_row([id], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, Option<i64>>(1)?))
            })
            .optional()?
        {
            epochs.insert(grant);
            epochs.extend(revoke);
        }
    }
    let mut root = conn.prepare_cached("SELECT event_id FROM gov_events WHERE cluster_id=? AND signer_kind='root' AND signer_id='root' AND signer_seq=? ORDER BY event_id LIMIT 1")?;
    for epoch in epochs.into_iter().filter(|&seq| seq > 0) {
        ids.insert(root.query_row((cluster_id, epoch), |r| r.get(0))?);
    }
    let mut event = conn.prepare_cached("SELECT event_id,body_bytes,sig_alg,sig_bytes FROM gov_events WHERE event_id=? AND cluster_id=?")?;
    ids.into_iter()
        .map(|id| Ok(event.query_row((id, cluster_id), signed_gov_event_from_row)?))
        .collect()
}

fn row_to_gov_node(r: &rusqlite::Row<'_>) -> rusqlite::Result<GovNodeRecord> {
    let alg: i64 = r.get(1)?;
    let pk_bytes: Vec<u8> = r.get(2)?;
    let preset_str: String = r.get(4)?;
    let acl_json: String = r.get(5)?;
    let revoked: i64 = r.get(7)?;
    let acl: NodeAcl = serde_json::from_str(&acl_json).map_err(|e| {
        rusqlite::Error::FromSqlConversionFailure(5, rusqlite::types::Type::Text, Box::new(e))
    })?;
    Ok(GovNodeRecord {
        node_id: r.get(0)?,
        node_pq_pubkey: TaggedPubKey {
            alg: alg as u8,
            bytes: pk_bytes,
        },
        iroh_endpoint_id: r.get(3)?,
        preset: AclPreset::from_str_name(&preset_str),
        acl,
        expires_at: r.get(6)?,
        revoked: revoked != 0,
        last_event_id: r.get(8)?,
    })
}

pub fn load_gov_node(conn: &Connection, node_id: &str) -> Result<Option<GovNodeRecord>> {
    conn.prepare_cached(
        "SELECT node_id, node_pq_alg, node_pq_pubkey, iroh_endpoint_id,
                preset, acl_json, expires_at, revoked, last_event_id
         FROM gov_nodes WHERE node_id=?1",
    )?
    .query_row([node_id], row_to_gov_node)
    .optional()
    .map_err(Into::into)
}

pub fn list_gov_nodes(conn: &Connection) -> Result<Vec<GovNodeRecord>> {
    let mut stmt = conn.prepare_cached(
        "SELECT node_id, node_pq_alg, node_pq_pubkey, iroh_endpoint_id,
                preset, acl_json, expires_at, revoked, last_event_id
         FROM gov_nodes ORDER BY node_id ASC",
    )?;
    let rows = stmt.query_map([], row_to_gov_node)?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(Into::into)
}

pub fn list_gov_admins(conn: &Connection) -> Result<Vec<GovAdminRecord>> {
    let mut stmt = conn.prepare_cached(
        "SELECT admin_key_id, bound_node_id, alg, label,
                expires_at, revoked, valid_through_seq, granted_root_seq
         FROM gov_admins ORDER BY granted_root_seq ASC, admin_key_id ASC",
    )?;
    let rows = stmt.query_map([], |r| {
        let alg: i64 = r.get(2)?;
        let revoked: i64 = r.get(5)?;
        let vts: Option<i64> = r.get(6)?;
        let grs: i64 = r.get(7)?;
        Ok(GovAdminRecord {
            admin_key_id: r.get(0)?,
            bound_node_id: r.get(1)?,
            alg: alg as u8,
            label: r.get(3)?,
            expires_at: r.get(4)?,
            revoked: revoked != 0,
            valid_through_seq: vts.map(|v| v.max(0) as u64),
            granted_root_seq: grs.max(0) as u64,
        })
    })?;
    rows.collect::<rusqlite::Result<Vec<_>>>()
        .map_err(Into::into)
}

pub fn self_effective_acl(conn: &Connection, ceiling: &LocalCapCeiling) -> Result<NodeAcl> {
    let (cluster_id, self_id): (String, String) = conn.query_row(
        "SELECT cluster_id, node_id FROM local_node WHERE id=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if cluster_id.is_empty() {
        return Ok(ceiling.apply_to_self_acl(&NodeAcl::full_member()));
    }
    match load_gov_node(conn, &self_id)? {
        Some(node) if node.is_active() => Ok(ceiling.apply_to_self_acl(&node.acl)),
        _ => Ok(NodeAcl {
            data: DataScopes::none(),
            exec: ExecScopes {
                control: false,
                run: false,
            },
            cap: CapScopes {
                invoke_targets: NodeSelector::none(),
                invoke_primitives: CapPrimitives::none(),
                provide_callers: NodeSelector::none(),
                provide_primitives: CapPrimitives::none(),
            },
            allow_relay: false,
        }),
    }
}

fn signed_gov_event_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<SignedGovEvent> {
    let sig_alg: i64 = r.get(2)?;
    Ok(SignedGovEvent {
        event_id: r.get(0)?,
        body_bytes: r.get(1)?,
        signature: TaggedSig {
            alg: sig_alg as u8,
            bytes: r.get(3)?,
        },
    })
}
pub(super) fn stored_gov_body(row: &rusqlite::Row<'_>) -> Result<(String, GovEventBody)> {
    let bytes = row.get_ref(1)?.as_blob().map_err(rusqlite::Error::from)?;
    Ok((row.get(0)?, decode_gov_body(bytes)?))
}

pub(crate) fn active_peer(conn: &rusqlite::Connection, peer: &str) -> Result<GovNodeRecord> {
    load_gov_node(conn, peer)?
        .filter(GovNodeRecord::is_active)
        .ok_or_else(|| Error::forbidden("peer is not active in governance"))
}
