use super::acl::{AclPreset, NodeAcl};
use super::queries::load_cluster_root_binding;
use super::queries::stored_gov_body;
use super::{
    GovAction, ReplayOutcome, RootNodeOverride, SignerAuthority, decode_enrollment_auth_body,
};
use crate::{
    Error, Result,
    cluster::{crypto::TaggedPubKey, ledger::hlc_wall_ms},
    store::DbTx,
};
use rusqlite::{Connection, params};
use std::collections::{BTreeMap, HashMap, HashSet};

#[derive(Clone)]
struct ProjectedAdmin {
    admin_key_id: String,
    bound_node_id: String,
    public_key: TaggedPubKey,
    label: String,
    expires_at: Option<i64>,
    revoked: bool,
    valid_through_seq: Option<u64>,
    granted_root_seq: u64,
    revoked_root_seq: Option<u64>,
}

#[derive(Clone)]
struct ProjectedNode {
    node_id: String,
    node_pq_pubkey: TaggedPubKey,
    iroh_endpoint_id: String,
    preset: AclPreset,
    acl: NodeAcl,
    expires_at: Option<i64>,
    revoked: bool,
    root_epoch: u64,
    last_hlc_ts: String,
    last_event_id: String,
    last_is_revoke: bool,
    admit_event_id: String,
    acl_event_id: String,
    transport_event_id: String,
}

impl ProjectedNode {
    #[allow(
        clippy::too_many_arguments,
        reason = "internal constructor initializing all fields of an admitted governance node record"
    )]
    fn admitted(
        node_id: String,
        node_pq_pubkey: TaggedPubKey,
        iroh_endpoint_id: String,
        preset: AclPreset,
        acl: NodeAcl,
        expires_at: Option<i64>,
        root_epoch: u64,
        hlc_ts: String,
        event_id: String,
    ) -> Self {
        Self {
            node_id,
            node_pq_pubkey,
            iroh_endpoint_id,
            preset,
            acl,
            expires_at,
            revoked: false,
            root_epoch,
            last_hlc_ts: hlc_ts,
            admit_event_id: event_id.clone(),
            acl_event_id: event_id.clone(),
            transport_event_id: event_id.clone(),
            last_event_id: event_id,
            last_is_revoke: false,
        }
    }

    fn admin_can_update(
        &self,
        base_root_epoch: u64,
        hlc_ts: &str,
        is_revoke: bool,
        event_id: &str,
    ) -> bool {
        base_root_epoch >= self.root_epoch
            && lww_gov_event_wins(
                &self.last_hlc_ts,
                self.last_is_revoke,
                &self.last_event_id,
                hlc_ts,
                is_revoke,
                event_id,
            )
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "internal governance replay mutator updating all ACL fields atomically"
    )]
    fn set_acl(
        &mut self,
        preset: AclPreset,
        acl: NodeAcl,
        expires_at: Option<i64>,
        root_epoch: Option<u64>,
        hlc_ts: String,
        event_id: String,
        clear_revoked: bool,
    ) {
        self.acl_event_id = event_id.clone();
        self.preset = preset;
        self.acl = acl;
        self.expires_at = expires_at;
        if clear_revoked {
            self.revoked = false;
        }
        if let Some(ep) = root_epoch {
            self.root_epoch = ep;
        }
        self.last_hlc_ts = hlc_ts;
        self.last_event_id = event_id;
        self.last_is_revoke = false;
    }

    fn set_revoked(&mut self, root_epoch: Option<u64>, hlc_ts: String, event_id: String) {
        self.revoked = true;
        if let Some(ep) = root_epoch {
            self.root_epoch = ep;
        }
        self.last_hlc_ts = hlc_ts;
        self.last_event_id = event_id;
        self.last_is_revoke = true;
    }
}

fn lww_gov_event_wins(
    cur_hlc: &str,
    cur_is_revoke: bool,
    cur_event_id: &str,
    hlc_ts: &str,
    is_revoke: bool,
    event_id: &str,
) -> bool {
    match hlc_ts.cmp(cur_hlc) {
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Less => false,
        std::cmp::Ordering::Equal => match (is_revoke, cur_is_revoke) {
            (true, false) => true,
            (false, true) => false,
            _ => event_id > cur_event_id,
        },
    }
}

#[derive(Clone)]
struct ProjectedExtApproval {
    ext_id: String,
    content_hash: String,
    permissions: Vec<String>,
    revoked: bool,
    root_epoch: u64,
    last_hlc_ts: String,
    last_event_id: String,
    last_is_revoke: bool,
}

impl ProjectedExtApproval {
    fn admin_can_update(
        &self,
        base_root_epoch: u64,
        hlc_ts: &str,
        is_revoke: bool,
        event_id: &str,
    ) -> bool {
        base_root_epoch >= self.root_epoch
            && lww_gov_event_wins(
                &self.last_hlc_ts,
                self.last_is_revoke,
                &self.last_event_id,
                hlc_ts,
                is_revoke,
                event_id,
            )
    }
}

fn apply_ext_revoke(
    ext_approvals: &mut BTreeMap<String, ProjectedExtApproval>,
    ext_id: String,
    content_hash: Option<String>,
    root_epoch: Option<u64>,
    hlc_ts: String,
    event_id: String,
) {
    let prev = ext_approvals.get(&ext_id);
    let epoch = root_epoch.unwrap_or_else(|| prev.map_or(0, |e| e.root_epoch));
    let hash =
        content_hash.unwrap_or_else(|| prev.map(|e| e.content_hash.clone()).unwrap_or_default());
    ext_approvals.insert(
        ext_id.clone(),
        ProjectedExtApproval {
            ext_id,
            content_hash: hash,
            permissions: Vec::new(),
            revoked: true,
            root_epoch: epoch,
            last_hlc_ts: hlc_ts,
            last_event_id: event_id,
            last_is_revoke: true,
        },
    );
}

fn clear_gov_projections(conn: &Connection) -> Result<()> {
    for table in [
        "gov_admins",
        "gov_nodes",
        "gov_consumed_tickets",
        "gov_ext_approvals",
    ] {
        conn.execute(&format!("DELETE FROM {table}"), [])?;
    }
    Ok(())
}

fn admin_is_valid_for_seq<'a>(
    admins: &'a BTreeMap<String, ProjectedAdmin>,
    admin_key_id: &str,
    seq: u64,
    event_wall_i64: i64,
) -> Option<&'a ProjectedAdmin> {
    let admin = admins.get(admin_key_id)?;
    if admin.revoked && seq > admin.valid_through_seq.unwrap_or(0) {
        return None;
    }
    if admin.expires_at.is_some_and(|exp| event_wall_i64 > exp) {
        return None;
    }
    Some(admin)
}

// Signatures were verified before insertion. Stream the two passes in index order.

pub(super) fn replay_governance(tx: &mut DbTx<'_>) -> Result<ReplayOutcome> {
    let (cluster_id, root_pk_opt, self_node_id, old_read_mask) =
        load_cluster_root_binding(tx.conn)?;
    if cluster_id.is_empty() {
        clear_gov_projections(tx.conn)?;
        return Ok(ReplayOutcome::default());
    }
    let root_pk = root_pk_opt.ok_or_else(|| Error::internal("missing cluster root_pubkey"))?;

    // Capture previous node revocation/admission states for transition callbacks.
    let mut prev_active: HashMap<String, bool> = HashMap::new();
    {
        let mut stmt = tx
            .conn
            .prepare_cached("SELECT node_id, revoked FROM gov_nodes")?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            let nid: String = r.get(0)?;
            let rev: i64 = r.get(1)?;
            prev_active.insert(nid, rev == 0);
        }
    }

    let mut admins: BTreeMap<String, ProjectedAdmin> = BTreeMap::new();
    let mut nodes: BTreeMap<String, ProjectedNode> = BTreeMap::new();
    let mut ext_approvals: BTreeMap<String, ProjectedExtApproval> = BTreeMap::new();
    let mut consumed_tickets: BTreeMap<String, (String, String)> = BTreeMap::new();
    let mut last_root_seq = 0;
    let mut genesis_ok = false;

    // Pass 1: Authoritative Root events in strict root_seq order.
    let mut roots = tx.conn.prepare_cached("SELECT event_id,body_bytes,signer_seq FROM gov_events WHERE cluster_id=? AND signer_kind='root' AND signer_id='root' ORDER BY signer_seq,event_id")?;
    let mut rows = roots.query([&cluster_id])?;
    while let Some(row) = rows.next()? {
        let root_seq = row.get::<_, i64>(2)? as u64;
        if last_root_seq == root_seq {
            continue;
        }
        last_root_seq = root_seq;
        let (event_id, body) = stored_gov_body(row)?;
        if let GovAction::ClusterGenesis { root_pubkey, .. } = body.action {
            if root_seq == 1 && root_pubkey == root_pk {
                genesis_ok = true;
            }
            continue;
        }
        if !genesis_ok {
            continue;
        }
        match body.action {
            GovAction::ClusterGenesis { .. } => unreachable!(),
            GovAction::GrantAdmin {
                admin_key_id,
                admin_pubkey,
                bound_node_id,
                label,
                expires_at,
            } => {
                admins.insert(
                    admin_key_id.clone(),
                    ProjectedAdmin {
                        admin_key_id,
                        bound_node_id,
                        public_key: admin_pubkey,
                        label,
                        expires_at,
                        revoked: false,
                        valid_through_seq: None,
                        granted_root_seq: root_seq,
                        revoked_root_seq: None,
                    },
                );
            }
            GovAction::RevokeAdmin {
                admin_key_id,
                valid_through_seq,
                ..
            } => {
                if let Some(a) = admins.get_mut(&admin_key_id) {
                    a.revoked = true;
                    if a.valid_through_seq
                        .is_none_or(|prev| valid_through_seq <= prev)
                    {
                        a.valid_through_seq = Some(valid_through_seq);
                        a.revoked_root_seq = Some(root_seq);
                    }
                }
            }
            GovAction::AdmitNode {
                node_id,
                node_pq_pubkey,
                iroh_endpoint_id,
                preset,
                acl,
                expires_at,
                ticket_id,
            } => {
                if let Some(tid) = ticket_id {
                    consumed_tickets
                        .entry(tid)
                        .or_insert_with(|| (node_id.clone(), event_id.clone()));
                }
                nodes.insert(
                    node_id.clone(),
                    ProjectedNode::admitted(
                        node_id,
                        node_pq_pubkey,
                        iroh_endpoint_id,
                        preset,
                        acl,
                        expires_at,
                        root_seq,
                        body.hlc_ts,
                        event_id,
                    ),
                );
            }
            GovAction::UpdateNodeAcl {
                node_id,
                preset,
                acl,
                expires_at,
            } => {
                if let Some(n) = nodes.get_mut(&node_id) {
                    n.set_acl(
                        preset,
                        acl,
                        expires_at,
                        Some(root_seq),
                        body.hlc_ts,
                        event_id,
                        false,
                    );
                }
            }
            GovAction::UpdateNodeTransport {
                node_id,
                iroh_endpoint_id,
            } => {
                if let Some(n) = nodes.get_mut(&node_id) {
                    n.transport_event_id = event_id.clone();
                    n.iroh_endpoint_id = iroh_endpoint_id;
                    n.root_epoch = root_seq;
                    n.last_hlc_ts = body.hlc_ts;
                    n.last_event_id = event_id;
                }
            }
            GovAction::RevokeNode { node_id, .. } => {
                if let Some(n) = nodes.get_mut(&node_id) {
                    n.set_revoked(Some(root_seq), body.hlc_ts, event_id);
                }
            }
            GovAction::RootOverrideNode { node_id, state } => {
                if let Some(n) = nodes.get_mut(&node_id) {
                    match state {
                        RootNodeOverride::SetAcl {
                            preset,
                            acl,
                            expires_at,
                        } => {
                            n.set_acl(
                                preset,
                                acl,
                                expires_at,
                                Some(root_seq),
                                body.hlc_ts,
                                event_id,
                                true,
                            );
                        }
                        RootNodeOverride::Revoke { .. } => {
                            n.set_revoked(Some(root_seq), body.hlc_ts, event_id);
                        }
                    }
                }
            }
            GovAction::ExtApprove {
                ext_id,
                content_hash,
                permissions,
            } => {
                ext_approvals.insert(
                    ext_id.clone(),
                    ProjectedExtApproval {
                        ext_id,
                        content_hash,
                        permissions,
                        revoked: false,
                        root_epoch: root_seq,
                        last_hlc_ts: body.hlc_ts,
                        last_event_id: event_id,
                        last_is_revoke: false,
                    },
                );
            }
            GovAction::ExtRevoke {
                ext_id,
                content_hash,
                ..
            } => {
                let hash_matches = content_hash.as_deref().is_none_or(|h| {
                    ext_approvals
                        .get(&ext_id)
                        .is_none_or(|cur| cur.content_hash == h)
                });
                if hash_matches {
                    apply_ext_revoke(
                        &mut ext_approvals,
                        ext_id,
                        content_hash,
                        Some(root_seq),
                        body.hlc_ts,
                        event_id,
                    );
                }
            }
        }
    }

    // Active admin bound nodes are protected against modification/revocation by peer Admins.
    let mut active_admin_nodes: HashMap<String, HashSet<String>> = HashMap::new();
    for a in admins.values().filter(|a| !a.revoked) {
        active_admin_nodes
            .entry(a.bound_node_id.clone())
            .or_default()
            .insert(a.admin_key_id.clone());
    }

    let root_admissions: HashMap<_, _> = nodes
        .values()
        .map(|n| (n.node_id.clone(), n.admit_event_id.clone()))
        .collect();

    // Pass 2: Admin & EnrollmentTicket events in deterministic (hlc_ts, event_id) order.
    if genesis_ok {
        let mut events = tx.conn.prepare_cached("SELECT event_id,body_bytes FROM gov_events WHERE cluster_id=? AND signer_kind<>'root' ORDER BY hlc_ts,event_id")?;
        let mut rows = events.query([&cluster_id])?;
        while let Some(row) = rows.next()? {
            let (event_id, body) = stored_gov_body(row)?;
            let Ok(event_wall_ms) = hlc_wall_ms(&body.hlc_ts) else {
                continue;
            };
            let event_wall_i64 = i64::try_from(event_wall_ms).unwrap_or(i64::MAX);

            match &body.signer {
                SignerAuthority::Admin {
                    admin_key_id,
                    admin_seq,
                    base_root_epoch,
                } => {
                    if admin_is_valid_for_seq(&admins, admin_key_id, *admin_seq, event_wall_i64)
                        .is_none()
                    {
                        continue;
                    }
                    let is_protected_other_admin = |target_node_id: &str| {
                        active_admin_nodes
                            .get(target_node_id)
                            .is_some_and(|keys| keys.iter().any(|k| k != admin_key_id))
                    };
                    match body.action {
                        GovAction::ClusterGenesis { .. }
                        | GovAction::GrantAdmin { .. }
                        | GovAction::RevokeAdmin { .. }
                        | GovAction::RootOverrideNode { .. } => continue,
                        GovAction::AdmitNode {
                            node_id,
                            node_pq_pubkey,
                            iroh_endpoint_id,
                            preset,
                            acl,
                            expires_at,
                            ticket_id,
                        } => {
                            if (nodes.contains_key(&node_id) && is_protected_other_admin(&node_id))
                                || ticket_id
                                    .as_ref()
                                    .is_some_and(|tid| consumed_tickets.contains_key(tid))
                                || nodes.get(&node_id).is_some_and(|cur| {
                                    !cur.admin_can_update(
                                        *base_root_epoch,
                                        &body.hlc_ts,
                                        false,
                                        &event_id,
                                    )
                                })
                            {
                                continue;
                            }
                            if let Some(tid) = ticket_id {
                                consumed_tickets.insert(tid, (node_id.clone(), event_id.clone()));
                            }
                            let root_epoch = nodes.get(&node_id).map_or(0, |n| n.root_epoch);
                            nodes.insert(
                                node_id.clone(),
                                ProjectedNode::admitted(
                                    node_id,
                                    node_pq_pubkey,
                                    iroh_endpoint_id,
                                    preset,
                                    acl,
                                    expires_at,
                                    root_epoch,
                                    body.hlc_ts,
                                    event_id,
                                ),
                            );
                        }
                        GovAction::UpdateNodeAcl {
                            node_id,
                            preset,
                            acl,
                            expires_at,
                        } => {
                            if !is_protected_other_admin(&node_id)
                                && let Some(n) = nodes.get_mut(&node_id)
                                && n.admin_can_update(
                                    *base_root_epoch,
                                    &body.hlc_ts,
                                    false,
                                    &event_id,
                                )
                            {
                                n.set_acl(
                                    preset,
                                    acl,
                                    expires_at,
                                    None,
                                    body.hlc_ts,
                                    event_id,
                                    false,
                                );
                            }
                        }
                        GovAction::UpdateNodeTransport {
                            node_id,
                            iroh_endpoint_id,
                        } => {
                            if !is_protected_other_admin(&node_id)
                                && let Some(n) = nodes.get_mut(&node_id)
                                && n.admin_can_update(
                                    *base_root_epoch,
                                    &body.hlc_ts,
                                    false,
                                    &event_id,
                                )
                            {
                                n.transport_event_id = event_id.clone();
                                n.iroh_endpoint_id = iroh_endpoint_id;
                                n.last_hlc_ts = body.hlc_ts;
                                n.last_event_id = event_id;
                            }
                        }
                        GovAction::RevokeNode { node_id, .. } => {
                            if !active_admin_nodes.contains_key(&node_id)
                                && let Some(n) = nodes.get_mut(&node_id)
                                && n.admin_can_update(
                                    *base_root_epoch,
                                    &body.hlc_ts,
                                    true,
                                    &event_id,
                                )
                            {
                                n.set_revoked(None, body.hlc_ts, event_id);
                            }
                        }
                        GovAction::ExtApprove {
                            ext_id,
                            content_hash,
                            permissions,
                        } => {
                            if ext_approvals.get(&ext_id).is_none_or(|cur| {
                                cur.admin_can_update(
                                    *base_root_epoch,
                                    &body.hlc_ts,
                                    false,
                                    &event_id,
                                )
                            }) {
                                let root_epoch =
                                    ext_approvals.get(&ext_id).map_or(0, |e| e.root_epoch);
                                ext_approvals.insert(
                                    ext_id.clone(),
                                    ProjectedExtApproval {
                                        ext_id,
                                        content_hash,
                                        permissions,
                                        revoked: false,
                                        root_epoch,
                                        last_hlc_ts: body.hlc_ts,
                                        last_event_id: event_id,
                                        last_is_revoke: false,
                                    },
                                );
                            }
                        }
                        GovAction::ExtRevoke {
                            ext_id,
                            content_hash,
                            ..
                        } => {
                            if ext_approvals.get(&ext_id).is_none_or(|cur| {
                                content_hash
                                    .as_deref()
                                    .is_none_or(|h| cur.content_hash == h)
                                    && cur.admin_can_update(
                                        *base_root_epoch,
                                        &body.hlc_ts,
                                        true,
                                        &event_id,
                                    )
                            }) {
                                apply_ext_revoke(
                                    &mut ext_approvals,
                                    ext_id,
                                    content_hash,
                                    None,
                                    body.hlc_ts,
                                    event_id,
                                );
                            }
                        }
                    }
                }
                SignerAuthority::EnrollmentTicket {
                    auth_body_bytes, ..
                } => {
                    let Ok(auth) = decode_enrollment_auth_body(auth_body_bytes) else {
                        continue;
                    };
                    if auth.cluster_id != cluster_id || event_wall_i64 > auth.ticket_expires_at {
                        continue;
                    }
                    if admin_is_valid_for_seq(
                        &admins,
                        &auth.issuer_admin_key_id,
                        auth.issuer_admin_seq,
                        event_wall_i64,
                    )
                    .is_none()
                    {
                        continue;
                    }
                    let GovAction::AdmitNode {
                        node_id,
                        node_pq_pubkey,
                        iroh_endpoint_id,
                        preset,
                        acl,
                        expires_at,
                        ticket_id: Some(tid),
                    } = body.action
                    else {
                        continue;
                    };
                    if tid != auth.ticket_id
                        || preset != auth.preset
                        || acl != auth.acl
                        || expires_at != auth.node_expires_at
                        || consumed_tickets.contains_key(&tid)
                        || (nodes.contains_key(&node_id)
                            && active_admin_nodes.contains_key(&node_id))
                        || nodes.get(&node_id).is_some_and(|cur| {
                            !cur.admin_can_update(
                                auth.base_root_epoch,
                                &body.hlc_ts,
                                false,
                                &event_id,
                            )
                        })
                    {
                        continue;
                    }
                    consumed_tickets.insert(tid, (node_id.clone(), event_id.clone()));
                    let root_epoch = nodes.get(&node_id).map_or(0, |n| n.root_epoch);
                    nodes.insert(
                        node_id.clone(),
                        ProjectedNode::admitted(
                            node_id,
                            node_pq_pubkey,
                            iroh_endpoint_id,
                            preset,
                            acl,
                            expires_at,
                            root_epoch,
                            body.hlc_ts,
                            event_id,
                        ),
                    );
                }
                SignerAuthority::Root { .. } => {}
            }
        }
    }

    // Rewrite projected tables atomically inside the caller's DB transaction.
    clear_gov_projections(tx.conn)?;
    {
        let mut stmt = tx.conn.prepare_cached(
            "INSERT INTO gov_admins(
                admin_key_id, bound_node_id, alg, public_key, label,
                expires_at, revoked, valid_through_seq, granted_root_seq, revoked_root_seq
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
        )?;
        for a in admins.values() {
            stmt.execute(params![
                a.admin_key_id,
                a.bound_node_id,
                a.public_key.alg as i64,
                a.public_key.bytes,
                a.label,
                a.expires_at,
                i64::from(a.revoked),
                a.valid_through_seq.map(|v| v as i64),
                a.granted_root_seq as i64,
                a.revoked_root_seq.map(|seq| seq as i64),
            ])?;
        }
    }
    {
        let mut stmt = tx.conn.prepare_cached(
            "INSERT INTO gov_nodes(
                node_id, node_pq_alg, node_pq_pubkey, iroh_endpoint_id,
                preset, acl_json, expires_at, revoked, root_epoch,
                last_hlc_ts, last_event_id, admit_event_id, acl_event_id, transport_event_id, root_admit_event_id
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15)",
        )?;
        for n in nodes.values() {
            let acl_json = serde_json::to_string(&n.acl)
                .map_err(|e| Error::internal(format!("serialize ACL failed: {e}")))?;
            stmt.execute(params![
                n.node_id,
                n.node_pq_pubkey.alg as i64,
                n.node_pq_pubkey.bytes,
                n.iroh_endpoint_id,
                n.preset.as_str(),
                acl_json,
                n.expires_at,
                i64::from(n.revoked),
                n.root_epoch as i64,
                n.last_hlc_ts,
                n.last_event_id,
                n.admit_event_id,
                n.acl_event_id,
                n.transport_event_id,
                root_admissions.get(&n.node_id),
            ])?;
        }
    }
    {
        let mut stmt = tx.conn.prepare_cached(
            "INSERT INTO gov_consumed_tickets(ticket_id, admitted_node_id, event_id) VALUES(?1,?2,?3)",
        )?;
        for (tid, (nid, eid)) in consumed_tickets {
            stmt.execute(params![tid, nid, eid])?;
        }
    }
    {
        let mut stmt = tx.conn.prepare_cached(
            "INSERT INTO gov_ext_approvals(
                ext_id, content_hash, permissions_json, revoked, last_hlc_ts, last_event_id
             ) VALUES(?1,?2,?3,?4,?5,?6)",
        )?;
        for ext in ext_approvals.values() {
            let perms_json = serde_json::to_string(&ext.permissions)
                .map_err(|e| Error::internal(format!("serialize ext permissions failed: {e}")))?;
            stmt.execute(params![
                ext.ext_id,
                ext.content_hash,
                perms_json,
                i64::from(ext.revoked),
                ext.last_hlc_ts,
                ext.last_event_id,
            ])?;
        }
    }

    let mut outcome = ReplayOutcome::default();
    let now_ms = crate::utc::now_ms();
    for n in nodes.values() {
        let active_now = !n.revoked && n.expires_at.is_none_or(|exp| now_ms < exp);
        if n.node_id == self_node_id {
            if !active_now {
                outcome.self_revoked = true;
            }
            let new_read_mask = if active_now {
                n.acl.data.read_mask()
            } else {
                0
            };
            if (new_read_mask & !old_read_mask) != 0 {
                outcome.read_scopes_expanded = true;
            }
            tx.conn.execute(
                "UPDATE local_node SET effective_read_mask=?1 WHERE id=1",
                [new_read_mask],
            )?;
            continue;
        }
        let was_active = prev_active.get(&n.node_id).copied().unwrap_or(false);
        if !active_now && was_active {
            outcome.newly_revoked_peers.push(n.node_id.clone());
        } else if active_now && !was_active {
            outcome.newly_admitted_peers.push(n.node_id.clone());
        }
    }

    Ok(outcome)
}
