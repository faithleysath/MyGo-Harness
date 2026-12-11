use super::queries::next_gov_rev;
use super::replay::replay_governance;
use super::{
    ENROLLMENT_AUTH_DOMAIN, GOV_EVENT_DOMAIN, GovAction, GovEventBody, MAX_LABEL_BYTES,
    MAX_REASON_BYTES, ReplayOutcome, RootNodeOverride, SignedGovEvent, SignerAuthority,
    decode_enrollment_auth_body, decode_gov_body,
};
use crate::{
    Error, Result,
    cluster::{
        crypto::{
            TaggedPubKey, derive_admin_key_id, derive_cluster_id, derive_gov_event_id,
            derive_node_id, is_valid_admin_key_id, is_valid_cluster_id, is_valid_gov_event_id,
            is_valid_node_id, is_valid_ticket_id, verify_tagged,
        },
        ledger::hlc_wall_ms,
    },
    store::DbTx,
};
use iroh::EndpointId;
use rusqlite::{OptionalExtension, params};
use std::collections::HashMap;

fn valid_reason(reason: &str) -> bool {
    reason.len() <= MAX_REASON_BYTES && !reason.contains('\0')
}

fn valid_ext_id_str(ext_id: &str) -> bool {
    !ext_id.is_empty()
        && ext_id.len() <= 64
        && ext_id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

fn valid_hex_64(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

fn validate_action(action: &GovAction) -> Result<()> {
    match action {
        GovAction::ClusterGenesis { root_pubkey, .. } => root_pubkey.validate_root()?,
        GovAction::GrantAdmin {
            admin_key_id,
            admin_pubkey,
            bound_node_id,
            label,
            ..
        } => {
            admin_pubkey.validate_ml_dsa()?;
            if derive_admin_key_id(admin_pubkey)? != *admin_key_id {
                return Err(Error::bad("GrantAdmin admin_key_id mismatch"));
            }
            if !is_valid_node_id(bound_node_id) {
                return Err(Error::bad("GrantAdmin invalid bound_node_id"));
            }
            if label.len() > MAX_LABEL_BYTES || label.contains('\0') {
                return Err(Error::bad("GrantAdmin invalid label"));
            }
        }
        GovAction::RevokeAdmin {
            admin_key_id,
            reason,
            ..
        } => {
            if !is_valid_admin_key_id(admin_key_id) {
                return Err(Error::bad("RevokeAdmin invalid admin_key_id"));
            }
            if !valid_reason(reason) {
                return Err(Error::bad("RevokeAdmin invalid reason"));
            }
        }
        GovAction::RootOverrideNode { node_id, state } => {
            if !is_valid_node_id(node_id) {
                return Err(Error::bad("RootOverrideNode invalid node_id"));
            }
            match state {
                RootNodeOverride::SetAcl { acl, .. } => acl.validate()?,
                RootNodeOverride::Revoke { reason } if !valid_reason(reason) => {
                    return Err(Error::bad("RootOverrideNode invalid reason"));
                }
                RootNodeOverride::Revoke { .. } => {}
            }
        }
        GovAction::AdmitNode {
            node_id,
            node_pq_pubkey,
            iroh_endpoint_id,
            acl,
            ticket_id,
            ..
        } => {
            node_pq_pubkey.validate_ml_dsa()?;
            if derive_node_id(node_pq_pubkey)? != *node_id {
                return Err(Error::bad("AdmitNode node_id mismatch"));
            }
            iroh_endpoint_id
                .parse::<EndpointId>()
                .map_err(|_| Error::bad("AdmitNode invalid iroh_endpoint_id"))?;
            acl.validate()?;
            if ticket_id
                .as_deref()
                .is_some_and(|tid| !is_valid_ticket_id(tid))
            {
                return Err(Error::bad("AdmitNode invalid ticket_id"));
            }
        }
        GovAction::UpdateNodeAcl { node_id, acl, .. } => {
            if !is_valid_node_id(node_id) {
                return Err(Error::bad("UpdateNodeAcl invalid node_id"));
            }
            acl.validate()?;
        }
        GovAction::UpdateNodeTransport {
            node_id,
            iroh_endpoint_id,
        } => {
            if !is_valid_node_id(node_id) {
                return Err(Error::bad("UpdateNodeTransport invalid node_id"));
            }
            iroh_endpoint_id
                .parse::<EndpointId>()
                .map_err(|_| Error::bad("UpdateNodeTransport invalid iroh_endpoint_id"))?;
        }
        GovAction::RevokeNode { node_id, reason } => {
            if !is_valid_node_id(node_id) {
                return Err(Error::bad("RevokeNode invalid node_id"));
            }
            if !valid_reason(reason) {
                return Err(Error::bad("RevokeNode invalid reason"));
            }
        }
        GovAction::ExtApprove {
            ext_id,
            content_hash,
            permissions,
        } => {
            if !valid_ext_id_str(ext_id) {
                return Err(Error::bad("ExtApprove invalid ext_id"));
            }
            if !valid_hex_64(content_hash) {
                return Err(Error::bad("ExtApprove invalid content_hash"));
            }
            if permissions.len() > 64
                || permissions
                    .iter()
                    .any(|p| p.is_empty() || p.len() > 64 || p.contains('\0'))
            {
                return Err(Error::bad("ExtApprove invalid permissions"));
            }
        }
        GovAction::ExtRevoke {
            ext_id,
            content_hash,
            reason,
        } => {
            if !valid_ext_id_str(ext_id) {
                return Err(Error::bad("ExtRevoke invalid ext_id"));
            }
            if content_hash.as_deref().is_some_and(|h| !valid_hex_64(h)) {
                return Err(Error::bad("ExtRevoke invalid content_hash"));
            }
            if !valid_reason(reason) {
                return Err(Error::bad("ExtRevoke invalid reason"));
            }
        }
    }
    Ok(())
}

fn signer_meta(body: &GovEventBody) -> Result<(&'static str, String, i64)> {
    match &body.signer {
        SignerAuthority::Root { root_seq } => {
            if *root_seq == 0 {
                return Err(Error::bad("root_seq must be >= 1"));
            }
            Ok(("root", "root".to_owned(), *root_seq as i64))
        }
        SignerAuthority::Admin {
            admin_key_id,
            admin_seq,
            ..
        } => {
            if !is_valid_admin_key_id(admin_key_id) || *admin_seq == 0 {
                return Err(Error::bad("invalid admin signer metadata"));
            }
            Ok(("admin", admin_key_id.clone(), *admin_seq as i64))
        }
        SignerAuthority::EnrollmentTicket {
            auth_body_bytes, ..
        } => {
            let auth = decode_enrollment_auth_body(auth_body_bytes)?;
            if !is_valid_admin_key_id(&auth.issuer_admin_key_id)
                || auth.issuer_admin_seq == 0
                || !is_valid_ticket_id(&auth.ticket_id)
            {
                return Err(Error::bad("invalid enrollment ticket metadata"));
            }
            Ok((
                "ticket",
                auth.issuer_admin_key_id,
                auth.issuer_admin_seq as i64,
            ))
        }
    }
}

struct ParsedEvent {
    event: SignedGovEvent,
    body: GovEventBody,
    signer: (&'static str, String, i64),
}

// The writer accepts only batches constructed by the verifier.
pub struct VerifiedEvents {
    cluster_id: String,
    known: Vec<String>,
    rows: Vec<ParsedEvent>,
}

pub async fn verify_events(
    db: &crate::store::Db,
    cluster_id: &str,
    root: &TaggedPubKey,
    events: Vec<SignedGovEvent>,
) -> Result<VerifiedEvents> {
    let cid = cluster_id.to_owned();
    if !is_valid_cluster_id(&cid) || derive_cluster_id(root)? != cid {
        return Err(Error::bad("cluster_id does not match root_pubkey"));
    }
    if events.is_empty() {
        return Ok(VerifiedEvents {
            cluster_id: cid,
            known: Vec::new(),
            rows: Vec::new(),
        });
    }
    let root = root.clone();
    let (cid, parsed) = crate::cluster::crypto::run_crypto(move || -> Result<_> {
        let mut parsed = Vec::with_capacity(events.len());
        for event in events {
            if !is_valid_gov_event_id(&event.event_id)
                || derive_gov_event_id(&event.body_bytes) != event.event_id
            {
                return Err(Error::bad("governance event_id hash mismatch"));
            }
            let body = decode_gov_body(&event.body_bytes)?;
            if body.cluster_id != cid {
                return Err(Error::bad("governance event cluster_id mismatch"));
            }
            validate_action(&body.action)?;
            hlc_wall_ms(&body.hlc_ts)?;
            let signer = signer_meta(&body)?;
            parsed.push(ParsedEvent {
                event,
                body,
                signer,
            });
        }
        Ok((cid, parsed))
    })
    .await?;

    let (mut batch, mut admin_keys) = db
        .call(move |s| {
            let mut batch = VerifiedEvents {
                cluster_id: cid,
                known: Vec::new(),
                rows: Vec::new(),
            };
            let mut keys = HashMap::new();
            let mut existing = s
                .conn
                .prepare_cached("SELECT 1 FROM gov_events WHERE event_id=? AND cluster_id=?")?;
            let mut admin = s.conn.prepare_cached(
                "SELECT alg,public_key FROM gov_admins WHERE admin_key_id=?
             AND (SELECT cluster_id FROM local_node WHERE id=1)=?",
            )?;
            for row in parsed {
                if existing.exists((&row.event.event_id, &batch.cluster_id))? {
                    batch.known.push(row.event.event_id);
                    continue;
                }
                let (kind, id, _) = &row.signer;
                if *kind != "root" && !keys.contains_key(id) {
                    let key = admin
                        .query_row((id, &batch.cluster_id), |r| {
                            Ok(TaggedPubKey {
                                alg: r.get(0)?,
                                bytes: r.get(1)?,
                            })
                        })
                        .optional()?;
                    if let Some(key) = key {
                        keys.insert(id.clone(), key);
                    }
                }
                batch.rows.push(row);
            }
            Ok((batch, keys))
        })
        .await?;
    if batch.rows.is_empty() {
        return Ok(batch);
    }
    crate::cluster::crypto::run_crypto(move || {
        // Store Root grants before their dependents so paginated forwarding preserves that order.
        batch.rows.sort_by_key(|row| row.signer.0 != "root");
        for row in &batch.rows {
            let ev = &row.event;
            let body = &row.body;
            match &body.signer {
                SignerAuthority::Root { .. } => {
                    verify_tagged(&root, GOV_EVENT_DOMAIN, &ev.body_bytes, &ev.signature)?;
                    match &body.action {
                        GovAction::ClusterGenesis { root_pubkey, .. } if root_pubkey != &root => {
                            return Err(Error::bad("ClusterGenesis root_pubkey mismatch"));
                        }
                        GovAction::GrantAdmin {
                            admin_key_id,
                            admin_pubkey,
                            ..
                        } => {
                            admin_keys.insert(admin_key_id.clone(), admin_pubkey.clone());
                        }
                        _ => {}
                    }
                }
                signer => {
                    let admin = admin_keys
                        .get(&row.signer.1)
                        .ok_or_else(|| Error::bad("unknown governance admin"))?;
                    if let SignerAuthority::EnrollmentTicket {
                        auth_body_bytes,
                        admin_sig,
                    } = signer
                    {
                        let auth = decode_enrollment_auth_body(auth_body_bytes)?;
                        if auth.cluster_id != batch.cluster_id {
                            return Err(Error::bad("enrollment auth cluster_id mismatch"));
                        }
                        auth.enroll_pubkey.validate_ml_dsa()?;
                        auth.acl.validate()?;
                        verify_tagged(admin, ENROLLMENT_AUTH_DOMAIN, auth_body_bytes, admin_sig)?;
                        verify_tagged(
                            &auth.enroll_pubkey,
                            GOV_EVENT_DOMAIN,
                            &ev.body_bytes,
                            &ev.signature,
                        )?;
                    } else {
                        verify_tagged(admin, GOV_EVENT_DOMAIN, &ev.body_bytes, &ev.signature)?;
                    }
                }
            }
        }
        Ok(batch)
    })
    .await
}

pub fn insert_verified(tx: &mut DbTx<'_>, batch: VerifiedEvents) -> Result<(usize, ReplayOutcome)> {
    if !tx
        .prepare_cached("SELECT 1 FROM local_node WHERE id=1 AND cluster_id=?")?
        .exists([&batch.cluster_id])?
    {
        return Err(Error::conflict("membership changed during verification"));
    }
    let mut existing = tx
        .conn
        .prepare_cached("SELECT 1 FROM gov_events WHERE event_id=? AND cluster_id=?")?;
    for id in batch.known {
        if !existing.exists((&id, &batch.cluster_id))? {
            return Err(Error::conflict(
                "governance history changed during verification",
            ));
        }
    }
    let mut inserted = 0;
    for ParsedEvent {
        event: ev,
        body,
        signer: (kind, signer_id, signer_seq),
    } in batch.rows
    {
        if existing.exists((&ev.event_id, &batch.cluster_id))? {
            continue;
        }
        tx.observe_hlc(&body.hlc_ts)?;
        let rev = next_gov_rev(tx.conn)?;
        let changed = tx.conn.execute(
            "INSERT INTO gov_events(
                event_id, cluster_id, signer_kind, signer_id, signer_seq,
                hlc_ts, body_bytes, sig_alg, sig_bytes, sync_rev
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
             ON CONFLICT(event_id) DO NOTHING",
            params![
                ev.event_id,
                body.cluster_id,
                kind,
                signer_id,
                signer_seq,
                body.hlc_ts,
                ev.body_bytes,
                ev.signature.alg as i64,
                ev.signature.bytes,
                rev,
            ],
        )?;
        inserted += changed;
    }

    if inserted == 0 {
        return Ok((0, ReplayOutcome::default()));
    }
    let outcome = replay_governance(tx)?;
    tx.stage_gov();
    tx.stage_peers_changed();
    Ok((inserted, outcome))
}
