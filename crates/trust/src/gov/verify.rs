use super::{
    ENROLLMENT_AUTH_DOMAIN, GOV_EVENT_DOMAIN, GovAction, GovEventBody, MAX_LABEL_BYTES,
    MAX_REASON_BYTES, RootNodeOverride, SignedGovEvent, SignerAuthority,
    decode_enrollment_auth_body, decode_gov_body,
};
use crate::{
    Error, Result,
    crypto::{
        TaggedPubKey, derive_admin_key_id, derive_gov_event_id, derive_node_id,
        is_valid_admin_key_id, is_valid_gov_event_id, is_valid_node_id, is_valid_ticket_id,
        verify_tagged,
    },
};
use std::{collections::HashMap, str::FromStr};

fn valid_reason(reason: &str) -> bool {
    reason.len() <= MAX_REASON_BYTES && !reason.contains('\0')
}

fn validate_action<EndpointId: FromStr>(action: &GovAction) -> Result<()> {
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
    }
    Ok(())
}

type SignerMeta = (&'static str, String, i64);

fn signer_meta(body: &GovEventBody) -> Result<SignerMeta> {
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

// Keep the signed bytes, decoded body and signer together until verification is complete.
pub struct ParsedEvent {
    event: SignedGovEvent,
    body: GovEventBody,
    signer: SignerMeta,
}

impl ParsedEvent {
    pub fn parse<EndpointId: FromStr, E: From<Error>>(
        event: SignedGovEvent,
        cluster_id: &str,
        hlc_wall_ms: fn(&str) -> std::result::Result<u64, E>,
    ) -> std::result::Result<Self, E> {
        if !is_valid_gov_event_id(&event.event_id)
            || derive_gov_event_id(&event.body_bytes) != event.event_id
        {
            return Err(Error::bad("governance event_id hash mismatch").into());
        }
        let body = decode_gov_body(&event.body_bytes)?;
        if body.cluster_id != cluster_id {
            return Err(Error::bad("governance event cluster_id mismatch").into());
        }
        validate_action::<EndpointId>(&body.action)?;
        hlc_wall_ms(&body.hlc_ts)?;
        let signer = signer_meta(&body)?;
        Ok(Self {
            event,
            body,
            signer,
        })
    }

    pub fn event_id(&self) -> &str {
        &self.event.event_id
    }

    pub fn signer(&self) -> &SignerMeta {
        &self.signer
    }

    pub fn into_parts(self) -> (SignedGovEvent, GovEventBody, SignerMeta) {
        (self.event, self.body, self.signer)
    }
}

pub fn verify_signatures(
    cluster_id: &str,
    root: &TaggedPubKey,
    rows: &mut [ParsedEvent],
    mut admin_keys: HashMap<String, TaggedPubKey>,
) -> Result<()> {
    // Store Root grants before their dependents so paginated forwarding preserves that order.
    rows.sort_by_key(|row| row.signer.0 != "root");
    for row in rows {
        let ev = &row.event;
        let body = &row.body;
        match &body.signer {
            SignerAuthority::Root { .. } => {
                verify_tagged(root, GOV_EVENT_DOMAIN, &ev.body_bytes, &ev.signature)?;
                match &body.action {
                    GovAction::ClusterGenesis { root_pubkey, .. } if root_pubkey != root => {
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
                    if auth.cluster_id != cluster_id {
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
    Ok(())
}
