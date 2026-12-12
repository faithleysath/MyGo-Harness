use super::{self as gov, VerifiedEvents};
use crate::{
    Error, Result,
    cluster::identity::{
        LocalNode, OccupiedNames, collect_occupied_names, load_local_node,
        upsert_peer_if_gen_with_live,
    },
    store::Db,
};
use mygo_trust::{acl::DataScopes, gov::SignedGovEvent, identity::PeerInfo};
use std::net::SocketAddr;

pub struct TicketAdmission {
    pub generation: i64,
    pub cluster_id: String,
    pub event_id: String,
    pub verified: VerifiedEvents,
    pub peer: PeerInfo,
    pub live_direct: Option<SocketAddr>,
    pub scopes: DataScopes,
}

impl Db {
    pub async fn needs_admission_proof(&self, check_id: String, check_ep: String) -> Result<bool> {
        self.call(move |s| {
            Ok(gov::load_gov_node(&s.conn, &check_id)?
                .is_none_or(|n| !n.is_active() || n.iroh_endpoint_id != check_ep))
        })
        .await
    }

    pub async fn authenticate_member(
        &self,
        generation: i64,
        nid: String,
        ep: String,
        verified: Option<VerifiedEvents>,
    ) -> Result<gov::GovNodeRecord> {
        self.call(move |s| {
            crate::cluster::identity::assert_membership_gen(&s.conn, generation)?;
            if let Some(batch) = verified {
                s.transaction(|tx| gov::insert_verified(tx, batch).map(|_| ()))?;
            }
            let node = gov::load_gov_node(&s.conn, &nid)?
                .ok_or_else(|| Error::bad("unknown cluster peer"))?;
            if !node.is_active() {
                return Err(Error::forbidden("peer revoked or expired"));
            }
            if node.iroh_endpoint_id != ep {
                return Err(Error::bad("peer iroh_endpoint_id mismatch with governance"));
            }
            Ok(node)
        })
        .await
    }

    pub async fn load_local_with_proof(
        &self,
        require_active: bool,
    ) -> Result<(LocalNode, Vec<SignedGovEvent>)> {
        self.call(move |s| {
            let local = load_local_node(&s.conn)?;
            if require_active
                && !gov::load_gov_node(&s.conn, &local.node_id)?
                    .as_ref()
                    .is_some_and(gov::GovNodeRecord::is_active)
            {
                return Err(Error::forbidden("local node is not active in governance"));
            }
            let proof = gov::admission_proof(&s.conn, &local.cluster_id, &[&local.node_id])?;
            Ok((local, proof))
        })
        .await
    }

    pub async fn ticket_admission_hlc(&self, mgen: i64) -> Result<String> {
        self.call(move |s| {
            s.transaction(|tx| {
                crate::cluster::identity::assert_membership_gen(tx, mgen)?;
                tx.tick_hlc()
            })
        })
        .await
    }

    // Reject an oversized reply inside the transaction. Only encoding, never
    // writing to the connection, runs on the SQLite thread.
    pub async fn admit_ticket(
        &self,
        admission: TicketAdmission,
        encode: impl FnOnce(Vec<SignedGovEvent>, OccupiedNames) -> Result<Vec<u8>> + Send + 'static,
    ) -> Result<Vec<u8>> {
        self.call(move |s| {
            let TicketAdmission {
                generation: mgen,
                cluster_id: cid_for_db,
                event_id,
                verified,
                peer: remote_peer,
                live_direct,
                scopes,
            } = admission;
            let client_node_id = &remote_peer.node_id;
            s.transaction(|tx| {
                let cur = load_local_node(tx.conn)?;
                if cur.membership_gen != mgen || cur.cluster_id != cid_for_db {
                    return Err(Error::conflict("membership changed during admission"));
                }
                gov::insert_verified(tx, verified)?;
                let member = gov::load_gov_node(tx, client_node_id)?
                    .filter(|n| {
                        n.is_active()
                            && n.last_event_id == event_id
                            && n.iroh_endpoint_id == remote_peer.iroh_endpoint_id
                    })
                    .ok_or_else(|| Error::forbidden("ticket did not admit this peer"))?;
                let recipient = member.acl.data.intersect(&scopes);
                let issuer = gov::self_effective_acl(tx, tx.ceiling)?.data;
                let occupied = collect_occupied_names(
                    tx.conn,
                    &remote_peer.node_id,
                    recipient.catalog_read && issuer.catalog_read && issuer.catalog_write,
                    recipient.secrets_read && issuer.secrets_read && issuer.secrets_write,
                )?;
                let now = mygo_base::utc::now_ms();
                upsert_peer_if_gen_with_live(
                    tx,
                    &cur.node_id,
                    &remote_peer,
                    now,
                    true,
                    live_direct,
                    mgen,
                )?;
                let gov_events =
                    gov::admission_proof(tx, &cid_for_db, &[&cur.node_id, client_node_id])?;
                encode(gov_events, occupied)
            })
        })
        .await
    }
}
