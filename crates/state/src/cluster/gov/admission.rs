use super::{
    revise, stored,
    tokens::{OfflineGrantWire, encode_offline_grant},
};
use crate::{
    Error, Result,
    cluster::{
        EndpointAddr,
        identity::{
            self, LocalNode, OccupiedNames, collect_occupied_names, load_local_node,
            upsert_peer_if_gen_with_live,
        },
    },
    store::Db,
};
use iroh_base::{SecretKey, Signature};
use mygo_trust::{
    gov::{Member, Membership},
    identity::PeerInfo,
};
use std::net::SocketAddr;

pub struct TicketAdmission {
    pub generation: i64,
    pub version: i64,
    pub deadline: i64,
    pub next_sig: Signature,
    pub peer: PeerInfo,
    pub member: Member,
    pub live_direct: Option<SocketAddr>,
}

impl Db {
    // Keep only the signature, not a second copy of the whole list per pending ticket.
    pub async fn prepare_ticket(
        &self,
        owner: SecretKey,
        member: Member,
    ) -> Result<(LocalNode, Signature)> {
        self.call(move |s| {
            let local = load_local_node(&s.conn)?;
            let id = member.node_id.clone();
            let next = super::signed_revision(&s.conn, &local, &owner, &id, Some(member), true)?;
            Ok((local, next.list().owner_sig))
        })
        .await
    }

    pub async fn commit_offline_grant(
        &self,
        owner: SecretKey,
        member: Member,
        addr: EndpointAddr,
        bootstrap_peers: Vec<PeerInfo>,
    ) -> Result<String> {
        self.call(move |s| {
            let token = s.transaction(|tx| {
                let local = load_local_node(tx)?;
                let id = member.node_id.clone();
                revise(tx, &owner, &id, Some(member), true)?;
                encode_offline_grant(&OfflineGrantWire {
                    issuer_peer: identity::self_peer_info(&local, &addr),
                    bootstrap_peers,
                    membership: stored(tx)?
                        .ok_or_else(|| Error::internal("missing signed list"))?,
                })
            })?;
            s.publish_global("cluster.updated", serde_json::json!({}));
            Ok(token)
        })
        .await
    }
    pub async fn admit_ticket(
        &self,
        admission: TicketAdmission,
        encode: impl FnOnce(Membership, OccupiedNames) -> Result<Vec<u8>> + Send + 'static,
    ) -> Result<Vec<u8>> {
        self.call(move |s| {
            let reply = s.transaction(|tx| {
                let TicketAdmission {
                    generation,
                    version,
                    deadline,
                    next_sig,
                    peer,
                    member,
                    live_direct,
                } = admission;
                let cur = load_local_node(tx)?;
                let now = mygo_base::utc::now_ms();
                if cur.membership_gen != generation
                    || cur.version != version
                    || cur.conflict_digest.is_some()
                    || now >= deadline
                    || peer.node_id != member.node_id
                    || !member.is_active()
                {
                    return Err(Error::conflict("stale or expired ticket"));
                }
                identity::validate_peer_fields(&peer)?;
                let recipient = member.acl.data.clone();
                super::active_peer(tx, &cur.node_id)?;
                let mut next = stored(tx)?.ok_or_else(|| Error::conflict("missing membership"))?;
                let index = match next
                    .members
                    .binary_search_by(|m| m.node_id.cmp(&peer.node_id))
                {
                    Ok(_) => return Err(Error::conflict("device already paired")),
                    Err(index) => index,
                };
                next.members.insert(index, member);
                next.version = version
                    .checked_add(1)
                    .ok_or_else(|| Error::conflict("membership version exhausted"))?;
                next.owner_sig = next_sig;
                let owner = next.owner_pubkey;
                // Verification also binds every unchanged member and ACL to the issuance snapshot.
                super::install(tx, next.verify(owner)?)?;
                let issuer = super::self_effective_acl(tx, tx.ceiling)?.data;
                let occupied = collect_occupied_names(
                    tx,
                    &peer.node_id,
                    recipient.catalog_read && issuer.catalog_read && issuer.catalog_write,
                    recipient.secrets_read && issuer.secrets_read && issuer.secrets_write,
                )?;
                upsert_peer_if_gen_with_live(
                    tx,
                    &cur.node_id,
                    &peer,
                    now,
                    true,
                    live_direct,
                    generation,
                )?;
                encode(
                    stored(tx)?.ok_or_else(|| Error::internal("missing signed list"))?,
                    occupied,
                )
            })?;
            s.publish_global("cluster.updated", serde_json::json!({}));
            Ok(reply)
        })
        .await
    }
}
