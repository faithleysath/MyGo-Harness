use super::stored;
use crate::{
    Error, Result,
    cluster::identity::{
        self, OccupiedNames, collect_occupied_names, load_local_node, upsert_peer,
    },
    store::Db,
};
use iroh_base::Signature;
use mygo_trust::{
    gov::{Member, Membership},
    identity::PeerInfo,
};

pub struct TicketAdmission {
    pub generation: i64,
    pub version: i64,
    pub deadline: i64,
    pub next_sig: Signature,
    pub peer: PeerInfo,
    pub member: Member,
}

impl Db {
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
                } = admission;
                let cur = load_local_node(tx)?;
                let now = mygo_base::utc::now_ms();
                if cur.membership_gen != generation
                    || cur.version != version
                    || cur.conflict_digest.is_some()
                    || now >= deadline
                    || peer.node_id != member.node_id
                {
                    return Err(Error::conflict("stale or expired ticket"));
                }
                identity::validate_peer_fields(&peer)?;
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
                // Verification also binds every unchanged member  to the issuance snapshot.
                super::install(tx, next.verify(owner)?)?;
                let occupied = collect_occupied_names(tx, &peer.node_id)?;
                upsert_peer(tx, &cur.node_id, &peer, now)?;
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
