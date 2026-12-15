use super::stored;
use crate::{
    Error, Result,
    cluster::identity::{
        self, OccupiedNames, collect_occupied_names, load_local_node, upsert_peer,
    },
    store::Db,
};

use mygo_trust::{
    gov::{Entry, Membership},
    identity::PeerInfo,
};

pub struct TicketAdmission {
    pub generation: i64,
    pub baseline: u64,
    pub deadline: i64,
    pub peer: PeerInfo,
    pub member: Entry,
}

impl Db {
    pub async fn admit_ticket(
        &self,
        admission: TicketAdmission,
        encode: impl FnOnce(Membership, Option<String>, OccupiedNames) -> Result<Vec<u8>>
        + Send
        + 'static,
    ) -> Result<Vec<u8>> {
        self.call(move |s| {
            let reply = s.transaction(|tx| {
                let TicketAdmission {
                    generation,
                    baseline,
                    deadline,
                    peer,
                    member,
                } = admission;
                let cur = load_local_node(tx)?;
                let now = mygo_base::utc::now_ms();
                if cur.membership_gen != generation
                    || now >= deadline
                    || peer.node_id != member.node_id
                {
                    return Err(Error::conflict("stale or expired ticket"));
                }
                identity::validate_peer_fields(&peer)?;
                super::active_peer(tx, &cur.node_id)?;
                let next = stored(tx)?.ok_or_else(|| Error::conflict("missing membership"))?;
                if next.entry(&peer.node_id).map_or(0, |e| e.epoch) != baseline {
                    return Err(Error::conflict("target eligibility changed"));
                }
                super::install(tx, next.admit(member)?)?;
                let occupied = collect_occupied_names(tx, &peer.node_id)?;
                upsert_peer(tx, &cur.node_id, &peer, now)?;
                encode(
                    stored(tx)?.ok_or_else(|| Error::internal("missing signed list"))?,
                    super::vault(tx)?,
                    occupied,
                )
            })?;
            s.publish_global("cluster.updated", serde_json::json!({}));
            Ok(reply)
        })
        .await
    }
}
