mod status;
pub use status::{ClusterSnapshot, SelfGovernanceSummary};
mod peers;
pub use peers::ResolvedNode;
pub(crate) use peers::{
    count_peers, get_peer, list_peers, purge_peer_local_records, resolve_node_target, upsert_peer,
};
mod membership;
pub use membership::JoinCluster;
pub(crate) use membership::collect_occupied_names;

use super::SecretKey;
use mygo_trust::{
    crypto::{TaggedPubKey, generate_random_32},
    identity::{PeerInfo, validate_node_description, validate_node_name},
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

pub const MAX_CLUSTER_PEERS: usize = mygo_trust::gov::MAX_MEMBERS - 1;
const MAX_ENTITY_NAME_BYTES: usize = 128;
const MAX_NODE_TAG_BYTES: usize = 48;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct NamedEntry {
    pub id: String,
    pub name: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct OccupiedNames {
    #[serde(default)]
    pub nodes: Vec<String>,
    #[serde(default)]
    pub providers: Vec<NamedEntry>,
    #[serde(default)]
    pub mcp_servers: Vec<NamedEntry>,
}

#[derive(Clone, Debug, Serialize)]
pub struct NameRename {
    pub from: String,
    pub to: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct EntryRename {
    pub id: String,
    pub from: String,
    pub to: String,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct JoinRenames {
    pub node: Option<NameRename>,
    pub providers: Vec<EntryRename>,
    pub mcp_servers: Vec<EntryRename>,
}

pub struct JoinOutcome {
    pub cluster_id: String,
    pub peer: PeerInfo,
    pub renamed: JoinRenames,
}

#[derive(Clone)]
pub struct LocalNode {
    pub node_id: String,
    pub cluster_id: String,
    pub owner_pubkey: Option<TaggedPubKey>,
    pub name: String,
    pub description: String,
    pub eager_seed: bool,
    pub meta_seq: i64,
    pub version: i64,
    pub conflict_digest: Option<[u8; 32]>,
    pub membership_gen: i64,
}

impl LocalNode {
    pub fn is_clustered(&self) -> bool {
        !self.cluster_id.is_empty() && self.owner_pubkey.is_some()
    }
}

pub(crate) fn validate_peer_fields(peer: &PeerInfo) -> Result<()> {
    Ok(mygo_trust::identity::validate_peer_fields(peer)?)
}

pub(crate) fn ensure_local_node(
    conn: &Connection,
    default_node_name: fn() -> String,
) -> Result<()> {
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM local_node WHERE id=1)",
        [],
        |r| r.get(0),
    )?;
    if exists {
        return Ok(());
    }
    let iroh_secret = generate_random_32()?;
    let node_id = SecretKey::from_bytes(&iroh_secret).public().to_string();
    let mut epoch_bytes = [0u8; 16];
    getrandom::fill(&mut epoch_bytes).map_err(|_| Error::internal("entropy unavailable"))?;
    let mut db_epoch = String::with_capacity(32);
    for b in epoch_bytes {
        use std::fmt::Write;
        let _ = write!(db_epoch, "{b:02x}");
    }
    let name = default_node_name();
    conn.execute(
        "INSERT INTO local_node(id,iroh_secret_key,node_id,name,db_epoch) VALUES(1,?1,?2,?3,?4)",
        params![iroh_secret.as_slice(), node_id, name, db_epoch],
    )?;
    Ok(())
}

pub(crate) fn load_local_node(conn: &Connection) -> Result<LocalNode> {
    conn.query_row(
        "SELECT n.node_id,n.cluster_id,m.alg,m.owner_pubkey,n.name,n.description,
         n.meta_seq,n.membership_gen,n.eager_seed,coalesce(m.version,0),m.conflict_digest
         FROM local_node n LEFT JOIN cluster_membership m ON m.id=n.id WHERE n.id=1",
        [],
        |r| {
            let owner_pubkey = match r.get::<_, Option<u8>>(2)? {
                Some(alg) => Some(TaggedPubKey {
                    alg,
                    bytes: r.get(3)?,
                }),
                None => None,
            };
            Ok(LocalNode {
                node_id: r.get(0)?,
                cluster_id: r.get(1)?,
                owner_pubkey,
                name: r.get(4)?,
                description: r.get(5)?,
                meta_seq: r.get(6)?,
                membership_gen: r.get(7)?,
                eager_seed: r.get(8)?,
                version: r.get(9)?,
                conflict_digest: r.get(10)?,
            })
        },
    )
    .map_err(Into::into)
}

fn update_self_meta(
    conn: &Connection,
    name: Option<String>,
    description: Option<String>,
) -> Result<LocalNode> {
    let current = load_local_node(conn)?;
    let next_name = match name {
        Some(n) => validate_node_name(&n)?,
        None => current.name,
    };
    let next_desc = match description {
        Some(d) => validate_node_description(&d)?,
        None => current.description,
    };
    conn.execute(
        "UPDATE local_node SET name=?1, description=?2, meta_seq=meta_seq+1 WHERE id=1",
        params![next_name, next_desc],
    )?;
    load_local_node(conn)
}

pub fn self_peer_info(local: &LocalNode) -> PeerInfo {
    let now = mygo_base::utc::now_ms();
    PeerInfo {
        node_id: local.node_id.clone(),
        name: local.name.clone(),
        description: local.description.clone(),
        os: std::env::consts::OS.to_owned(),
        arch: std::env::consts::ARCH.to_owned(),
        meta_seq: local.meta_seq,
        last_seen_at: now,
    }
}

pub(crate) fn assert_membership_gen(conn: &Connection, expected_gen: i64) -> Result<()> {
    let current_gen: i64 = conn.query_row(
        "SELECT membership_gen FROM local_node WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    if current_gen != expected_gen {
        return Err(Error::conflict(
            "cluster membership changed during synchronization",
        ));
    }
    Ok(())
}
