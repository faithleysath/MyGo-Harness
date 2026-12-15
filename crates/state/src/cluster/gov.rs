mod tokens;
pub use tokens::{
    BootstrapPeer, MAX_GRANT_BOOTSTRAP_PEERS, MAX_TICKET_ADDRS_PER_PEER,
    MAX_TICKET_BOOTSTRAP_PEERS, TicketWire, decode_identity_export, decode_offline_grant,
    decode_ticket, encode_identity_export, encode_ticket,
};
mod admission;
use crate::{
    Error, Result,
    cluster::identity::{
        LocalNode, assert_membership_gen, load_local_node, purge_peer_local_records,
    },
    store::{Db, DbTx},
};
pub use admission::TicketAdmission;
use iroh_base::{SecretKey, Signature};
pub use mygo_trust::gov::Member;
use mygo_trust::{
    acl::{DataScopes, LocalCapCeiling, NodeAcl},
    crypto::{TaggedPubKey, derive_cluster_id},
    gov::{Membership, Verified},
};
use rusqlite::{Connection, OptionalExtension, params};

pub const TICKET_PREFIX: &str = "mygo-ticket-v2:";
pub const GRANT_PREFIX: &str = "mygo-grant-v2:";
const IDENTITY_PREFIX: &str = "mygo-identity-v2:";
const MAX_WIRE_STR_BYTES: usize = 512 * 1024;

fn stored(conn: &Connection) -> Result<Option<Membership>> {
    let row = conn
        .prepare_cached(
            "SELECT format,alg,owner_pubkey,version,member_ids,owner_sig
         FROM cluster_membership WHERE id=1",
        )?
        .query_row([], |r| {
            Ok((
                r.get(0)?,
                TaggedPubKey {
                    alg: r.get(1)?,
                    bytes: r.get(2)?,
                },
                r.get(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, [u8; 64]>(5)?,
            ))
        })
        .optional()?;
    let Some((format, owner_pubkey, version, json, sig)) = row else {
        return Ok(None);
    };
    let members =
        serde_json::from_str(&json).map_err(|_| Error::internal("invalid stored member list"))?;
    Ok(Some(Membership {
        format,
        owner_pubkey,
        version,
        members,
        owner_sig: Signature::from_bytes(&sig),
    }))
}

// SQLite is exclusive. Verify once on open, then only install Verified lists.
pub(crate) fn verify_stored(conn: &Connection, local: &LocalNode) -> Result<()> {
    match stored(conn)? {
        None if local.cluster_id.is_empty() => Ok(()),
        Some(list) if derive_cluster_id(&list.owner_pubkey)? == local.cluster_id => {
            let canonical = serde_json::to_string(&list.members)
                .map_err(|_| Error::internal("invalid stored member list"))?;
            if !conn
                .prepare("SELECT 1 FROM cluster_membership WHERE id=1 AND member_ids=?")?
                .exists([canonical])?
            {
                return Err(Error::internal("noncanonical member list"));
            }
            let key = list.owner_pubkey;
            list.verify(key)?;
            Ok(())
        }
        _ => Err(Error::internal("cluster membership identity mismatch")),
    }
}

pub(crate) fn load_member(conn: &Connection, id: &str) -> Result<Option<Member>> {
    let json: Option<String> = conn
        .prepare_cached(
            "SELECT j.value FROM cluster_membership m,json_each(m.member_ids) j
 WHERE m.id=1 AND m.conflict_digest IS NULL AND json_extract(j.value,'$.node_id')=? LIMIT 1",
        )?
        .query_row([id], |r| r.get(0))
        .optional()?;
    json.map(|s| serde_json::from_str(&s).map_err(|_| Error::internal("invalid member")))
        .transpose()
}

pub(crate) fn members(conn: &Connection) -> Result<Vec<Member>> {
    Ok(stored(conn)?.map(|list| list.members).unwrap_or_default())
}

pub(crate) fn active_peer(conn: &Connection, id: &str) -> Result<Member> {
    load_member(conn, id)?
        .filter(Member::is_active)
        .ok_or_else(|| Error::forbidden("device is absent, expired or membership is in conflict"))
}
pub(crate) fn self_effective_acl(conn: &Connection, ceiling: &LocalCapCeiling) -> Result<NodeAcl> {
    let (clustered, id): (bool, String) = conn
        .prepare_cached("SELECT cluster_id<>'',node_id FROM local_node WHERE id=1")?
        .query_row([], |r| Ok((r.get(0)?, r.get(1)?)))?;
    if !clustered {
        return Ok(ceiling.apply_to_self_acl(&NodeAcl::full_member()));
    }
    if let Some(member) = load_member(conn, &id)?.filter(Member::is_active) {
        return Ok(ceiling.apply_to_self_acl(&member.acl));
    }
    Ok(NodeAcl {
        data: DataScopes::none(),
        ..NodeAcl::observer()
    })
}

#[derive(Default)]
pub struct Change {
    pub changed: bool,
    pub paused: bool,
    pub disconnected: Vec<String>,
}
pub(super) fn install(tx: &mut DbTx<'_>, verified: Verified) -> Result<Change> {
    let list = verified.list();
    let local = load_local_node(tx)?;
    if derive_cluster_id(&list.owner_pubkey)? != local.cluster_id {
        return Err(Error::forbidden("wrong cluster Owner"));
    }
    let mut change = Change::default();
    if let Some(old) = stored(tx)? {
        if old.owner_pubkey != list.owner_pubkey {
            return Err(Error::forbidden("wrong Owner"));
        }
        if list.version < old.version {
            return Err(Error::conflict("membership rollback rejected"));
        }
        if list.version == old.version {
            if old.members != list.members && local.conflict_digest.is_none() {
                let digest = blake3::hash(&list.owner_sig.to_bytes());
                tx.execute(
                    "UPDATE cluster_membership SET conflict_digest=? WHERE id=1",
                    [digest.as_bytes()],
                )?;
                tx.stage_gov();
                change.changed = true;
                change.paused = true;
            } else {
                change.paused = local.conflict_digest.is_some()
            }
            return Ok(change);
        }
        for prior in &old.members {
            if prior.node_id == local.node_id {
                continue;
            }
            let current = list.member(&prior.node_id);
            if current.is_none() {
                purge_peer_local_records(tx, &prior.node_id)?;
            }
            if current.is_none_or(|m| !m.is_active() || m.acl != prior.acl) {
                change.disconnected.push(prior.node_id.clone())
            }
        }
    }
    let json = serde_json::to_string(&list.members)
        .map_err(|_| Error::internal("cannot encode members"))?;
    tx.execute(
        "INSERT OR REPLACE INTO cluster_membership(
             id,format,alg,owner_pubkey,version,member_ids,owner_sig,conflict_digest
         ) VALUES(1,?,?,?,?,?,?,NULL)",
        params![
            list.format,
            list.owner_pubkey.alg,
            list.owner_pubkey.bytes,
            list.version,
            json,
            list.owner_sig.to_bytes()
        ],
    )?;
    change.changed = true;
    change.paused = !list.member(tx.node_id).is_some_and(Member::is_active);
    tx.stage_gov();
    tx.stage_peers_changed();
    Ok(change)
}

fn revise(
    tx: &mut DbTx<'_>,
    key: &SecretKey,
    id: &str,
    member: Option<Member>,
    admit: bool,
) -> Result<Change> {
    let local = load_local_node(tx)?;
    let signed = signed_revision(tx, &local, key, id, member, admit)?;
    install(tx, signed)
}

fn signed_revision(
    conn: &Connection,
    local: &LocalNode,
    key: &SecretKey,
    id: &str,
    member: Option<Member>,
    admit: bool,
) -> Result<Verified> {
    if local.owner_pubkey != Some(TaggedPubKey::new(key.public())) {
        return Err(Error::forbidden("wrong Owner key"));
    }
    let mut entries = members(conn)?;
    if !entries
        .iter()
        .any(|m| m.node_id == local.node_id && m.is_active())
    {
        return Err(Error::forbidden("inactive management device"));
    }
    if admit && local.conflict_digest.is_some() {
        return Err(Error::conflict(
            "resolve membership conflict before pairing",
        ));
    }
    if id == local.node_id && member.as_ref().is_none_or(|m| !m.is_active()) {
        return Err(Error::bad("cannot remove or expire this device"));
    }
    let existing = entries.iter().position(|m| m.node_id == id);
    match (existing, admit, member) {
        (None, true, Some(m)) => entries.push(m),
        (Some(i), false, Some(m)) => entries[i] = m,
        (Some(i), false, None) => {
            entries.remove(i);
        }
        _ => return Err(Error::conflict("device already paired or missing")),
    }
    let next = local
        .version
        .checked_add(1)
        .ok_or_else(|| Error::conflict("membership version exhausted"))?;
    Ok(Membership::sign(key, next, entries)?)
}
impl Db {
    pub async fn change_member(
        &self,
        key: SecretKey,
        id: String,
        member: Option<Member>,
    ) -> Result<Change> {
        self.call(move |s| {
            if member.as_ref().is_some_and(|m| m.node_id != id) {
                return Err(Error::bad("member id mismatch"));
            }
            let change = s.transaction(|tx| revise(tx, &key, &id, member, false))?;
            s.publish_global("cluster.updated", serde_json::json!({}));
            Ok(change)
        })
        .await
    }
    pub async fn membership(&self, generation: i64, peer: Option<String>) -> Result<Membership> {
        self.call(move |s| {
            assert_membership_gen(&s.conn, generation)?;
            let list = stored(&s.conn)?.ok_or_else(|| Error::forbidden("not clustered"))?;
            for id in std::iter::once(&s.local_node_id).chain(peer.iter()) {
                if !list.member(id).is_some_and(Member::is_active) {
                    return Err(Error::forbidden("inactive device"));
                }
            }
            Ok(list)
        })
        .await
    }
    pub async fn merge_membership(&self, generation: i64, verified: Verified) -> Result<Change> {
        self.call(move |s| {
            assert_membership_gen(&s.conn, generation)?;
            let local = load_local_node(&s.conn)?;
            let list = verified.list();
            if local.owner_pubkey == Some(list.owner_pubkey)
                && local.version == list.version
                && s.conn
                    .prepare_cached("SELECT 1 FROM cluster_membership WHERE id=1 AND owner_sig=?")?
                    .exists([list.owner_sig.to_bytes()])?
            {
                return Ok(Change {
                    paused: local.conflict_digest.is_some()
                        || !list.member(&local.node_id).is_some_and(Member::is_active),
                    ..Change::default()
                });
            }
            let change = s.transaction(|tx| install(tx, verified))?;
            if change.changed {
                s.publish_global("cluster.updated", serde_json::json!({}));
            }
            Ok(change)
        })
        .await
    }
}
