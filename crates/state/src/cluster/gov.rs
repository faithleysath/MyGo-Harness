mod tokens;
pub use tokens::{
    OfflineGrantWire, TicketWire, decode_identity_export, decode_offline_grant, decode_ticket,
    encode_identity_export, encode_offline_grant, encode_ticket,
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
use iroh_base::Signature;
pub use mygo_trust::gov::Member;
use mygo_trust::{
    crypto::{TaggedPubKey, derive_cluster_id},
    gov::{Membership, Verified},
};
use rusqlite::{Connection, OptionalExtension, params};

pub const TICKET_PREFIX: &str = "mygo-ticket-v5:";
pub const GRANT_PREFIX: &str = "mygo-grant-v5:";
const IDENTITY_PREFIX: &str = "mygo-identity-v2:";
const MAX_WIRE_STR_BYTES: usize = 512 * 1024;

pub(super) fn stored(conn: &Connection) -> Result<Option<Membership>> {
    let row = conn
        .prepare_cached(
            "SELECT format,alg,owner_pubkey,version,member_ids,owner_sig,owner_node_id,workers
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
                r.get(6)?,
                r.get::<_, String>(7)?,
            ))
        })
        .optional()?;
    let Some((format, owner_pubkey, version, json, sig, owner_node_id, workers)) = row else {
        return Ok(None);
    };
    let members =
        serde_json::from_str(&json).map_err(|_| Error::internal("invalid stored member list"))?;
    Ok(Some(Membership {
        format,
        owner_pubkey,
        version,
        members,
        owner_node_id,
        workers: serde_json::from_str(&workers)
            .map_err(|_| Error::internal("invalid stored workers"))?,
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

pub(crate) fn members(conn: &Connection) -> Result<Vec<Member>> {
    Ok(stored(conn)?.map(|m| m.members).unwrap_or_default())
}
pub(crate) fn is_active(conn: &Connection, id: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT 1 FROM cluster_membership m,json_each(m.member_ids) j
        WHERE m.id=1 AND m.conflict_digest IS NULL AND j.value=?",
        )?
        .exists([id])?)
}
pub(crate) fn active_peer(conn: &Connection, id: &str) -> Result<()> {
    if !is_active(conn, id)? {
        return Err(Error::forbidden("inactive device or membership conflict"));
    }
    Ok(())
}
pub(crate) fn authorize(conn: &Connection, peer: &str, generation: i64) -> Result<()> {
    assert_membership_gen(conn, generation)?;
    let local: String = conn
        .prepare_cached("SELECT node_id FROM local_node WHERE id=1")?
        .query_row([], |r| r.get(0))?;
    active_peer(conn, &local)?;
    active_peer(conn, peer)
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
            if old.digest()? != list.digest()? && local.conflict_digest.is_none() {
                let digest = list.digest()?;
                tx.execute(
                    "UPDATE cluster_membership SET conflict_digest=? WHERE id=1",
                    [digest],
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
                change.disconnected.push(prior.node_id.clone())
            }
        }
    }
    let json = serde_json::to_string(&list.members)
        .map_err(|_| Error::internal("cannot encode members"))?;
    tx.execute(
        "INSERT OR REPLACE INTO cluster_membership(
             id,format,alg,owner_pubkey,version,member_ids,owner_sig,owner_node_id,workers,conflict_digest
         ) VALUES(1,?,?,?,?,?,?,?,?,NULL)",
        params![
            list.format,
            list.owner_pubkey.alg,
            list.owner_pubkey.bytes,
            list.version,
            json,
            list.owner_sig.to_bytes(),
            list.owner_node_id,
            serde_json::to_string(&list.workers).map_err(|_| Error::internal("encode workers"))?
        ],
    )?;
    if list.owner_node_id != local.node_id {
        tx.execute(
            "UPDATE local_node SET owner_key_vault=NULL WHERE id=1 AND owner_key_vault IS NOT NULL",
            [],
        )?;
    }
    change.changed = true;
    change.paused = list.member(tx.node_id).is_none();
    tx.stage_gov();
    tx.stage_peers_changed();
    Ok(change)
}

pub struct OwnerSnapshot {
    pub local: LocalNode,
    pub list: Membership,
    pub vault: Option<String>,
}

fn owner_snapshot(conn: &Connection) -> Result<OwnerSnapshot> {
    let local = load_local_node(conn)?;
    let list = stored(conn)?.ok_or_else(|| Error::conflict("not clustered"))?;
    if list.member(&local.node_id).is_none() {
        return Err(Error::forbidden("inactive member"));
    }
    let vault: Option<Vec<u8>> = conn.query_row(
        "SELECT owner_key_vault FROM local_node WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    Ok(OwnerSnapshot {
        local,
        list,
        vault: vault
            .map(String::from_utf8)
            .transpose()
            .map_err(|_| Error::internal("invalid vault encoding"))?,
    })
}

fn commit_owner_tx(
    tx: &mut DbTx<'_>,
    base: OwnerSnapshot,
    next: Option<Verified>,
    vault: Option<String>,
) -> Result<Change> {
    let current = owner_snapshot(tx)?;
    if current.local.membership_gen != base.local.membership_gen
        || current.list.owner_sig != base.list.owner_sig
        || current.local.conflict_digest != base.local.conflict_digest
        || current.vault != base.vault
    {
        return Err(Error::conflict("membership or vault changed; retry"));
    }
    let change = if let Some(next) = next {
        install(tx, next)?
    } else {
        Change::default()
    };
    tx.execute(
        "UPDATE local_node SET owner_key_vault=? WHERE id=1",
        [vault.as_deref().map(str::as_bytes)],
    )?;
    Ok(change)
}

impl Db {
    pub async fn cluster_workers(&self) -> Result<Option<Vec<mygo_trust::gov::Worker>>> {
        self.call(|s| {
            let Some(list) = stored(&s.conn)? else {
                return Ok(None);
            };
            if !is_active(&s.conn, &s.local_node_id)? {
                return Ok(Some(vec![]));
            }
            Ok(Some(list.workers))
        })
        .await
    }
    pub async fn owner_snapshot(&self) -> Result<OwnerSnapshot> {
        self.call(|s| owner_snapshot(&s.conn)).await
    }
    // Only the sender announces this revision after receiving our durable ACK.
    pub async fn accept_owner_transfer(
        &self,
        base: OwnerSnapshot,
        next: Verified,
        vault: String,
    ) -> Result<Change> {
        self.call(move |s| {
            s.conn.pragma_update(None, "synchronous", "FULL")?;
            let result =
                s.transaction_silent(|tx| commit_owner_tx(tx, base, Some(next), Some(vault)));
            s.conn.pragma_update(None, "synchronous", "NORMAL")?;
            let change = result?;
            s.publish_global("cluster.updated", serde_json::json!({}));
            Ok(change)
        })
        .await
    }
    pub async fn commit_owner(
        &self,
        base: OwnerSnapshot,
        next: Option<Verified>,
        vault: Option<String>,
    ) -> Result<Change> {
        self.call(move |s| {
            let change = s.transaction(|tx| commit_owner_tx(tx, base, next, vault))?;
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
                if list.member(id).is_none() {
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
                        || list.member(&local.node_id).is_none(),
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
