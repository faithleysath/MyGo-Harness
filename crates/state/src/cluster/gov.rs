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
pub use mygo_trust::gov::Member;
use mygo_trust::vault::SignedVault;
use mygo_trust::{
    crypto::derive_cluster_id,
    gov::{Membership, Verified},
};
use rusqlite::{Connection, OptionalExtension, params};

pub const TICKET_PREFIX: &str = "mygo-ticket-v6:";
pub const GRANT_PREFIX: &str = "mygo-grant-v6:";
const IDENTITY_PREFIX: &str = "mygo-identity-v2:";
const MAX_WIRE_STR_BYTES: usize = 512 * 1024;

pub(super) fn stored(conn: &Connection) -> Result<Option<Membership>> {
    let raw: Option<Vec<u8>> = conn
        .prepare_cached("SELECT roster FROM cluster_membership WHERE id=1")?
        .query_row([], |r| r.get(0))
        .optional()?;
    raw.map(|data| {
        postcard::from_bytes(&data).map_err(|_| Error::internal("invalid stored roster"))
    })
    .transpose()
}

// SQLite is exclusive. Verify once on open, then only install Verified lists.
pub(crate) fn verify_stored(conn: &Connection, local: &LocalNode) -> Result<()> {
    match stored(conn)? {
        None if local.cluster_id.is_empty() => Ok(()),
        Some(list) if derive_cluster_id(&list.owner_pubkey)? == local.cluster_id => {
            let canonical = serde_json::to_string(&list.members())
                .map_err(|_| Error::internal("invalid stored member list"))?;
            if !conn
                .prepare("SELECT 1 FROM cluster_membership WHERE id=1 AND member_ids=?")?
                .exists([canonical])?
            {
                return Err(Error::internal("noncanonical member list"));
            }
            let key = list.owner_pubkey;
            if Some(key) != local.owner_pubkey {
                return Err(Error::internal("stored Owner mismatch"));
            }
            if let Some(text) = vault(conn)? {
                SignedVault::parse(&text, key)?;
            }
            list.verify(key)?;
            Ok(())
        }
        _ => Err(Error::internal("cluster membership identity mismatch")),
    }
}

pub(crate) fn members(conn: &Connection) -> Result<Vec<Member>> {
    Ok(stored(conn)?.map(|m| m.members()).unwrap_or_default())
}
pub(crate) fn is_active(conn: &Connection, id: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT 1 FROM cluster_membership m,json_each(m.member_ids) j
        WHERE m.id=1 AND j.value=?",
        )?
        .exists([id])?)
}
pub(crate) fn active_peer(conn: &Connection, id: &str) -> Result<()> {
    if !is_active(conn, id)? {
        return Err(Error::forbidden("inactive device"));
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
    let list = if let Some(old) = stored(tx)? {
        let Some(merged) = old.merge_verified(&verified)? else {
            change.paused = old.member(tx.node_id).is_none();
            return Ok(change);
        };
        for prior in old.members() {
            if prior.node_id == local.node_id {
                continue;
            }
            let current = merged.member(&prior.node_id);
            if current.is_none() {
                purge_peer_local_records(tx, &prior.node_id)?;
                change.disconnected.push(prior.node_id.clone())
            }
        }
        merged
    } else {
        verified.into_list()
    };
    let json = serde_json::to_string(&list.members())
        .map_err(|_| Error::internal("cannot encode members"))?;
    let raw = postcard::to_allocvec(&list).map_err(|_| Error::internal("cannot encode roster"))?;
    tx.execute("INSERT OR REPLACE INTO cluster_membership(id,alg,owner_pubkey,member_ids,roster) VALUES(1,?,?,?,?)",params![list.owner_pubkey.alg,list.owner_pubkey.bytes,json,raw])?;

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
    Ok(OwnerSnapshot {
        local,
        list,
        vault: vault(conn)?,
    })
}

fn vault(conn: &Connection) -> Result<Option<String>> {
    let raw: Option<Vec<u8>> = conn.query_row(
        "SELECT owner_key_vault FROM local_node WHERE id=1",
        [],
        |r| r.get(0),
    )?;
    raw.map(String::from_utf8)
        .transpose()
        .map_err(|_| Error::internal("invalid vault encoding"))
}
pub(super) fn merge_vault(
    tx: &mut DbTx<'_>,
    incoming: Option<String>,
    strict: bool,
) -> Result<bool> {
    let Some(text) = incoming else {
        return Ok(false);
    };
    let local = load_local_node(tx)?;
    active_peer(tx, &local.node_id)?;
    let owner = local
        .owner_pubkey
        .ok_or_else(|| Error::forbidden("missing Owner"))?;
    let current = vault(tx)?;
    if current.as_ref() == Some(&text) {
        return Ok(false);
    }
    let next = SignedVault::parse(&text, owner)?;
    if let Some(old) = current {
        let epoch = SignedVault::parse(&old, owner)?.epoch();
        if next.epoch() <= epoch {
            if strict {
                return Err(Error::conflict("older or conflicting Owner vault"));
            }
            if next.epoch() == epoch {
                tracing::warn!(
                    "concurrent Owner password change; change password again to advance vault epoch"
                );
            }
            return Ok(false);
        }
    }
    tx.execute(
        "UPDATE local_node SET owner_key_vault=? WHERE id=1",
        [text.as_bytes()],
    )?;
    tx.stage_gov();
    Ok(true)
}

fn commit_owner_tx(
    tx: &mut DbTx<'_>,
    base: OwnerSnapshot,
    next: Option<Verified>,
    vault: Option<String>,
) -> Result<Change> {
    let current = owner_snapshot(tx)?;
    if current.local.membership_gen != base.local.membership_gen
        || current.list != base.list
        || current.vault != base.vault
    {
        return Err(Error::conflict("membership or vault changed; retry"));
    }
    let change = if let Some(next) = next {
        install(tx, next)?
    } else {
        Change::default()
    };
    merge_vault(tx, vault, true)?;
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
            Ok(Some(list.workers()))
        })
        .await
    }
    pub async fn owner_snapshot(&self) -> Result<OwnerSnapshot> {
        self.call(|s| owner_snapshot(&s.conn)).await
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
    pub async fn member_sync(
        &self,
        generation: i64,
        peer: String,
    ) -> Result<(Membership, Option<String>)> {
        self.call(move |s| {
            authorize(&s.conn, &peer, generation)?;
            Ok((
                stored(&s.conn)?.ok_or_else(|| Error::forbidden("not clustered"))?,
                vault(&s.conn)?,
            ))
        })
        .await
    }
    pub async fn merge_membership(
        &self,
        generation: i64,
        verified: Verified,
        sender: String,
        vault: Option<String>,
    ) -> Result<Change> {
        self.call(move |s| {
            assert_membership_gen(&s.conn, generation)?;
            let change = s.transaction(|tx| {
                let mut change = install(tx, verified)?;
                // An inactive sender can deliver Owner signatures but cannot install its vault.
                // The caller checks access after this transaction commits.
                if !change.paused && vault.is_some() && is_active(tx, &sender)? {
                    change.changed |= merge_vault(tx, vault, false)?;
                }
                Ok(change)
            })?;
            if change.changed {
                s.publish_global("cluster.updated", serde_json::json!({}));
            }
            Ok(change)
        })
        .await
    }
}
