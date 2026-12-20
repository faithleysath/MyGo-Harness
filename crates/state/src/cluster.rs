use super::*;
use mygo_foundation::trust::{crypto::derive_cluster_id, gov::Membership, vault::SignedVault};

pub(super) fn current(db: &Db) -> Result<(Option<Membership>, Option<String>)> {
    let (cid,roster,vault):(Option<String>,Option<String>,Option<String>)=db.query_row("select n.cluster_id,signed_roster,owner_key_vault from local_node n left join cluster_membership m using(cluster_id)",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    let Some(cid) = cid else {
        return Ok((None, None));
    };
    let list: Membership = serde_json::from_str(&roster.ok_or(Storage)?).map_err(|_| Storage)?;
    let key = list.owner_pubkey;
    if derive_cluster_id(&key).map_err(|_| Invalid)? != cid {
        return Err(Invalid);
    }
    if let Some(v) = &vault {
        SignedVault::parse(v, key).map_err(|_| Forbidden)?;
    }
    Ok((
        Some(list.verify(key).map_err(|_| Forbidden)?.into_list()),
        vault,
    ))
}

pub(super) fn merge(db: &Db, roster: V, vault: Option<String>, join: bool) -> Result<V> {
    let (old, prev) = current(db)?;
    if join != old.is_none() {
        return Err(Conflict);
    }
    let list: Membership = serde_json::from_value(roster).map_err(|_| Invalid)?;
    let key = old.as_ref().map_or(list.owner_pubkey, |o| o.owner_pubkey);
    let verified = list.verify(key).map_err(|_| Forbidden)?;
    let cid = derive_cluster_id(&key).map_err(|_| Invalid)?;
    let list = if let Some(old) = old {
        old.merge_verified(&verified)
            .map_err(|_| Conflict)?
            .unwrap_or(old)
    } else {
        let id: String = db.query_row("select node_id from local_node", [], |r| r.get(0))?;
        if verified.list().member(&id).is_none() {
            return Err(Forbidden);
        }
        verified.into_list()
    };
    let rank = |v: &Option<String>| -> Result<u64> {
        v.as_deref()
            .map(|s| {
                SignedVault::parse(s, key)
                    .map(|v| v.epoch())
                    .map_err(|_| Forbidden)
            })
            .unwrap_or(Ok(0))
    };
    let vault = if (rank(&vault)?, &vault) > (rank(&prev)?, &prev) {
        vault
    } else {
        prev
    };
    db.execute(
        "insert or replace into cluster_membership values(?,?,?,?,?)",
        params![cid, key.alg, json!(key), json!(list), vault],
    )?;
    db.execute(
        "update local_node set cluster_id=?,membership_gen=membership_gen+1",
        [&cid],
    )?;
    sync::touch(db, "cluster_membership", &cid)?;
    Ok(json!({"roster":list,"vault":vault}))
}
impl Ledger {
    pub async fn observe(&self, id: String) -> Result<()> {
        self.run(true,move|db|{
 db.execute("insert into cluster_peers values(?1,'','','','',0,?2) on conflict(node_id) do update set last_seen_at=?2 where last_seen_at<?2-60000",params![id,now_ms()])?;
 Ok(())
 }).await
    }
    pub async fn identity(&self) -> Result<([u8; 32], V)> {
        self.run(false, |db| {
            let key: Vec<u8> =
                db.query_row("select iroh_secret_key from local_node", [], |r| r.get(0))?;
            let (list, vault) = current(db)?;
            Ok((
                key.try_into().map_err(|_| Storage)?,
                json!({"roster":list,"vault":vault}),
            ))
        })
        .await
    }
    pub async fn membership(&self, v: V, join: bool) -> Result<V> {
        self.run(true, move |db| {
            merge(
                db,
                v["roster"].clone(),
                v["vault"].as_str().map(str::to_owned),
                join,
            )
        })
        .await
    }
}
