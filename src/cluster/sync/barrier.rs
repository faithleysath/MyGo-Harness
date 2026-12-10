use super::*;
use crate::cluster::{
    crypto::{self, MlDsaKeyPair, TaggedPubKey, TaggedSig},
    gov::GovNodeRecord,
};
use std::collections::BTreeMap;

type Vector = BTreeMap<String, i64>;
#[derive(Serialize, Deserialize, Clone)]
pub(in crate::cluster) struct Barrier {
    cluster: String,
    leader: String,
    target: String,
    signer: String,
    nonce: String,
    epoch: i64,
    vectors: BTreeMap<String, Vector>,
}
#[derive(Serialize, Deserialize, Clone)]
pub(in crate::cluster) struct SignedBarrier {
    body: Barrier,
    signature: TaggedSig,
}
impl SignedBarrier {
    #[allow(
        clippy::too_many_arguments,
        reason = "bind cluster, endpoints, authority and scoped cut to one signed proposal"
    )]
    pub(in crate::cluster) fn sign(
        cluster: &str,
        leader: &str,
        signer: &str,
        key: &MlDsaKeyPair,
        nonce: &str,
        peer: &GovNodeRecord,
        epoch: i64,
        vectors: &BTreeMap<String, Vector>,
    ) -> Result<Self> {
        let mut visible = BTreeMap::new();
        for (scope, allowed) in [
            ("workspace", peer.acl.data.sessions_write),
            ("calls", peer.acl.data.sessions_write),
            ("catalog", peer.acl.data.catalog_write),
            ("secrets", peer.acl.data.secrets_write),
        ] {
            if allowed {
                visible.insert(
                    scope.to_string(),
                    vectors.get(scope).cloned().unwrap_or_default(),
                );
            }
        }
        let body = Barrier {
            cluster: cluster.into(),
            leader: leader.into(),
            target: peer.node_id.clone(),
            signer: signer.into(),
            nonce: nonce.into(),
            epoch,
            vectors: visible,
        };
        let raw = postcard::to_allocvec(&body).map_err(|e| Error::internal(e.to_string()))?;
        let signature = key.sign(b"mygo-prepare-epoch", &raw)?;
        Ok(Self { body, signature })
    }
}
impl SyncEngine {
    pub(super) async fn accept_barrier(
        &self,
        peer: &str,
        mgen: i64,
        proposal: SignedBarrier,
    ) -> Result<()> {
        let SignedBarrier { body, signature } = proposal;
        if body.leader != peer
            || body.target != self.net.local_node_id()
            || body.nonce.len() != 64
            || body.epoch < 2
            || body.vectors.is_empty()
            || body.vectors.len() > 4
        {
            return Err(Error::bad("invalid epoch proposal"));
        }
        let signer = body.signer.clone();
        let leader = body.leader.clone();
        let cluster = body.cluster.clone();
        let key=self.db.call(move|s|{assert_membership_gen(&s.conn,mgen)?;s.conn.prepare_cached("SELECT a.alg,a.public_key FROM gov_admins a JOIN local_node l ON l.cluster_id=? WHERE a.admin_key_id=? AND a.bound_node_id=? AND a.revoked=0 AND (a.expires_at IS NULL OR a.expires_at>?)")?.query_row(params![cluster,signer,leader,crate::utc::now_ms()],|r|Ok(TaggedPubKey{alg:r.get(0)?,bytes:r.get(1)?})).optional()?.ok_or_else(||Error::forbidden("epoch signer is not an active Admin"))}).await?;
        let raw = postcard::to_allocvec(&body).map_err(|e| Error::bad(e.to_string()))?;
        self.run_blocking(move || {
            crypto::verify_tagged(&key, b"mygo-prepare-epoch", &raw, &signature)
        })
        .await??;
        self.db.call(move|s|s.transaction_silent(|tx|{
            assert_membership_gen(tx,mgen)?;
            if !tx.prepare_cached("SELECT 1 FROM gov_admins WHERE admin_key_id=? AND bound_node_id=? AND revoked=0 AND (expires_at IS NULL OR expires_at>?)")?.exists(params![body.signer,body.leader,crate::utc::now_ms()])? {return Err(Error::forbidden("epoch signer revoked"));}
            for (scope,vector) in body.vectors {
                if !matches!(scope.as_str(),"workspace"|"calls"|"secrets"|"catalog") || vector.len()>256{return Err(Error::bad("invalid barrier scope"));}
                let prev:i64=tx.query_row("SELECT coalesce(max(epoch),1) FROM sync_epochs WHERE scope=?",[&scope],|r|r.get(0))?;
                let local:Vector=tx.prepare_cached("SELECT writer_id,applied_seq FROM sync_watermarks WHERE scope=? AND epoch=? AND applied_seq>0")?.query_map((&scope,prev),|r|Ok((r.get(0)?,r.get(1)?)))?.collect::<rusqlite::Result<_>>()?;
                if prev.checked_add(1)!=Some(body.epoch) || vector!=local || tx.prepare_cached("SELECT 1 FROM op_staging WHERE scope=? LIMIT 1")?.exists([&scope])? {return Err(Error::conflict("writer is not at the proposed contiguous watermarks"));}
                let n=tx.execute("INSERT INTO epoch_barriers(scope,next_epoch,leader,nonce) VALUES(?,?,?,?) ON CONFLICT(scope) DO UPDATE SET nonce=excluded.nonce WHERE leader=excluded.leader AND next_epoch=excluded.next_epoch",params![scope,body.epoch,body.leader,body.nonce])?;
                if n!=1{return Err(Error::conflict("another administrator is preparing this epoch"));}
            }
            Ok(())
        })).await
    }
    pub(super) async fn release_barrier(
        &self,
        peer: String,
        mgen: i64,
        nonce: String,
    ) -> Result<()> {
        self.db
            .call(move |s| {
                s.transaction_silent(|tx| {
                    assert_membership_gen(tx, mgen)?;
                    tx.execute(
                        "DELETE FROM epoch_barriers WHERE leader=? AND nonce=?",
                        (peer, nonce),
                    )?;
                    Ok(())
                })
            })
            .await
    }
    pub(in crate::cluster) async fn prepare_barriers(
        &self,
        mgen: i64,
        proposals: &[SignedBarrier],
    ) -> Result<()> {
        for p in proposals {
            let result = self
                .rpc(
                    &p.body.target,
                    mgen,
                    &RpcReq::PrepareBarrier(Box::new(p.clone())),
                    RPC_TIMEOUT_DATA,
                )
                .await;
            if !matches!(result, Ok((RpcResp::Ack, _))) {
                self.abort_barriers(mgen, proposals).await;
                return Err(Error::conflict(
                    "not all active writers acknowledged the epoch cut",
                ));
            }
        }
        Ok(())
    }
    pub(in crate::cluster) async fn abort_barriers(&self, mgen: i64, proposals: &[SignedBarrier]) {
        for p in proposals {
            let _ = self
                .rpc(
                    &p.body.target,
                    mgen,
                    &RpcReq::AbortBarrier {
                        nonce: p.body.nonce.clone(),
                    },
                    RPC_TIMEOUT_SHORT,
                )
                .await;
        }
    }
    pub(in crate::cluster) async fn announce_epoch(&self, mgen: i64, proposals: &[SignedBarrier]) {
        for p in proposals {
            let _ = self
                .rpc(&p.body.target, mgen, &RpcReq::PullJournal, RPC_TIMEOUT_DATA)
                .await;
        }
    }
}
