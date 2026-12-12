use super::{
    MAX_ATTACHMENT_PROBES, MAX_CHUNK_CONCURRENCY, RPC_BODY_MAX, RPC_BYTE_UNIT, RPC_TIMEOUT_DATA,
    RPC_TIMEOUT_SHORT, RpcReq, RpcResp, SyncEngine, ordered_chunks,
};
use crate::{Error, Result};
use futures_util::{StreamExt, stream};
use mygo_state::blobs;
use mygo_state::cluster::sync::blob_state::{
    BRANCH_BLOB_PAGE, MissingBlob, ScopedBlobRef, SeedScan,
};
use mygo_types::{BlobOwnerKind, id::BranchId};
use std::{sync::Arc, time::Duration};
use tokio_util::sync::CancellationToken;

impl SyncEngine {
    pub(in crate::cluster) fn wake_eager_seed(&self) {
        self.seed_changed.notify_one();
    }

    pub(super) async fn maintain_eager_seed(self: Arc<Self>, stopping: CancellationToken) {
        let mut scan = SeedScan::default();
        let mut generation = self.net.membership_gen();
        let mut delay = Duration::ZERO;
        loop {
            tokio::select! {
                _ = stopping.cancelled() => break,
                _ = self.seed_changed.notified() => scan = SeedScan::default(),
                _ = tokio::time::sleep(delay) => (),
            }
            delay = super::ANTI_ENTROPY_INTERVAL;
            let mgen = self.net.membership_gen();
            if generation != mgen {
                generation = mgen;
                scan = SeedScan::default();
            }
            if self.net.online_peer_ids().is_empty() {
                continue;
            }
            let result = std::mem::take(&mut scan).next(&self.db, mgen).await;
            let Ok(Some((page, items))) = result else {
                continue;
            };
            if page.has_more() {
                scan = page;
                delay = Duration::from_millis(250);
            }
            let fetch = stream::iter(items).for_each_concurrent(2, |(source, hash)| {
                let transfer = self.fetch_missing(source, hash, mgen, true);
                async move {
                    let _ = tokio::time::timeout(Duration::from_secs(180), transfer).await;
                }
            });
            tokio::select! {
                _ = stopping.cancelled() => break,
                _ = self.seed_changed.notified() => {
                    scan = SeedScan::default();
                    delay = Duration::ZERO;
                }
                _ = fetch => (),
            }
        }
    }

    pub(super) async fn serve_blob(
        &self,
        peer_id: &str,
        mgen: i64,
        proof: ScopedBlobRef,
        range: Option<(u64, u32)>,
    ) -> Result<(RpcResp, Option<Vec<u8>>)> {
        let bytes = self.db.sync_blob_chunk(peer_id, mgen, proof, range).await?;
        let reply = if bytes.is_some() {
            RpcResp::BlobChunk
        } else {
            RpcResp::BlobAvailable
        };
        Ok((reply, bytes))
    }

    // A replicated source may name bytes previously known only to this receiver. Require the
    // authenticated writer to demonstrate possession before making the new source readable.
    pub(super) async fn verify_source_bytes(
        &self,
        peer: &str,
        mgen: i64,
        proof: ScopedBlobRef,
    ) -> Result<blobs::PreparedBlob> {
        // An empty file has no chunk requests. Its exact source still needs a grant from the writer.
        if proof.byte_len == 0 && !self.probe_blob(peer, mgen, &proof).await {
            return Err(Error::forbidden("empty blob source unavailable"));
        }
        self.download_blob(peer, mgen, &proof).await
    }

    async fn download_blob(
        &self,
        peer: &str,
        mgen: i64,
        proof: &ScopedBlobRef,
    ) -> Result<blobs::PreparedBlob> {
        let total = usize::try_from(proof.byte_len)
            .ok()
            .filter(|n| *n <= mygo_types::MAX_BLOB_BYTES)
            .ok_or_else(|| Error::bad("invalid blob length"))?;
        let (local, remote) = self.db.peer_sync_scopes(peer, mgen).await?;
        proof.authorize(&remote, &local)?;
        let units = (total + total.min(RPC_BODY_MAX * MAX_CHUNK_CONCURRENCY))
            .div_ceil(RPC_BYTE_UNIT)
            .max(1);
        let _budget = self.acquire_staging_budget(units as u32, "blob").await?;
        let chunks = ordered_chunks(total, |offset, len| async move {
            let (local, remote) = self.db.peer_sync_scopes(peer, mgen).await?;
            proof.authorize(&remote, &local)?;
            let req = RpcReq::GetBlobChunk {
                proof: proof.clone(),
                offset: offset as u64,
                len: len as u32,
            };
            let (reply, bytes) = self.rpc(peer, mgen, &req, RPC_TIMEOUT_DATA).await?;
            if !matches!(reply, RpcResp::BlobChunk) {
                return Err(Error::bad("unexpected blob response"));
            }
            Ok(bytes)
        });
        let bytes = blobs::prepare_transfer(chunks, proof.hash, proof.byte_len).await?;
        let (local, remote) = self.db.peer_sync_scopes(peer, mgen).await?;
        proof.authorize(&remote, &local)?;
        Ok(bytes)
    }

    async fn probe_blob(&self, peer: &str, mgen: i64, proof: &ScopedBlobRef) -> bool {
        let Ok(_permit) = self.attachment_probes.acquire().await else {
            return false;
        };
        let Ok((local, remote)) = self.db.peer_sync_scopes(peer, mgen).await else {
            return false;
        };
        if proof.authorize(&remote, &local).is_err() {
            return false;
        }
        let req = RpcReq::HasBlob {
            proof: proof.clone(),
        };
        matches!(self.rpc(peer, mgen, &req, RPC_TIMEOUT_SHORT).await,
                 Ok((RpcResp::BlobAvailable, body)) if body.is_empty())
    }

    async fn fetch_from_holder(
        &self,
        proof: &ScopedBlobRef,
        mgen: i64,
        preferred: Option<&str>,
    ) -> Result<(String, blobs::PreparedBlob)> {
        let mut peers = self.net.online_peer_ids();
        if let Some(writer) = preferred {
            peers.sort_by_key(|p| p != writer);
        }
        // Finish each group of probes before downloading so slow transfers never hold probe slots.
        for group in peers.chunks(MAX_ATTACHMENT_PROBES) {
            let available = futures_util::future::join_all(
                group.iter().map(|peer| self.probe_blob(peer, mgen, proof)),
            )
            .await;
            for (peer, has_blob) in group.iter().zip(available) {
                if has_blob && let Ok(bytes) = self.download_blob(peer, mgen, proof).await {
                    return Ok((peer.clone(), bytes));
                }
            }
        }
        Err(Error::conflict(
            "no online writer supplied the authorized blob",
        ))
    }

    pub(crate) async fn hydrate_pending_revision(
        &self,
        rev: mygo_types::id::RevisionId,
        principal: String,
    ) -> Result<()> {
        let hash = self.db.pending_revision_hash(rev, principal).await?;
        if let Some(hash) = hash {
            self.ensure_blob_ref(BlobOwnerKind::Revision, rev.as_str(), "", hash)
                .await?;
        }
        Ok(())
    }
    pub async fn ensure_blob_ref(
        &self,
        owner_kind: BlobOwnerKind,
        owner_id: &str,
        slot: &str,
        hash: [u8; 32],
    ) -> Result<()> {
        let source = blobs::BlobSource {
            owner_kind,
            owner_id: owner_id.into(),
            slot: slot.into(),
        };
        self.fetch_missing(source, hash, self.net.membership_gen(), false)
            .await
    }

    async fn fetch_missing(
        &self,
        source: blobs::BlobSource,
        hash: [u8; 32],
        mgen: i64,
        eager: bool,
    ) -> Result<()> {
        let lock = self
            .att_locks
            .get_or_insert_with(&hash, || tokio::sync::Mutex::new(()));
        let _guard = lock.lock().await;
        let Some(missing) = MissingBlob::begin(&self.db, source, hash, mgen, eager).await? else {
            return Ok(());
        };
        let (proof, writer) = missing.source();
        let (peer, bytes) = self.fetch_from_holder(proof, mgen, writer).await?;
        missing.commit(&self.db, peer, bytes).await
    }

    pub async fn ensure_branch_blobs(&self, bid: BranchId) -> Result<()> {
        // Query and fetch bounded pages. A failed fetch leaves its reference pending for retry.
        let mut after = (0i64, String::new());
        loop {
            let page = self.db.missing_branch_blobs(bid, after).await?;
            let n = page.len();
            let Some((position, _, slot, _)) = page.last() else {
                break;
            };
            after = (*position, slot.clone());
            for (_, owner, slot, hash) in page {
                self.ensure_blob_ref(BlobOwnerKind::MessagePart, &owner, &slot, hash)
                    .await?;
            }
            if n < BRANCH_BLOB_PAGE {
                break;
            }
        }
        Ok(())
    }
}
