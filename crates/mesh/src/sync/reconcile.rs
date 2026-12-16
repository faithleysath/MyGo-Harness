use super::*;
use mygo_state::blobs;
use mygo_state::cluster::sync::index::{
    BATCH_BYTES, Expansion, HEX, LEAF_LIMIT, PrefixPage, RECORD_BYTES, RecordPage, valid_summary,
    verify_batch,
};
use mygo_state::cluster::sync::reconcile::{ApplyOutcome, Change, RecordPull, Revision};
use mygo_state::cluster::sync::{config_records::ConfigRecord, dialogue, metadata};
use serde_json::Value;

pub(super) const PREFIX_RESPONSE_MAX: usize = LEAF_LIMIT * 64 + 128;
const ROUND_STEPS: usize = 64;
const ROUND_BYTES: usize = 16 * 1024 * 1024;
const ROUND_TIME: Duration = Duration::from_secs(2);

pub(super) fn read_page<'de, D, T>(decoder: D) -> std::result::Result<Vec<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    struct Page<T>(std::marker::PhantomData<T>);
    impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for Page<T> {
        type Value = Vec<T>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a bounded record page")
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            use serde::de::Error as _;
            let len = seq.size_hint().unwrap_or(0);
            if len > LEAF_LIMIT {
                return Err(A::Error::custom("record page exceeds key limit"));
            }
            let mut page = Vec::with_capacity(len);
            while let Some(item) = seq.next_element()? {
                if page.len() == LEAF_LIMIT {
                    return Err(A::Error::custom("record page exceeds key limit"));
                }
                page.push(item);
            }
            Ok(page)
        }
    }
    decoder.deserialize_seq(Page(std::marker::PhantomData))
}

#[derive(Serialize, Deserialize)]
pub(super) struct RecordStream {
    kind: String,
    leaf: Leaf,
    len: u32,
}

#[derive(Default, Clone, Copy)]
struct Issues {
    pending: usize,
    rejected: usize,
    failed: bool,
}
impl Issues {
    fn any(self) -> bool {
        self.pending != 0 || self.rejected != 0 || self.failed
    }
}

struct Budget {
    started: Instant,
    steps: usize,
    bytes: usize,
}
impl Budget {
    fn spent(&self) -> bool {
        self.steps >= ROUND_STEPS
            || self.bytes >= ROUND_BYTES
            || self.started.elapsed() >= ROUND_TIME
    }
}

// Queue child fingerprints under the first missing parent. Overflow is retried
// on the next prefix walk, along with changes behind the cursor.
const MAX_BLOCKED: usize = 4096;
pub(super) struct Walk {
    start_root: PrefixSummary,
    root_pending: bool,
    prefix: String,
    siblings: Vec<Vec<(u8, PrefixSummary)>>,
    leaves: Vec<Leaf>,
    batch_limit: usize,
    issues: Issues,
    changed: bool,
    waiting: HashMap<[u8; 32], Vec<Leaf>>,
    blocked: usize,
}
impl Walk {
    fn new(root: PrefixSummary) -> Self {
        Self {
            start_root: root,
            root_pending: true,
            prefix: String::new(),
            siblings: Vec::new(),
            leaves: Vec::new(),
            batch_limit: LEAF_LIMIT,
            issues: Issues::default(),
            changed: false,
            waiting: HashMap::new(),
            blocked: 0,
        }
    }

    fn next_prefix(&mut self) -> Option<(String, PrefixSummary)> {
        if std::mem::take(&mut self.root_pending) {
            return Some((String::new(), self.start_root));
        }
        while let Some(children) = self.siblings.last_mut() {
            if let Some((digit, expected)) = children.pop() {
                self.prefix.truncate(self.siblings.len() - 1);
                self.prefix.push(HEX[usize::from(digit)] as char);
                return Some((self.prefix.clone(), expected));
            }
            self.siblings.pop();
        }
        None
    }

    // A failed stream may have contained only the first requested record. Narrow a failed
    // batch until that key is isolated, and keep every other key on the worklist.
    fn split_failed_batch(&mut self, leaves: Vec<Leaf>) -> bool {
        if leaves.len() == 1 {
            return false;
        }
        self.batch_limit = leaves.len().div_ceil(2);
        self.leaves.extend(leaves);
        true
    }

    fn pending(&self) -> bool {
        self.root_pending
            || !self.leaves.is_empty()
            || self.siblings.iter().any(|rest| !rest.is_empty())
    }
}

pub(super) struct PullRound {
    pub(super) catalog_rows: usize,
    pub(super) graph_changed: bool,
    pub(super) changed: bool,
    pub(super) complete: bool,
    pub(super) more: bool,
    issues: Issues,
}
impl PullRound {
    pub(super) fn status(&self) -> Option<String> {
        let i = self.issues;
        i.any().then(|| {
            format!(
                "{} pending, {} rejected, request failure: {}",
                i.pending, i.rejected, i.failed
            )
        })
    }
}

impl SyncEngine {
    pub(super) async fn serve_prefix(
        &self,
        peer: &str,
        mgen: i64,
        prefix: String,
    ) -> Result<RpcResp> {
        Ok(match self.db.record_prefix(peer, mgen, prefix).await? {
            PrefixPage::Children(children) => RpcResp::RecordChildren(children),
            PrefixPage::Leaves(leaves) => RpcResp::RecordLeaves(leaves),
        })
    }

    pub(super) async fn serve_records(
        &self,
        peer: &str,
        mgen: i64,
        leaves: Vec<Leaf>,
    ) -> Result<(RpcResp, Option<Vec<u8>>)> {
        Ok(match self.db.record_page(peer, mgen, leaves).await? {
            RecordPage::Batch(rows) => (RpcResp::Records(rows), None),
            RecordPage::Large { kind, leaf, raw } => {
                let descriptor = RecordStream {
                    kind,
                    leaf,
                    len: raw.len() as u32,
                };
                (RpcResp::RecordStream(descriptor), Some(raw))
            }
        })
    }

    pub(super) async fn send_record_stream(
        &self,
        send: &mut iroh::endpoint::SendStream,
        peer: &str,
        mgen: i64,
        descriptor: RecordStream,
        raw: Vec<u8>,
    ) -> Result<()> {
        let leaf = descriptor.leaf;
        let header = Bytes::from(encode_rpc(&RpcResp::RecordStream(descriptor))?);
        let data = Bytes::from(raw);
        for offset in (0..data.len()).step_by(RPC_BODY_MAX) {
            self.db.check_record_supply(peer, mgen, leaf).await?;
            let chunk = data.slice(offset..data.len().min(offset + RPC_BODY_MAX));
            tokio::time::timeout(RPC_WRITE_DEADLINE, async {
                if offset == 0 {
                    crate::net::write_framed_chunks(send, header.clone(), Bytes::new(), "record")
                        .await
                        .map_err(|_| Error::internal("record header write failed"))?;
                }
                send.write_all_chunks(&mut [chunk])
                    .await
                    .map_err(|_| Error::internal("record chunk write failed"))
            })
            .await
            .map_err(|_| Error::conflict("record write timed out"))??;
        }
        send.finish()
            .map_err(|_| Error::internal("record stream finish failed"))
    }

    pub(super) async fn receive_record_stream(
        &self,
        recv: &mut iroh::endpoint::RecvStream,
        peer: &str,
        mgen: i64,
        expected: Option<&Leaf>,
        descriptor: RecordStream,
    ) -> Result<RpcResp> {
        let len = descriptor.len as usize;
        if expected != Some(&descriptor.leaf)
            || descriptor.kind.len() > 64
            || !(BATCH_BYTES + 1..=RECORD_BYTES).contains(&len)
        {
            return Err(Error::bad("invalid record stream descriptor"));
        }
        let mut raw = vec![0; len];
        for chunk in raw.chunks_mut(RPC_BODY_MAX) {
            self.db.check_control_peer(mgen, peer).await?;
            tokio::time::timeout(RPC_TIMEOUT_DATA, recv.read_exact(chunk))
                .await
                .map_err(|_| Error::conflict("record read timed out"))?
                .map_err(|_| Error::bad("incomplete record stream"))?;
        }
        tokio::time::timeout(RPC_TIMEOUT_DATA, recv.read_to_end(0))
            .await
            .map_err(|_| Error::conflict("record stream did not finish"))?
            .map_err(|_| Error::bad("invalid record stream ending"))?;
        let raw = self
            .run_blocking(move || {
                String::from_utf8(raw).map_err(|_| Error::bad("invalid record encoding"))
            })
            .await??;
        Ok(RpcResp::Records(vec![RecordValue::Value(
            descriptor.kind,
            raw,
        )]))
    }

    async fn record_rpc(&self, peer: &str, mgen: i64, req: RpcReq) -> Result<RpcResp> {
        self.db.check_control_peer(mgen, peer).await?;
        let (reply, body) = self
            .rpc(peer, mgen, &req, RPC_TIMEOUT_DATA)
            .await
            .map_err(|error| Error::new(error.0, "record request failed".into()))?;
        if !body.is_empty() {
            return Err(Error::bad("unexpected record response body"));
        }
        Ok(reply)
    }

    async fn roots(&self, peer: &str, mgen: i64) -> Result<(PrefixSummary, PrefixSummary)> {
        let RpcResp::RecordRoot(remote) = self.record_rpc(peer, mgen, RpcReq::RecordRoot).await?
        else {
            return Err(Error::bad("unexpected record root response"));
        };
        if !valid_summary(remote) {
            return Err(Error::bad("invalid record root"));
        }
        let local = self.db.record_root(peer, mgen).await?;
        Ok((local, remote))
    }

    async fn expand_prefix(
        &self,
        peer: &str,
        mgen: i64,
        prefix: String,
    ) -> Result<(Expansion, PrefixSummary)> {
        let req = RpcReq::RecordPrefix {
            prefix: prefix.clone(),
        };
        let page = match self.record_rpc(peer, mgen, req).await? {
            RpcResp::RecordChildren(children) => PrefixPage::Children(children),
            RpcResp::RecordLeaves(leaves) => PrefixPage::Leaves(leaves),
            _ => return Err(Error::bad("unexpected record prefix response")),
        };
        self.db.compare_prefix(peer, mgen, prefix, page).await
    }

    pub(super) async fn pull_round(&self, peer: &str, mgen: i64) -> Result<PullRound> {
        let mut result = PullRound {
            catalog_rows: 0,
            graph_changed: false,
            changed: false,
            complete: true,
            more: false,
            issues: Issues::default(),
        };
        let (local, remote) = self.roots(peer, mgen).await?;
        let id = (mgen, peer.to_owned());
        let previous = self.walks.lock().unwrap().remove(&id);
        if local == remote || remote.0 == 0 {
            return Ok(result);
        }
        let mut walk = previous.unwrap_or_else(|| Walk::new(remote));
        let mut budget = Budget {
            steps: 0,
            bytes: 0,
            started: Instant::now(),
        };
        while !budget.spent() {
            budget.steps += 1;
            if !walk.leaves.is_empty() {
                self.receive_batch(peer, mgen, &mut walk, &mut budget, &mut result)
                    .await?;
            } else if let Some((prefix, expected)) = walk.next_prefix() {
                match self.expand_prefix(peer, mgen, prefix).await {
                    Ok((expanded, actual)) => {
                        // A prefix can change after its parent was read. Still visit it, then
                        // require another pass before declaring this direction caught up.
                        if actual != expected {
                            walk.issues.pending += 1;
                        }
                        match expanded {
                            Expansion::Children(children) if !children.is_empty() => {
                                walk.siblings.push(children)
                            }
                            Expansion::Children(_) => (),
                            Expansion::Leaves(leaves) => {
                                walk.leaves = leaves;
                                walk.batch_limit = LEAF_LIMIT;
                            }
                        }
                    }
                    Err(_) => walk.issues.failed = true,
                }
            } else {
                break;
            }
        }
        walk.changed |= result.changed;
        if walk.pending() {
            let mut walks = self.walks.lock().unwrap();
            if self.net.membership_gen() != mgen {
                return Err(Error::conflict("membership generation changed"));
            }
            let limit = mygo_state::cluster::identity::MAX_CLUSTER_PEERS;
            if walks.len() >= limit {
                walks.retain(|(generation, peer), _| {
                    *generation == mgen && self.net.is_peer_online(peer)
                });
            }
            let issues = walk.issues;
            if walks.len() < limit {
                walks.insert(id, walk);
            }
            result.complete = false;
            result.more = true;
            result.issues = issues;
        } else {
            let (local, remote) = self.roots(peer, mgen).await?;
            walk.issues.pending += walk.blocked;
            let moved = remote != walk.start_root;
            let complete = local == remote || remote.0 == 0 || (!moved && !walk.issues.any());
            result.complete = complete;
            result.more = !complete && (moved || walk.changed);
            if !complete {
                result.issues = walk.issues;
            }
        }
        if result.more {
            self.enqueue_inbound_dirty(mgen, peer.to_owned(), false, true);
        }
        Ok(result)
    }

    async fn receive_batch(
        &self,
        peer: &str,
        mgen: i64,
        walk: &mut Walk,
        budget: &mut Budget,
        result: &mut PullRound,
    ) -> Result<()> {
        // Keep the decoded page under a global lifetime limit, independent of blob staging permits.
        let _slot = self
            .record_batches
            .acquire()
            .await
            .map_err(|_| Error::internal("record scheduler closed"))?;
        let mut leaves = std::mem::take(&mut walk.leaves);
        leaves.sort_unstable();
        walk.leaves = leaves.split_off(walk.batch_limit.min(leaves.len()));
        let req = RpcReq::ReadRecords {
            leaves: leaves.clone(),
        };
        let reply = self.record_rpc(peer, mgen, req).await;
        let Ok(RpcResp::Records(rows)) = reply else {
            if !walk.split_failed_batch(leaves) {
                walk.issues.failed = true;
            }
            return Ok(());
        };
        let bytes = rows.iter().map(RecordValue::bytes).sum::<usize>();
        if rows.is_empty() || rows.len() > leaves.len() || (rows.len() > 1 && bytes > BATCH_BYTES) {
            if !walk.split_failed_batch(leaves) {
                walk.issues.rejected += 1;
            }
            return Ok(());
        }
        budget.bytes += bytes;
        // An unserved suffix is independent of all previously attempted records.
        walk.leaves.extend(leaves.drain(rows.len()..));
        self.db.check_control_peer(mgen, peer).await?;
        let verify = move || verify_batch(leaves, rows);
        let (candidates, pending, rejected) = if bytes > OFFLOAD_BYTES_THRESHOLD {
            self.run_blocking(verify).await?
        } else {
            verify()
        };
        walk.issues.rejected += rejected;
        walk.issues.pending += pending;
        for (index, mut record) in candidates.into_iter().enumerate() {
            if index != 0 && budget.spent() {
                walk.leaves.push(record.leaf);
                continue;
            }
            budget.steps += 1;
            let value = record.value.take();
            charge_content(budget, &record.kind, &value);
            match self
                .apply_record(peer, mgen, record.leaf, &record.kind, value)
                .await
            {
                Ok(ApplyOutcome::Ready { changed }) => {
                    if changed {
                        result.changed = true;
                        match record.kind.as_str() {
                            "provider.upsert" | "provider.secret" | "model.upsert"
                            | "mcp.upsert" => result.catalog_rows += 1,
                            "run.receipt" => (),
                            _ => result.graph_changed = true,
                        }
                    }
                    if let Some(children) = walk.waiting.remove(&record.leaf.0) {
                        walk.blocked -= children.len();
                        walk.leaves.extend(children);
                    }
                }
                Ok(ApplyOutcome::MissingParent) => {
                    if walk.blocked < MAX_BLOCKED
                        && let Some(key) =
                            self.db.missing_parent(peer, mgen, record.parents).await?
                    {
                        walk.waiting.entry(key).or_default().push(record.leaf);
                        walk.blocked += 1;
                    } else {
                        walk.issues.pending += 1;
                    }
                }
                Err(_) => walk.issues.rejected += 1,
            }
        }
        Ok(())
    }

    async fn apply_record(
        &self,
        peer: &str,
        mgen: i64,
        leaf: Leaf,
        kind: &str,
        value: Value,
    ) -> Result<ApplyOutcome> {
        let Some(pull) = RecordPull::begin(&self.db, peer, mgen, leaf, kind, &value).await? else {
            return Ok(ApplyOutcome::Ready { changed: false });
        };
        let Some(change) = self.prepare_change(peer, mgen, kind, value).await? else {
            return Ok(ApplyOutcome::MissingParent);
        };
        pull.commit(&self.db, change).await
    }

    async fn fetch_message(
        &self,
        peer: &str,
        mgen: i64,
        m: dialogue::MessageRecord,
    ) -> Result<dialogue::VerifiedMessage> {
        m.body_hash()?;
        let units =
            (m.payload_bytes + m.payload_bytes.min(RPC_BODY_MAX)).div_ceil(RPC_BYTE_UNIT) as u32;
        let _permit = self.acquire_staging_budget(units, "message").await?;
        let mut bytes = Vec::with_capacity(m.payload_bytes);
        while bytes.len() < m.payload_bytes {
            self.db.check_control_peer(mgen, peer).await?;
            let len = (m.payload_bytes - bytes.len()).min(RPC_BODY_MAX);
            let (RpcResp::MessageChunk, body) = self
                .rpc(
                    peer,
                    mgen,
                    &RpcReq::MessageChunk {
                        id: m.id,
                        offset: bytes.len() as u32,
                        len: len as u32,
                    },
                    RPC_TIMEOUT_DATA,
                )
                .await?
            else {
                return Err(Error::bad("unexpected message response"));
            };
            if body.len() != len {
                return Err(Error::conflict("incomplete message body"));
            }
            bytes.extend_from_slice(&body);
        }
        self.run_blocking(move || m.verify_body(bytes)).await?
    }

    async fn prepare_change(
        &self,
        peer: &str,
        mgen: i64,
        kind: &str,
        value: Value,
    ) -> Result<Option<Change>> {
        let change = match kind {
            "provider.upsert" => Change::Config(Box::new(ConfigRecord::Provider(decode(value)?))),
            "provider.secret" => {
                Change::Config(Box::new(ConfigRecord::ProviderSecret(decode(value)?)))
            }
            "model.upsert" => Change::Config(Box::new(ConfigRecord::model(decode(value)?)?)),
            "mcp.upsert" => Change::Config(Box::new(ConfigRecord::Mcp(decode(value)?))),
            "branch.upsert" => Change::Branch(decode(value)?),
            "branch.head_add" | "branch.head_remove" => {
                Change::Head(decode(value)?, kind == "branch.head_remove")
            }
            "message.append" => {
                let message: dialogue::MessageRecord = decode(value)?;
                let Some(message) = message.prepare(&self.db, peer, mgen).await? else {
                    return Ok(None);
                };
                Change::Message(self.fetch_message(peer, mgen, message).await?)
            }
            "inbox.upsert" => Change::Inbox(decode(value)?),
            "turn.settled" => Change::Settled(decode(value["message_id"].clone())?),
            "entry.upsert" => Change::Entry(decode(value)?),
            "entry.revision" => {
                let r: Revision = decode(value)?;
                let hash = blobs::hex_decode_32(&r.blob_hash)?;
                Change::Revision(r, hash)
            }
            _ => {
                let Some(row) = metadata::RowChange::decode(kind, value)? else {
                    return Ok(None);
                };
                Change::Metadata(row)
            }
        };
        Ok(Some(change))
    }
}

fn charge_content(budget: &mut Budget, kind: &str, value: &Value) {
    if kind != "message.append" {
        return;
    }
    let bytes = value["payload_bytes"]
        .as_u64()
        .unwrap_or(0)
        .min(mygo_types::MAX_BLOB_BYTES as u64);
    budget.bytes = budget.bytes.saturating_add(bytes as usize);
}

fn decode<T: DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value).map_err(|_| Error::bad("invalid replication record"))
}
