use super::*;
use mygo_state::blobs;
use mygo_state::cluster::sync::index::{
    Access, BATCH_BYTES, Expansion, HEX, LEAF_LIMIT, PrefixPage, RECORD_BYTES, RecordPage,
    valid_summary, verify_batch,
};
use mygo_state::cluster::sync::reconcile::{Change, RecordPull, Revision};
use mygo_state::cluster::sync::{config_records, dialogue, metadata};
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

// Keep only the unvisited siblings on a single path and one leaf page. A root change
// never rewinds this walk. The next pass picks up changes behind the cursor.
pub(super) struct Walk {
    start_root: PrefixSummary,
    root_pending: bool,
    prefix: String,
    siblings: Vec<Vec<(u8, PrefixSummary)>>,
    leaves: Vec<Leaf>,
    batch_limit: usize,
    issues: Issues,
    changed: bool,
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
    problems: Vec<(Scope, Issues)>,
}
impl PullRound {
    pub(super) fn status(&self) -> Option<String> {
        if self.problems.is_empty() {
            return None;
        }
        let mut scopes = self.problems.clone();
        scopes.sort_by_key(|(scope, _)| scope.name());
        Some(
            scopes
                .into_iter()
                .map(|(scope, issues)| {
                    if issues.failed {
                        format!("{} request failed", scope.name())
                    } else {
                        format!(
                            "{} ({} pending, {} rejected)",
                            scope.name(),
                            issues.pending,
                            issues.rejected
                        )
                    }
                })
                .collect::<Vec<_>>()
                .join(", "),
        )
    }
}

struct ScopeRound {
    changed: usize,
    complete: bool,
    more: bool,
    issues: Issues,
}

impl SyncEngine {
    pub(super) async fn serve_prefix(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        prefix: String,
    ) -> Result<RpcResp> {
        Ok(
            match self.db.record_prefix(peer, mgen, scope, prefix).await? {
                PrefixPage::Children(children) => RpcResp::RecordChildren(children),
                PrefixPage::Leaves(leaves) => RpcResp::RecordLeaves(leaves),
            },
        )
    }

    pub(super) async fn serve_records(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        leaves: Vec<Leaf>,
    ) -> Result<(RpcResp, Option<Vec<u8>>)> {
        Ok(
            match self.db.record_page(peer, mgen, scope, leaves).await? {
                RecordPage::Batch(rows) => (RpcResp::Records(rows), None),
                RecordPage::Large { kind, leaf, raw } => {
                    let descriptor = RecordStream {
                        kind,
                        leaf,
                        len: raw.len() as u32,
                    };
                    (RpcResp::RecordStream(descriptor), Some(raw))
                }
            },
        )
    }

    pub(super) async fn send_record_stream(
        &self,
        send: &mut iroh::endpoint::SendStream,
        peer: &str,
        mgen: i64,
        scope: Scope,
        descriptor: RecordStream,
        raw: Vec<u8>,
    ) -> Result<()> {
        let leaf = descriptor.leaf;
        let header = Bytes::from(encode_rpc(&RpcResp::RecordStream(descriptor))?);
        let data = Bytes::from(raw);
        for offset in (0..data.len()).step_by(RPC_BODY_MAX) {
            self.db.check_record_supply(peer, mgen, scope, leaf).await?;
            let chunk = data.slice(offset..data.len().min(offset + RPC_BODY_MAX));
            tokio::time::timeout(RPC_WRITE_DEADLINE, async {
                if offset == 0 {
                    crate::cluster::net::write_framed_chunks(
                        send,
                        header.clone(),
                        Bytes::new(),
                        "record",
                    )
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
        scope: Scope,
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
            self.db.check_record_pull(peer, mgen, scope).await?;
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

    async fn record_rpc(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        req: RpcReq,
    ) -> Result<RpcResp> {
        self.db.check_record_pull(peer, mgen, scope).await?;
        let (reply, body) = self
            .rpc(peer, mgen, &req, RPC_TIMEOUT_DATA)
            .await
            .map_err(|error| Error::new(error.0, "record request failed".into()))?;
        if !body.is_empty() {
            return Err(Error::bad("unexpected record response body"));
        }
        Ok(reply)
    }

    async fn roots(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
    ) -> Result<(PrefixSummary, PrefixSummary)> {
        let RpcResp::RecordRoot(remote) = self
            .record_rpc(peer, mgen, scope, RpcReq::RecordRoot { scope })
            .await?
        else {
            return Err(Error::bad("unexpected record root response"));
        };
        if !valid_summary(remote) {
            return Err(Error::bad("invalid record root"));
        }
        let local = self.db.record_root(peer, mgen, scope, Access::Pull).await?;
        Ok((local, remote))
    }

    async fn expand_prefix(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        prefix: String,
    ) -> Result<(Expansion, PrefixSummary)> {
        let req = RpcReq::RecordPrefix {
            scope,
            prefix: prefix.clone(),
        };
        let page = match self.record_rpc(peer, mgen, scope, req).await? {
            RpcResp::RecordChildren(children) => PrefixPage::Children(children),
            RpcResp::RecordLeaves(leaves) => PrefixPage::Leaves(leaves),
            _ => return Err(Error::bad("unexpected record prefix response")),
        };
        self.db
            .compare_prefix(peer, mgen, scope, prefix, page)
            .await
    }

    pub(super) async fn pull_round(&self, peer: &str, mgen: i64) -> Result<PullRound> {
        let (local, remote) = self.db.peer_sync_scopes(peer, mgen).await?;
        let scopes = Scope::ALL
            .into_iter()
            .filter(|scope| scope.permits(&local, &remote));
        let mut rounds = stream::iter(scopes)
            .map(|scope| async move { (scope, self.pull_scope(peer, mgen, scope).await) })
            .buffer_unordered(Scope::ALL.len());
        let mut result = PullRound {
            catalog_rows: 0,
            graph_changed: false,
            changed: false,
            complete: true,
            more: false,
            problems: Vec::new(),
        };
        while let Some((scope, round)) = rounds.next().await {
            match round {
                Ok(round) => {
                    result.changed |= round.changed != 0;
                    result.complete &= round.complete;
                    result.more |= round.more;
                    if round.issues.any() {
                        result.problems.push((scope, round.issues));
                    }
                    match scope {
                        Scope::Workspace => result.graph_changed |= round.changed != 0,
                        Scope::Catalog | Scope::Secrets => result.catalog_rows += round.changed,
                        Scope::Calls => (),
                    }
                }
                Err(_) => {
                    result.complete = false;
                    result.problems.push((
                        scope,
                        Issues {
                            failed: true,
                            ..Issues::default()
                        },
                    ));
                }
            }
        }
        result.more |= !result.complete && result.changed;
        if result.more {
            self.enqueue_inbound_dirty(mgen, peer.to_owned(), false, true, false);
        }
        Ok(result)
    }

    async fn pull_scope(&self, peer: &str, mgen: i64, scope: Scope) -> Result<ScopeRound> {
        let (local, remote) = self.roots(peer, mgen, scope).await?;
        let id = (mgen, peer.to_owned(), scope);
        let previous = self.walks.lock().unwrap().remove(&id);
        if local == remote || remote.0 == 0 {
            return Ok(ScopeRound {
                changed: 0,
                complete: true,
                more: false,
                issues: Issues::default(),
            });
        }
        let mut walk = previous.unwrap_or_else(|| Walk::new(remote));
        let mut changed = 0;
        let mut budget = Budget {
            steps: 0,
            bytes: 0,
            started: Instant::now(),
        };
        while !budget.spent() {
            budget.steps += 1;
            if !walk.leaves.is_empty() {
                changed += self
                    .receive_batch(peer, mgen, scope, &mut walk, &mut budget)
                    .await?;
            } else if let Some((prefix, expected)) = walk.next_prefix() {
                match self.expand_prefix(peer, mgen, scope, prefix).await {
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
        walk.changed |= changed != 0;
        if walk.pending() {
            let mut walks = self.walks.lock().unwrap();
            if self.net.membership_gen() != mgen {
                return Err(Error::conflict("membership generation changed"));
            }
            let limit = mygo_state::cluster::identity::MAX_CLUSTER_PEERS * Scope::ALL.len();
            if walks.len() >= limit {
                walks.retain(|(generation, peer, _), _| {
                    *generation == mgen && self.net.is_peer_online(peer)
                });
            }
            let issues = walk.issues;
            if walks.len() < limit {
                walks.insert(id, walk);
            }
            return Ok(ScopeRound {
                changed,
                complete: false,
                more: true,
                issues,
            });
        }
        let (local, remote) = self.roots(peer, mgen, scope).await?;
        let moved = remote != walk.start_root;
        let complete = local == remote || remote.0 == 0 || (!moved && !walk.issues.any());
        let issues = if complete {
            Issues::default()
        } else {
            walk.issues
        };
        Ok(ScopeRound {
            changed,
            complete,
            more: !complete && (moved || walk.changed),
            issues,
        })
    }

    async fn receive_batch(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        walk: &mut Walk,
        budget: &mut Budget,
    ) -> Result<usize> {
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
            scope,
            leaves: leaves.clone(),
        };
        let reply = self.record_rpc(peer, mgen, scope, req).await;
        let Ok(RpcResp::Records(rows)) = reply else {
            if !walk.split_failed_batch(leaves) {
                walk.issues.failed = true;
            }
            return Ok(0);
        };
        let bytes = rows.iter().map(RecordValue::bytes).sum::<usize>();
        if rows.is_empty() || rows.len() > leaves.len() || (rows.len() > 1 && bytes > BATCH_BYTES) {
            if !walk.split_failed_batch(leaves) {
                walk.issues.rejected += 1;
            }
            return Ok(0);
        }
        budget.bytes += bytes;
        // An unserved suffix is independent of all previously attempted records.
        walk.leaves.extend(leaves.drain(rows.len()..));
        self.db.check_record_pull(peer, mgen, scope).await?;
        let verify = move || verify_batch(scope, leaves, rows);
        let (candidates, pending, rejected) = if bytes > OFFLOAD_BYTES_THRESHOLD {
            self.run_blocking(verify).await?
        } else {
            verify()
        };
        walk.issues.rejected += rejected;
        walk.issues.pending += pending;
        let mut changed = 0;
        let mut retry = Vec::new();
        for (index, mut record) in candidates.into_iter().enumerate() {
            if index != 0 && budget.spent() {
                walk.leaves.push(record.leaf);
                continue;
            }
            budget.steps += 1;
            let value = record.value.take();
            charge_content(budget, &record.kind, &value);
            match self
                .apply_record(peer, mgen, scope, record.leaf, &record.kind, value)
                .await
            {
                Ok(Some(applied)) => changed += usize::from(applied),
                Ok(None) => retry.push(record),
                Err(_) => walk.issues.rejected += 1,
            }
        }
        for record in retry {
            if changed == 0 || budget.spent() {
                walk.issues.pending += 1;
                continue;
            }
            // The metadata was authenticated and bounded above. Reuse it locally after other
            // objects committed, and still check current permissions at preparation and commit.
            let parse = move || {
                serde_json::from_str::<Value>(&record.raw)
                    .map_err(|_| Error::bad("invalid record JSON"))
            };
            let value = self.run_blocking(parse).await??;
            budget.steps += 1;
            charge_content(budget, &record.kind, &value);
            match self
                .apply_record(peer, mgen, scope, record.leaf, &record.kind, value)
                .await
            {
                Ok(Some(applied)) => changed += usize::from(applied),
                Ok(None) => walk.issues.pending += 1,
                Err(_) => walk.issues.rejected += 1,
            }
        }
        Ok(changed)
    }

    async fn apply_record(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        leaf: Leaf,
        kind: &str,
        value: Value,
    ) -> Result<Option<bool>> {
        let Some(pull) = RecordPull::begin(&self.db, peer, mgen, scope, leaf, kind, &value).await?
        else {
            return Ok(Some(false));
        };
        let Some(change) = self.prepare_change(peer, mgen, scope, kind, value).await? else {
            return Ok(None);
        };
        pull.commit(&self.db, change).await
    }

    async fn fetch_message(
        &self,
        peer: &str,
        mgen: i64,
        m: dialogue::MessageRecord,
    ) -> Result<(dialogue::MessageRecord, String)> {
        let hash = m.body_hash()?;
        let units =
            (m.payload_bytes + m.payload_bytes.min(RPC_BODY_MAX)).div_ceil(RPC_BYTE_UNIT) as u32;
        let _permit = self.acquire_staging_budget(units, "message").await?;
        let mut bytes = Vec::with_capacity(m.payload_bytes);
        while bytes.len() < m.payload_bytes {
            let (local, remote) = self.db.peer_sync_scopes(peer, mgen).await?;
            if !Scope::Workspace.permits(&local, &remote) {
                return Err(Error::forbidden("message outside workspace scope"));
            }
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
        self.run_blocking(move || m.verify_body(bytes, hash))
            .await?
    }

    async fn prepare_change(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        kind: &str,
        value: Value,
    ) -> Result<Option<Change>> {
        let change = match (scope, kind) {
            (Scope::Catalog | Scope::Secrets, _) => {
                let Some(config) = config_records::ConfigRecord::decode(scope, kind, value)? else {
                    return Ok(None);
                };
                Change::Config(Box::new(config))
            }
            (Scope::Workspace, "branch.upsert") => Change::Branch(decode(value)?),
            (Scope::Workspace, "branch.head_add" | "branch.head_remove") => {
                Change::Head(decode(value)?, kind == "branch.head_remove")
            }
            (Scope::Workspace, "message.append") => {
                let message: dialogue::MessageRecord = decode(value)?;
                let Some(message) = message.prepare(&self.db, peer, mgen).await? else {
                    return Ok(None);
                };
                let (message, raw) = self.fetch_message(peer, mgen, message).await?;
                Change::Message(message, raw)
            }
            (Scope::Workspace, "inbox.upsert") => Change::Inbox(decode(value)?),
            (Scope::Workspace, "turn.settled") => {
                Change::Settled(decode(value["message_id"].clone())?)
            }
            (Scope::Workspace, "entry.upsert") => Change::Entry(decode(value)?),
            (Scope::Workspace, "entry.revision") => {
                let r: Revision = decode(value)?;
                let hash = r
                    .blob_hash
                    .as_deref()
                    .map(blobs::hex_decode_32)
                    .transpose()?;
                Change::Revision(r, hash)
            }
            (Scope::Workspace, "blob.ref") => {
                let r: metadata::Reference = decode(value)?;
                let Some((r, proof)) = r.prepare(&self.db, mgen).await? else {
                    return Ok(None);
                };
                let bytes = self.verify_source_bytes(peer, mgen, proof).await?;
                Change::Reference(r, bytes)
            }
            _ => {
                let Some(row) = metadata::RowChange::decode(kind, value, scope)? else {
                    return Ok(None);
                };
                Change::Metadata(row)
            }
        };
        Ok(Some(change))
    }
}

fn charge_content(budget: &mut Budget, kind: &str, value: &Value) {
    let field = match kind {
        "message.append" => "payload_bytes",
        "blob.ref" => "byte_len",
        _ => return,
    };
    let bytes = value[field]
        .as_u64()
        .unwrap_or(0)
        .min(mygo_types::MAX_BLOB_BYTES as u64);
    budget.bytes = budget.bytes.saturating_add(bytes as usize);
}

fn decode<T: DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value).map_err(|_| Error::bad("invalid replication record"))
}
