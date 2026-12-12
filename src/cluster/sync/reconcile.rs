use super::*;
use crate::{
    blobs,
    cluster::{gov::DataScopes, records},
};
use rusqlite::Connection;
use serde_json::Value;

mod state;
use state::{Change, RecordPull, Revision, fingerprint};

pub(super) type Fingerprint = [u8; 32];
pub(super) type PrefixSummary = (u64, Fingerprint);
pub(super) type Leaf = (Fingerprint, Fingerprint);
const HEX: &[u8; 16] = b"0123456789abcdef";
const LEAF_LIMIT: usize = 32;
pub(super) const PREFIX_RESPONSE_MAX: usize = LEAF_LIMIT * 64 + 128;
const ROUND_STEPS: usize = 64;
const ROUND_BYTES: usize = 16 * 1024 * 1024;
const ROUND_TIME: Duration = Duration::from_secs(2);
pub(super) const BATCH_BYTES: usize = 2 * 1024 * 1024;
// An 8 MiB signed inbox body plus observations can more than double when quoted in JSON.
const RECORD_BYTES: usize = 32 * 1024 * 1024;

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

#[derive(Serialize, Deserialize)]
pub(super) enum RecordValue {
    Stale,
    Unavailable,
    Value(String, String),
}
impl RecordValue {
    pub(super) fn bytes(&self) -> usize {
        match self {
            Self::Value(kind, raw) => kind.len() + raw.len() + 16,
            _ => 1,
        }
    }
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

struct Candidate {
    leaf: Leaf,
    kind: String,
    raw: String,
    value: Value,
}
impl Candidate {
    fn priority(&self) -> (u8, i64, Fingerprint) {
        let rank = match self.kind.as_str() {
            "entry.upsert" | "provider.upsert" => 0,
            "model.upsert" | "branch.upsert" => 1,
            "inbox.upsert" => 2,
            "entry.revision" | "message.append" => 3,
            "plan.upsert" | "snapshot.create" | "placement.upsert" => 4,
            "blob.ref" | "branch.head_add" | "branch.head_remove" | "turn.settled" => 6,
            _ => 5,
        };
        (rank, self.value["depth"].as_i64().unwrap_or(0), self.leaf.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(super) enum Scope {
    Workspace,
    Catalog,
    Secrets,
    Calls,
}
impl Scope {
    const ALL: [Self; 4] = [Self::Catalog, Self::Secrets, Self::Workspace, Self::Calls];

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Workspace => "workspace",
            Self::Catalog => "catalog",
            Self::Secrets => "secrets",
            Self::Calls => "calls",
        }
    }

    pub(super) fn permits(self, reader: &DataScopes, supplier: &DataScopes) -> bool {
        match self {
            Self::Workspace | Self::Calls => {
                reader.sessions_read && supplier.sessions_read && supplier.sessions_write
            }
            Self::Catalog => reader.catalog_read && supplier.catalog_read && supplier.catalog_write,
            Self::Secrets => reader.secrets_read && supplier.secrets_read && supplier.secrets_write,
        }
    }
}

#[derive(Clone, Copy)]
enum Access {
    Pull,
    Serve,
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

enum Expansion {
    Children(Vec<(u8, PrefixSummary)>),
    Leaves(Vec<Leaf>),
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
    async fn record_query<T: Send + 'static>(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        access: Access,
        query: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let peer = peer.to_owned();
        let ceiling = self.local.ceiling.clone();
        self.db
            .call(move |s| {
                scope.authorize(&s.conn, &peer, mgen, &ceiling, access)?;
                query(&s.conn)
            })
            .await
    }

    pub(super) async fn serve_root(&self, peer: &str, mgen: i64, scope: Scope) -> Result<RpcResp> {
        self.record_query(peer, mgen, scope, Access::Serve, move |conn| {
            Ok(RpcResp::RecordRoot(records::summary(
                conn,
                scope.name(),
                "",
            )?))
        })
        .await
    }

    pub(super) async fn serve_prefix(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        prefix: String,
    ) -> Result<RpcResp> {
        if prefix.len() > 64 || !prefix.bytes().all(|b| HEX.contains(&b)) {
            return Err(Error::bad("invalid record prefix"));
        }
        self.record_query(peer, mgen, scope, Access::Serve, move |conn| {
            let (count, _) = records::summary(conn, scope.name(), &prefix)?;
            if count <= LEAF_LIMIT as u64 {
                return Ok(RpcResp::RecordLeaves(records::leaves(
                    conn,
                    scope.name(),
                    &prefix,
                    LEAF_LIMIT,
                )?));
            }
            if prefix.len() == 64 {
                return Err(Error::internal("inconsistent record count"));
            }
            let mut children = Box::new([(0, [0; 32]); 16]);
            let mut child = prefix;
            for (slot, digit) in children.iter_mut().zip(HEX) {
                child.push(*digit as char);
                *slot = records::summary(conn, scope.name(), &child)?;
                child.pop();
            }
            Ok(RpcResp::RecordChildren(children))
        })
        .await
    }

    pub(super) async fn serve_records(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        leaves: Vec<Leaf>,
    ) -> Result<(RpcResp, Option<Vec<u8>>)> {
        if leaves.is_empty()
            || leaves.len() > LEAF_LIMIT
            || leaves.windows(2).any(|w| w[0].0 >= w[1].0)
        {
            return Err(Error::bad("invalid record key batch"));
        }
        self.record_query(peer, mgen, scope, Access::Serve, move |conn| {
            let mut rows = Vec::new();
            let mut bytes = 0;
            for (key, hash) in leaves {
                let row = if fingerprint(conn, scope, &key)? != Some(hash) {
                    RecordValue::Stale
                } else {
                    match records::payload(conn, scope.name(), &key) {
                        Ok(Some((kind, raw))) if kind.len() <= 64 && raw.len() <= RECORD_BYTES => {
                            if raw.len() > BATCH_BYTES {
                                if !rows.is_empty() {
                                    break;
                                }
                                let descriptor = RecordStream {
                                    kind,
                                    leaf: (key, hash),
                                    len: raw.len() as u32,
                                };
                                return Ok((
                                    RpcResp::RecordStream(descriptor),
                                    Some(raw.into_bytes()),
                                ));
                            }
                            RecordValue::Value(kind, raw)
                        }
                        Ok(None) => RecordValue::Stale,
                        _ => RecordValue::Unavailable,
                    }
                };
                let cost = row.bytes();
                if !rows.is_empty() && bytes + cost > BATCH_BYTES {
                    break;
                }
                bytes += cost;
                rows.push(row);
            }
            Ok((RpcResp::Records(rows), None))
        })
        .await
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
        let (key, hash) = descriptor.leaf;
        let header = Bytes::from(encode_rpc(&RpcResp::RecordStream(descriptor))?);
        let data = Bytes::from(raw);
        for offset in (0..data.len()).step_by(RPC_BODY_MAX) {
            self.record_query(peer, mgen, scope, Access::Serve, move |conn| {
                if fingerprint(conn, scope, &key)? != Some(hash) {
                    return Err(Error::conflict("record changed during transfer"));
                }
                Ok(())
            })
            .await?;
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
            self.record_query(peer, mgen, scope, Access::Pull, |_| Ok(()))
                .await?;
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
        self.record_query(peer, mgen, scope, Access::Pull, |_| Ok(()))
            .await?;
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
        let local = self
            .record_query(peer, mgen, scope, Access::Pull, move |conn| {
                records::summary(conn, scope.name(), "")
            })
            .await?;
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
        let reply = self.record_rpc(peer, mgen, scope, req).await?;
        self.record_query(peer, mgen, scope, Access::Pull, move |conn| match reply {
            RpcResp::RecordChildren(children) if prefix.len() < 64 => {
                let actual = combine(children.iter().copied())?;
                if actual.0 <= LEAF_LIMIT as u64 {
                    return Err(Error::bad("unexpected record prefix split"));
                }
                let mut child = prefix;
                let mut missing = Vec::new();
                for (digit, remote) in children.iter().copied().enumerate().rev() {
                    if remote.0 == 0 {
                        continue;
                    }
                    child.push(HEX[digit] as char);
                    if records::summary(conn, scope.name(), &child)? != remote {
                        missing.push((digit as u8, remote));
                    }
                    child.pop();
                }
                Ok((Expansion::Children(missing), actual))
            }
            RpcResp::RecordLeaves(mut leaves) if leaves.len() <= LEAF_LIMIT => {
                if leaves.windows(2).any(|pair| pair[0].0 >= pair[1].0)
                    || leaves.iter().any(|(key, _)| {
                        !blake3::Hash::from_bytes(*key).to_hex().starts_with(&prefix)
                    })
                {
                    return Err(Error::bad("invalid record leaf page"));
                }
                let actual = combine(leaves.iter().map(|&(_, hash)| (1, hash)))?;
                let mut missing = Vec::new();
                for (key, hash) in leaves.drain(..) {
                    if fingerprint(conn, scope, &key)? != Some(hash) {
                        missing.push((key, hash));
                    }
                }
                Ok((Expansion::Leaves(missing), actual))
            }
            _ => Err(Error::bad("unexpected record prefix response")),
        })
        .await
    }

    pub(super) async fn pull_round(&self, peer: &str, mgen: i64) -> Result<PullRound> {
        let (local, remote) = self.load_peer_sync_scopes(peer, mgen).await?;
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
            let limit = super::super::identity::MAX_CLUSTER_PEERS * Scope::ALL.len();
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
        self.record_query(peer, mgen, scope, Access::Pull, |_| Ok(()))
            .await?;
        let verify = move || {
            let mut issues = Issues::default();
            let mut candidates = Vec::new();
            for (leaf, row) in leaves.into_iter().zip(rows) {
                match row {
                    RecordValue::Stale => issues.pending += 1,
                    RecordValue::Unavailable => issues.rejected += 1,
                    RecordValue::Value(kind, raw) => {
                        if kind.len() > 64
                            || raw.len() > RECORD_BYTES
                            || records::digest(scope.name(), &kind, &raw) != leaf.1
                        {
                            issues.rejected += 1;
                            continue;
                        }
                        match serde_json::from_str::<Value>(&raw) {
                            Ok(value)
                                if records::identity(scope.name(), &kind, &value)
                                    .is_ok_and(|key| key == leaf.0) =>
                            {
                                candidates.push(Candidate {
                                    leaf,
                                    kind,
                                    raw,
                                    value,
                                });
                            }
                            _ => issues.rejected += 1,
                        }
                    }
                }
            }
            candidates.sort_unstable_by_key(Candidate::priority);
            (candidates, issues)
        };
        let (candidates, issues) = if bytes > OFFLOAD_BYTES_THRESHOLD {
            self.run_blocking(verify).await?
        } else {
            verify()
        };
        walk.issues.rejected += issues.rejected;
        walk.issues.pending += issues.pending;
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
                let (message, ready) = self
                    .record_query(peer, mgen, scope, Access::Pull, move |conn| {
                        let ready = message.ready(conn)?;
                        Ok((message, ready))
                    })
                    .await?;
                if !ready {
                    return Ok(None);
                }
                let raw = self.fetch_message(peer, mgen, &message).await?;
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
                let Some((r, b)) = r.prepare(self, peer, mgen).await? else {
                    return Ok(None);
                };
                Change::Reference(r, b)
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
        .min(blobs::MAX_BLOB_BYTES as u64);
    budget.bytes = budget.bytes.saturating_add(bytes as usize);
}

fn combine(parts: impl Iterator<Item = PrefixSummary>) -> Result<PrefixSummary> {
    let mut count = 0u64;
    let mut hash = [0; 32];
    for (n, digest) in parts {
        if !valid_summary((n, digest)) {
            return Err(Error::bad("invalid record summary"));
        }
        count = count
            .checked_add(n)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or_else(|| Error::bad("invalid record count"))?;
        for (byte, other) in hash.iter_mut().zip(digest) {
            *byte ^= other;
        }
    }
    Ok((count, hash))
}

fn valid_summary((count, hash): PrefixSummary) -> bool {
    count <= i64::MAX as u64 && (count != 0 || hash == [0; 32])
}

fn decode<T: DeserializeOwned>(value: Value) -> Result<T> {
    serde_json::from_value(value).map_err(|_| Error::bad("invalid replication record"))
}
