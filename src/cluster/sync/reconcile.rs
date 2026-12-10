use super::*;
use crate::{
    blobs,
    cluster::{gov::DataScopes, records},
    id::{EntryId, RevisionId},
    store::DbTx,
};
use rusqlite::Connection;
use serde_json::Value;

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
const DEPENDENCY_PENDING: &str = "record dependency pending";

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
            "entry.upsert" | "provider.upsert" | "ext.upsert" => 0,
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

    fn name(self) -> &'static str {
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

    fn authorize(
        self,
        conn: &Connection,
        peer: &str,
        mgen: i64,
        ceiling: &gov::LocalCapCeiling,
        access: Access,
    ) -> Result<()> {
        assert_membership_gen(conn, mgen)?;
        let (local, remote) = catalog_scopes(conn, peer, ceiling)?;
        let allowed = match access {
            Access::Pull => self.permits(&local, &remote),
            Access::Serve => self.permits(&remote, &local),
        };
        if !allowed {
            return Err(Error::forbidden("record outside authorized data scope"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum Access {
    Pull,
    Serve,
}

fn fingerprint(conn: &Connection, scope: Scope, key: &Fingerprint) -> Result<Option<Fingerprint>> {
    Ok(conn
        .prepare_cached("SELECT state_hash FROM sync_digests WHERE scope=? AND path=?")?
        .query_row((scope.name(), key), |r| r.get(0))
        .optional()?)
}

fn excluded(conn: &Connection, scope: Scope, item_key: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT 1 FROM sync_excluded WHERE scope=? AND item_key=?")?
        .exists((scope.name(), item_key))?)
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
        let ceiling = self.net.local_cap_ceiling().clone();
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
        (key, hash): Leaf,
        kind: &str,
        value: Value,
    ) -> Result<Option<bool>> {
        let item_key = records::item_key(scope.name(), kind, &value)?;
        let (item_key, skip) = self
            .record_query(peer, mgen, scope, Access::Pull, move |conn| {
                let skip = excluded(conn, scope, &item_key)?
                    || fingerprint(conn, scope, &key)? == Some(hash);
                Ok((item_key, skip))
            })
            .await?;
        if skip {
            return Ok(Some(false));
        }
        let event = match kind {
            "ext.upsert" => Some(("extension.updated", value["id"].clone())),
            "ext.file" | "ext.kv" => Some(("extension.updated", value["ext_id"].clone())),
            "provider.upsert" | "model.upsert" | "mcp.upsert" => {
                Some(("catalog.updated", value["id"].clone()))
            }
            _ => None,
        };
        let Some(change) = self.prepare_change(peer, mgen, scope, kind, value).await? else {
            return Ok(None);
        };
        let peer = peer.to_owned();
        let ceiling = self.net.local_cap_ceiling().clone();
        self.db
            .call(move |s| {
                let mcp = match &change {
                    Change::Config(config) => match config.as_ref() {
                        config_records::ConfigRecord::Mcp(m) => {
                            Some(crate::cluster::ledger::McpChange {
                                id: m.id,
                                cancel_login: true,
                                evict_pool: true,
                            })
                        }
                        _ => None,
                    },
                    _ => None,
                };
                let changed = s.transaction(|tx| {
                    scope.authorize(tx, &peer, mgen, &ceiling, Access::Pull)?;
                    if excluded(tx, scope, &item_key)? {
                        return Ok(false);
                    }
                    let before = fingerprint(tx, scope, &key)?;
                    if before == Some(hash) {
                        return Ok(false);
                    }
                    if !change.apply(tx, &peer, &ceiling)? {
                        return Err(Error::conflict(DEPENDENCY_PENDING));
                    }
                    records::flush(tx)?;
                    let changed = before != fingerprint(tx, scope, &key)?;
                    if changed {
                        match scope {
                            Scope::Workspace | Scope::Calls => tx.stage_graph(),
                            Scope::Catalog | Scope::Secrets => tx.stage_catalog(),
                        }
                    }
                    Ok(changed)
                });
                let changed = match changed {
                    Err(e) if e.1 == DEPENDENCY_PENDING => return Ok(None),
                    result => result?,
                };
                if changed {
                    if matches!(scope, Scope::Workspace) {
                        s.note_graph_sync_hint(None);
                    }
                    if let Some(c) = mcp {
                        s.mcp.apply_sync_change(c);
                        s.publish_global("mcp.updated", json!({"id":c.id}));
                    }
                    if let Some((name, id)) = event {
                        s.publish_global(name, json!({"op":"sync","id":id}));
                    }
                }
                Ok(Some(changed))
            })
            .await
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
                let Some(config) =
                    config_records::ConfigRecord::decode(self, peer, mgen, scope, kind, value)
                        .await?
                else {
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
        "blob.ref" | "ext.file" => "byte_len",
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    id: EntryId,
    kind: String,
    parent_id: Option<EntryId>,
    name: String,
    place_ts: String,
    mime_type: String,
    meta_json: String,
    meta_ts: String,
    created_at: i64,
    updated_at: i64,
    deleted: i64,
    deleted_ts: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Revision {
    id: RevisionId,
    entry_id: EntryId,
    parent_ids_json: String,
    blob_hash: Option<String>,
    byte_len: i64,
    mime_type: String,
    payload_json: String,
    author_principal: String,
    created_at: i64,
}
impl Revision {
    fn parents(&self) -> Result<Vec<RevisionId>> {
        let p: Vec<RevisionId> = serde_json::from_str(&self.parent_ids_json)
            .map_err(|_| Error::bad("invalid revision parents"))?;
        if p.len() > 64
            || p.contains(&self.id)
            || !(0..=blobs::MAX_BLOB_BYTES as i64).contains(&self.byte_len)
            || self.payload_json.len() > 65536
            || self.author_principal.len() > 1024
            || self.mime_type.len() > 255
            || p.iter().collect::<HashSet<_>>().len() != p.len()
        {
            return Err(Error::bad("invalid revision"));
        }
        Ok(p)
    }
}
enum Change {
    Metadata(metadata::RowChange),
    Reference(metadata::Reference, blobs::PreparedBlob),
    Config(Box<config_records::ConfigRecord>),
    Branch(dialogue::BranchRecord),
    Head(dialogue::HeadChange, bool),
    Message(dialogue::MessageRecord, String),
    Inbox(dialogue::InboxRecord),
    Settled(crate::id::MessageId),
    Entry(Entry),
    Revision(Revision, Option<[u8; 32]>),
}
impl Change {
    fn apply(
        self,
        tx: &mut DbTx<'_>,
        writer: &str,
        ceiling: &gov::LocalCapCeiling,
    ) -> Result<bool> {
        match self {
            Self::Metadata(r) => return r.apply(tx, writer, ceiling),
            Self::Reference(r, b) => return r.apply(tx, b),
            Self::Config(c) => return c.apply(tx),
            Self::Branch(b) => return b.apply(tx),
            Self::Head(h, removed) => return h.apply(tx, removed),
            Self::Message(m, raw) => return m.apply(tx, raw, ceiling),
            Self::Inbox(i) => return i.apply(tx, writer, ceiling),
            Self::Settled(id) => {
                if !dialogue::requires_message(tx, id)? {
                    return Ok(false);
                }
                tx.execute("INSERT INTO turn_settled(message_id) VALUES(?) ON CONFLICT(message_id) DO NOTHING",[id])?;
            }
            Self::Entry(e) => {
                crate::vfs::validate_name(&e.name)?;
                if !matches!(e.kind.as_str(), "dir" | "file" | "ext")
                    || e.meta_json.len() > 65536
                    || e.mime_type.len() > 255
                    || !matches!(e.deleted, 0 | 1)
                    || e.place_ts.is_empty()
                {
                    return Err(Error::bad("invalid entry metadata"));
                }
                for ts in [&e.place_ts, &e.meta_ts, &e.deleted_ts] {
                    tx.observe_hlc(ts)?;
                }
                // Directory placement already projects missing parents and cycles. Requiring
                // the current parent here would deadlock two concurrently moved directories.
                let kind: Option<String> = tx
                    .prepare_cached("SELECT kind FROM entries WHERE id=?")?
                    .query_row([e.id], |r| r.get(0))
                    .optional()?;
                if kind.is_some_and(|k| k != e.kind) {
                    return Err(Error::conflict("entry identity changed kind"));
                }
                tx.execute("INSERT INTO entries(id,kind,parent_id,name,place_ts,mime_type,meta_json,meta_ts,created_at,updated_at,deleted,deleted_ts) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12) ON CONFLICT(id) DO UPDATE SET parent_id=CASE WHEN excluded.place_ts>place_ts THEN excluded.parent_id ELSE parent_id END,name=CASE WHEN excluded.place_ts>place_ts THEN excluded.name ELSE name END,place_ts=max(place_ts,excluded.place_ts),mime_type=CASE WHEN excluded.meta_ts>meta_ts THEN excluded.mime_type ELSE mime_type END,meta_json=CASE WHEN excluded.meta_ts>meta_ts THEN excluded.meta_json ELSE meta_json END,meta_ts=max(meta_ts,excluded.meta_ts),updated_at=max(updated_at,excluded.updated_at),deleted=max(deleted,excluded.deleted),deleted_ts=max(deleted_ts,excluded.deleted_ts)",params![e.id,e.kind,e.parent_id,e.name,e.place_ts,e.mime_type,e.meta_json,e.meta_ts,e.created_at,e.updated_at,e.deleted,e.deleted_ts])?;
            }
            Self::Revision(r, hash) => {
                let parents = r.parents()?;
                let entry: Option<(String, String)> = tx
                    .prepare_cached("SELECT kind,name FROM entries WHERE id=?")?
                    .query_row([r.entry_id], |row| Ok((row.get(0)?, row.get(1)?)))
                    .optional()?;
                let Some((kind, name)) = entry else {
                    return Ok(false);
                };
                let mut parent_exists =
                    tx.prepare_cached("SELECT 1 FROM entry_revisions WHERE id=? AND entry_id=?")?;
                for parent in &parents {
                    if !parent_exists.exists((parent, r.entry_id))? {
                        return Ok(false);
                    }
                }
                drop(parent_exists);
                if (kind == "file") != hash.is_some() || kind == "dir" {
                    return Err(Error::bad("revision kind differs from entry"));
                }
                if tx
                    .prepare_cached("SELECT 1 FROM entry_revisions WHERE id=?")?
                    .exists([r.id])?
                {
                    let same=tx.prepare_cached("SELECT 1 FROM entry_revisions WHERE id=? AND entry_id=? AND parent_ids_json=? AND blob_hash IS ? AND byte_len=? AND mime_type=? AND payload_json=? AND author_principal=? AND created_at=?")?.exists(params![r.id,r.entry_id,r.parent_ids_json,hash,r.byte_len,r.mime_type,r.payload_json,r.author_principal,r.created_at])?;
                    if same {
                        return Ok(true);
                    }
                    return Err(Error::conflict("immutable revision ID is already bound"));
                }
                tx.execute("INSERT INTO entry_revisions(id,entry_id,parent_ids_json,blob_hash,byte_len,mime_type,payload_json,author_principal,created_at) VALUES(?,?,?,?,?,?,?,?,?)",params![r.id,r.entry_id,r.parent_ids_json,hash,r.byte_len,r.mime_type,r.payload_json,r.author_principal,r.created_at])?;
                if let Some(hash) = hash {
                    tx.execute("INSERT INTO pending_revision_bytes(revision_id,source_node_id,blob_hash,byte_len,mime_type,filename) VALUES(?,?,?,?,?,?)",params![r.id,writer,hash,r.byte_len,r.mime_type,name])?;
                    tx.staged.attachment_presence_changed = true;
                }
                for parent in parents {
                    tx.execute(
                        "DELETE FROM entry_heads WHERE entry_id=? AND revision_id=?",
                        (r.entry_id, parent),
                    )?;
                }
                tx.execute(
                    "INSERT INTO entry_heads(entry_id,revision_id) VALUES(?,?)",
                    (r.entry_id, r.id),
                )?;
                tx.execute(
                    "UPDATE entries SET updated_at=max(updated_at,?) WHERE id=?",
                    (r.created_at, r.entry_id),
                )?;
            }
        }
        Ok(true)
    }
}
