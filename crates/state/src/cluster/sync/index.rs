use crate::{
    Error, Result,
    cluster::{gov, records},
    store::Db,
};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub type Fingerprint = [u8; 32];
pub type PrefixSummary = (u64, Fingerprint);
pub type Leaf = (Fingerprint, Fingerprint);
pub const HEX: &[u8; 16] = b"0123456789abcdef";
pub const LEAF_LIMIT: usize = 32;
pub const BATCH_BYTES: usize = 2 * 1024 * 1024;
// An 8 MiB inbox body plus observations can more than double when quoted in JSON.
pub const RECORD_BYTES: usize = 32 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
pub enum RecordValue {
    Stale,
    Unavailable,
    Value(String, String),
}
impl RecordValue {
    pub fn bytes(&self) -> usize {
        match self {
            Self::Value(kind, raw) => kind.len() + raw.len() + 16,
            _ => 1,
        }
    }
}

pub struct Candidate {
    pub leaf: Leaf,
    pub kind: String,
    pub parents: Vec<Fingerprint>,
    pub value: Value,
}
impl Candidate {
    fn priority(&self) -> (u8, i64, Fingerprint) {
        let rank = match self.kind.as_str() {
            "entry.upsert" | "provider.upsert" => 0,
            "model.upsert" | "branch.upsert" => 1,
            "inbox.upsert" => 2,
            "entry.revision" | "message.append" => 3,
            "snapshot.create" | "placement.upsert" => 4,
            "branch.head_add" | "branch.head_remove" | "turn.settled" => 6,
            _ => 5,
        };
        (rank, self.value["depth"].as_i64().unwrap_or(0), self.leaf.0)
    }
}

pub(super) fn fingerprint(conn: &Connection, key: &Fingerprint) -> Result<Option<Fingerprint>> {
    Ok(conn
        .prepare_cached("SELECT state_hash FROM sync_digests WHERE path=?")?
        .query_row([key], |r| r.get(0))
        .optional()?)
}

pub enum PrefixPage {
    Children(Box<[PrefixSummary; 16]>),
    Leaves(Vec<Leaf>),
}

pub enum RecordPage {
    Batch(Vec<RecordValue>),
    Large {
        kind: String,
        leaf: Leaf,
        raw: Vec<u8>,
    },
}

pub enum Expansion {
    Children(Vec<(u8, PrefixSummary)>),
    Leaves(Vec<Leaf>),
}

// Keep only dependency paths in the walk, never record bodies or SQLite handles.
fn parents(kind: &str, row: &Value) -> Vec<Fingerprint> {
    let mut keys = Vec::new();
    let mut add = |table: &str, id: &str| {
        let mut hasher = blake3::Hasher::new();
        if serde_json::to_writer(&mut hasher, &[table, id]).is_ok() {
            keys.push(*hasher.finalize().as_bytes());
        }
    };
    match kind {
        "message.append" => {
            if let Some(id) = row["branch_origin_id"].as_str() {
                add("branches", id);
            }
            if let Some(id) = row["parent_id"].as_str() {
                add("messages", id);
            }
            if let Some(id) = row["inbox_id"].as_str() {
                add("inbox", id);
            }
        }
        "entry.revision" => {
            if let Some(id) = row["entry_id"].as_str() {
                add("entries", id);
            }
            if let Some(raw) = row["parent_ids_json"].as_str()
                && raw.len() < 4096
                && let Ok(ids) = serde_json::from_str::<Vec<mygo_types::id::RevisionId>>(raw)
            {
                for id in ids {
                    add("entry_revisions", id.as_str());
                }
            }
        }
        "inbox.upsert" => {
            if let Some(id) = row["branch_id"].as_str() {
                add("branches", id);
            }
            if row["kind"] == "codemode_event"
                && let Ok(payload) =
                    serde_json::from_str::<Value>(row["payload_json"].as_str().unwrap_or_default())
            {
                if let Some(id) = payload["call_message_id"].as_str() {
                    add("messages", id);
                } else if let Some(id) = payload["task_id"]
                    .as_str()
                    .and_then(|id| mygo_types::id::MessageId::from_task_id(id).ok())
                {
                    add("messages", id.as_str());
                }
            }
        }
        "branch.upsert" => {
            if let Some(id) = row["directory_id"].as_str().filter(|s| !s.is_empty()) {
                add("entries", id);
            }
        }
        "branch.head_add" | "turn.settled" => {
            if let Some(id) = row["branch_id"].as_str() {
                add("branches", id);
            }
            if let Some(id) = row["message_id"].as_str() {
                add("messages", id);
            }
        }
        "model.upsert" => {
            if let Some(id) = row["provider_id"].as_str() {
                add("llm_providers", id);
            }
        }
        _ => (),
    }
    keys
}

impl Db {
    pub async fn missing_parent(
        &self,
        peer: &str,
        mgen: i64,
        parents: Vec<Fingerprint>,
    ) -> Result<Option<Fingerprint>> {
        self.record_query(peer, mgen, move |conn| {
            for parent in parents {
                if fingerprint(conn, &parent)?.is_none() {
                    return Ok(Some(parent));
                }
            }
            Ok(None)
        })
        .await
    }
    async fn record_query<T: Send + 'static>(
        &self,
        peer: &str,
        mgen: i64,
        query: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let peer = peer.to_owned();
        self.call(move |s| {
            gov::authorize(&s.conn, &peer, mgen)?;
            query(&s.conn)
        })
        .await
    }

    pub async fn record_root(&self, peer: &str, mgen: i64) -> Result<PrefixSummary> {
        self.record_query(peer, mgen, move |conn| records::summary(conn, ""))
            .await
    }

    pub async fn record_prefix(&self, peer: &str, mgen: i64, prefix: String) -> Result<PrefixPage> {
        if prefix.len() > 64 || !prefix.bytes().all(|b| HEX.contains(&b)) {
            return Err(Error::bad("invalid record prefix"));
        }
        self.record_query(peer, mgen, move |conn| {
            let (count, _) = records::summary(conn, &prefix)?;
            if count <= LEAF_LIMIT as u64 {
                return Ok(PrefixPage::Leaves(records::leaves(
                    conn, &prefix, LEAF_LIMIT,
                )?));
            }
            if prefix.len() == 64 {
                return Err(Error::internal("inconsistent record count"));
            }
            let mut children = Box::new([(0, [0; 32]); 16]);
            let mut child = prefix;
            for (slot, digit) in children.iter_mut().zip(HEX) {
                child.push(*digit as char);
                *slot = records::summary(conn, &child)?;
                child.pop();
            }
            Ok(PrefixPage::Children(children))
        })
        .await
    }

    pub async fn record_page(
        &self,
        peer: &str,
        mgen: i64,
        leaves: Vec<Leaf>,
    ) -> Result<RecordPage> {
        if leaves.is_empty()
            || leaves.len() > LEAF_LIMIT
            || leaves.windows(2).any(|w| w[0].0 >= w[1].0)
        {
            return Err(Error::bad("invalid record key batch"));
        }
        self.record_query(peer, mgen, move |conn| {
            let mut rows = Vec::new();
            let mut bytes = 0;
            for (key, hash) in leaves {
                let row = if fingerprint(conn, &key)? != Some(hash) {
                    RecordValue::Stale
                } else {
                    match records::payload(conn, &key) {
                        Ok(Some((kind, raw))) if kind.len() <= 64 && raw.len() <= RECORD_BYTES => {
                            if raw.len() > BATCH_BYTES {
                                if !rows.is_empty() {
                                    break;
                                }
                                return Ok(RecordPage::Large {
                                    kind,
                                    leaf: (key, hash),
                                    raw: raw.into_bytes(),
                                });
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
            Ok(RecordPage::Batch(rows))
        })
        .await
    }

    pub async fn check_record_supply(
        &self,
        peer: &str,
        mgen: i64,
        (key, hash): Leaf,
    ) -> Result<()> {
        self.record_query(peer, mgen, move |conn| {
            if fingerprint(conn, &key)? != Some(hash) {
                return Err(Error::conflict("record changed during transfer"));
            }
            Ok(())
        })
        .await
    }

    pub async fn compare_prefix(
        &self,
        peer: &str,
        mgen: i64,
        prefix: String,
        reply: PrefixPage,
    ) -> Result<(Expansion, PrefixSummary)> {
        self.record_query(peer, mgen, move |conn| match reply {
            PrefixPage::Children(children) if prefix.len() < 64 => {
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
                    if records::summary(conn, &child)? != remote {
                        missing.push((digit as u8, remote));
                    }
                    child.pop();
                }
                Ok((Expansion::Children(missing), actual))
            }
            PrefixPage::Leaves(mut leaves) if leaves.len() <= LEAF_LIMIT => {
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
                    if fingerprint(conn, &key)? != Some(hash) {
                        missing.push((key, hash));
                    }
                }
                Ok((Expansion::Leaves(missing), actual))
            }
            _ => Err(Error::bad("unexpected record prefix response")),
        })
        .await
    }
}

pub fn verify_batch(leaves: Vec<Leaf>, rows: Vec<RecordValue>) -> (Vec<Candidate>, usize, usize) {
    let mut pending = 0;
    let mut rejected = 0;
    let mut candidates = Vec::new();
    for (leaf, row) in leaves.into_iter().zip(rows) {
        match row {
            RecordValue::Stale => pending += 1,
            RecordValue::Unavailable => rejected += 1,
            RecordValue::Value(kind, raw) => {
                if kind.len() > 64
                    || raw.len() > RECORD_BYTES
                    || records::digest(&kind, &raw) != leaf.1
                {
                    rejected += 1;
                    continue;
                }
                match serde_json::from_str::<Value>(&raw) {
                    Ok(value)
                        if records::identity(&kind, &value).is_ok_and(|key| key == leaf.0) =>
                    {
                        candidates.push(Candidate {
                            leaf,
                            parents: parents(&kind, &value),
                            kind,
                            value,
                        });
                    }
                    _ => rejected += 1,
                }
            }
        }
    }
    candidates.sort_unstable_by_key(Candidate::priority);
    (candidates, pending, rejected)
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

pub fn valid_summary((count, hash): PrefixSummary) -> bool {
    count <= i64::MAX as u64 && (count != 0 || hash == [0; 32])
}
