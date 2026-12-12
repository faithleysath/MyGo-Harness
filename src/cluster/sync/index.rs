use super::mcp_state::catalog_scopes;
use crate::{
    Error, Result,
    cluster::{
        gov::{self, DataScopes},
        identity::assert_membership_gen,
        records,
    },
    store::Db,
};
use rusqlite::{Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub(super) type Fingerprint = [u8; 32];
pub(super) type PrefixSummary = (u64, Fingerprint);
pub(super) type Leaf = (Fingerprint, Fingerprint);
pub(super) const HEX: &[u8; 16] = b"0123456789abcdef";
pub(super) const LEAF_LIMIT: usize = 32;
pub(super) const BATCH_BYTES: usize = 2 * 1024 * 1024;
// An 8 MiB signed inbox body plus observations can more than double when quoted in JSON.
pub(super) const RECORD_BYTES: usize = 32 * 1024 * 1024;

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

pub(super) struct Candidate {
    pub(super) leaf: Leaf,
    pub(super) kind: String,
    pub(super) raw: String,
    pub(super) value: Value,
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
    pub(super) const ALL: [Self; 4] = [Self::Catalog, Self::Secrets, Self::Workspace, Self::Calls];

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
pub(super) enum Access {
    Pull,
    Serve,
}

impl Scope {
    pub(super) fn authorize(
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

pub(super) fn fingerprint(
    conn: &Connection,
    scope: Scope,
    key: &Fingerprint,
) -> Result<Option<Fingerprint>> {
    Ok(conn
        .prepare_cached("SELECT state_hash FROM sync_digests WHERE scope=? AND path=?")?
        .query_row((scope.name(), key), |r| r.get(0))
        .optional()?)
}

pub(super) enum PrefixPage {
    Children(Box<[PrefixSummary; 16]>),
    Leaves(Vec<Leaf>),
}

pub(super) enum RecordPage {
    Batch(Vec<RecordValue>),
    Large {
        kind: String,
        leaf: Leaf,
        raw: Vec<u8>,
    },
}

pub(super) enum Expansion {
    Children(Vec<(u8, PrefixSummary)>),
    Leaves(Vec<Leaf>),
}

impl Db {
    async fn record_query<T: Send + 'static>(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        access: Access,
        query: impl FnOnce(&Connection) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let peer = peer.to_owned();
        self.call(move |s| {
            scope.authorize(&s.conn, &peer, mgen, &s.ceiling, access)?;
            query(&s.conn)
        })
        .await
    }

    pub(super) async fn record_root(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        access: Access,
    ) -> Result<PrefixSummary> {
        self.record_query(peer, mgen, scope, access, move |conn| {
            records::summary(conn, scope.name(), "")
        })
        .await
    }

    pub(super) async fn record_prefix(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        prefix: String,
    ) -> Result<PrefixPage> {
        if prefix.len() > 64 || !prefix.bytes().all(|b| HEX.contains(&b)) {
            return Err(Error::bad("invalid record prefix"));
        }
        self.record_query(peer, mgen, scope, Access::Serve, move |conn| {
            let (count, _) = records::summary(conn, scope.name(), &prefix)?;
            if count <= LEAF_LIMIT as u64 {
                return Ok(PrefixPage::Leaves(records::leaves(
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
            Ok(PrefixPage::Children(children))
        })
        .await
    }

    pub(super) async fn record_page(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        leaves: Vec<Leaf>,
    ) -> Result<RecordPage> {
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

    pub(super) async fn check_record_supply(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        (key, hash): Leaf,
    ) -> Result<()> {
        self.record_query(peer, mgen, scope, Access::Serve, move |conn| {
            if fingerprint(conn, scope, &key)? != Some(hash) {
                return Err(Error::conflict("record changed during transfer"));
            }
            Ok(())
        })
        .await
    }

    pub(super) async fn check_record_pull(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
    ) -> Result<()> {
        self.record_query(peer, mgen, scope, Access::Pull, |_| Ok(()))
            .await
    }

    pub(super) async fn compare_prefix(
        &self,
        peer: &str,
        mgen: i64,
        scope: Scope,
        prefix: String,
        reply: PrefixPage,
    ) -> Result<(Expansion, PrefixSummary)> {
        self.record_query(peer, mgen, scope, Access::Pull, move |conn| match reply {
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
                    if records::summary(conn, scope.name(), &child)? != remote {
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
}

pub(super) fn verify_batch(
    scope: Scope,
    leaves: Vec<Leaf>,
    rows: Vec<RecordValue>,
) -> (Vec<Candidate>, usize, usize) {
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
                    || records::digest(scope.name(), &kind, &raw) != leaf.1
                {
                    rejected += 1;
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

pub(super) fn valid_summary((count, hash): PrefixSummary) -> bool {
    count <= i64::MAX as u64 && (count != 0 || hash == [0; 32])
}
