use crate::{
    Error, Result,
    crypto::{TaggedPubKey, is_valid_node_id},
};
use iroh_base::{SecretKey, Signature};
use serde::{Deserialize, Serialize};

const MAX_ISSUED_PER_ROLE: usize = 257;
const MAX_ISSUED_ENTRIES: usize = 1024;
pub const MAX_MERGED_ENTRIES: usize = 2 * MAX_ISSUED_ENTRIES;
// Allow a full Worker (name, 16 IPv6 addresses and signature) per slot, including framing.
pub const MAX_ROSTER_BYTES: usize = MAX_MERGED_ENTRIES * 704;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct Member {
    pub node_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Worker {
    pub node_id: String,
    pub name: String,
    pub addrs: Vec<std::net::SocketAddr>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Entry {
    pub node_id: String,
    pub worker: Option<Worker>,
    pub epoch: u64,
    pub active: bool,
    pub hlc: u64,
    pub owner_sig: Signature,
}

impl Entry {
    fn rank(&self) -> (u64, bool, u64, [u8; 64]) {
        (
            self.epoch,
            !self.active,
            self.hlc,
            self.owner_sig.to_bytes(),
        )
    }
    fn digest(&self, owner: TaggedPubKey) -> Result<[u8; 32]> {
        let bytes = postcard::to_allocvec(&(
            owner,
            &self.node_id,
            &self.worker,
            self.epoch,
            self.active,
            self.hlc,
        ))
        .map_err(|_| Error::bad("invalid roster entry"))?;
        Ok(blake3::derive_key("mygo/cluster/entry/v1", &bytes))
    }
    fn validate(&self) -> Result<()> {
        if !is_valid_node_id(&self.node_id) || self.epoch == 0 || self.hlc == 0 {
            return Err(Error::bad("invalid roster entry"));
        }
        if let Some(worker) = &self.worker {
            crate::identity::validate_node_name(&worker.name)?;
            if worker.node_id != self.node_id
                || worker.addrs.is_empty()
                || worker.addrs.len() > 16
                || worker.addrs.iter().any(|addr| {
                    addr.port() == 0 || addr.ip().is_unspecified() || addr.ip().is_multicast()
                })
            {
                return Err(Error::bad("invalid Worker"));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Membership {
    pub owner_pubkey: TaggedPubKey,
    entries: Vec<Entry>,
}
pub struct Verified(Membership);
impl Verified {
    pub fn list(&self) -> &Membership {
        &self.0
    }
    pub fn into_list(self) -> Membership {
        self.0
    }
}

impl Membership {
    pub fn empty(owner_pubkey: TaggedPubKey) -> Self {
        Self {
            owner_pubkey,
            entries: Vec::new(),
        }
    }
    pub fn entry(&self, id: &str) -> Option<&Entry> {
        self.entries
            .binary_search_by(|e| e.node_id.as_str().cmp(id))
            .ok()
            .map(|i| &self.entries[i])
    }
    pub fn member(&self, id: &str) -> Option<&Entry> {
        self.entry(id).filter(|e| e.active && e.worker.is_none())
    }
    pub fn members(&self) -> Vec<Member> {
        self.entries
            .iter()
            .filter(|e| e.active && e.worker.is_none())
            .map(|e| Member {
                node_id: e.node_id.clone(),
            })
            .collect()
    }
    pub fn workers(&self) -> Vec<Worker> {
        self.entries
            .iter()
            .filter(|e| e.active)
            .filter_map(|e| e.worker.clone())
            .collect()
    }
    pub fn clock(&self) -> u64 {
        self.entries.iter().map(|e| e.hlc).max().unwrap_or_default()
    }
    fn validate(&self) -> Result<()> {
        if self.entries.len() > MAX_MERGED_ENTRIES
            || self
                .entries
                .windows(2)
                .any(|w| w[0].node_id >= w[1].node_id)
            || postcard::to_allocvec(self)
                .map_err(|_| Error::bad("invalid roster"))?
                .len()
                > MAX_ROSTER_BYTES
        {
            return Err(Error::bad("oversized or unordered roster"));
        }
        for e in &self.entries {
            e.validate()?;
        }
        Ok(())
    }
    // Local quotas must not block withdrawals, metadata edits or signed partition merges.
    fn check_admission(&self, id: &str, worker: bool) -> Result<()> {
        if self.entries.len() >= MAX_ISSUED_ENTRIES && self.entry(id).is_none() {
            return Err(Error::bad("local roster limit reached"));
        }
        if self
            .entries
            .iter()
            .filter(|e| e.active && e.worker.is_some() == worker)
            .count()
            >= MAX_ISSUED_PER_ROLE
        {
            return Err(Error::bad("too many members or Workers"));
        }
        Ok(())
    }
    pub fn grant_digest(&self, issuer: &str, target: &str) -> Result<[u8; 32]> {
        let bytes = postcard::to_allocvec(&(issuer, target, self))
            .map_err(|_| Error::bad("invalid grant"))?;
        Ok(blake3::derive_key("mygo/cluster/grant/v1", &bytes))
    }
    pub fn verify(self, expected: TaggedPubKey) -> Result<Verified> {
        if self.owner_pubkey != expected {
            return Err(Error::forbidden("membership Owner mismatch"));
        }
        self.validate()?;
        let key = expected.key()?;
        for e in &self.entries {
            key.verify(&e.digest(expected)?, &e.owner_sig)
                .map_err(|_| Error::forbidden("invalid roster signature"))?;
        }
        Ok(Verified(self))
    }
    // Only an explicit admission after a tombstone advances eligibility.
    pub fn revise(
        mut self,
        key: &SecretKey,
        node_id: String,
        worker: Option<Worker>,
        active: bool,
        hlc: u64,
    ) -> Result<Verified> {
        let old = self.entry(&node_id);
        if hlc <= self.clock()
            || (!active && !old.is_some_and(|e| e.active))
            || old.is_some_and(|e| {
                e.active && (e.worker.is_some() != worker.is_some() || (active && worker.is_none()))
            })
        {
            return Err(Error::bad(
                "absent, duplicate or conflicting roster identity",
            ));
        }
        if active && old.is_none_or(|e| !e.active) {
            self.check_admission(&node_id, worker.is_some())?;
        }
        let epoch = old
            .map_or(0, |e| e.epoch)
            .checked_add(u64::from(old.is_none_or(|e| !e.active)))
            .ok_or_else(|| Error::bad("qualification exhausted"))?;
        let mut e = Entry {
            node_id,
            worker,
            active,
            epoch,
            hlc,
            owner_sig: Signature::from_bytes(&[0; 64]),
        };
        e.owner_sig = key.sign(&e.digest(self.owner_pubkey)?);
        self.put(e);
        self.verify(TaggedPubKey::new(key.public()))
    }
    fn put(&mut self, e: Entry) {
        match self
            .entries
            .binary_search_by(|old| old.node_id.cmp(&e.node_id))
        {
            Ok(i) => self.entries[i] = e,
            Err(i) => self.entries.insert(i, e),
        }
    }
    pub fn admit(&self, e: Entry) -> Result<Verified> {
        if !e.active
            || e.worker.is_some()
            || self.entry(&e.node_id).is_some_and(|old| old.active)
            || self
                .entry(&e.node_id)
                .map_or(0, |old| old.epoch)
                .checked_add(1)
                != Some(e.epoch)
        {
            return Err(Error::bad("stale ticket entry"));
        }
        self.check_admission(&e.node_id, false)?;
        let mut delta = Self::empty(self.owner_pubkey);
        delta.put(e);
        delta.verify(self.owner_pubkey)
    }
    // The receiver is a previously verified local table. Never replace missing rows.
    pub fn merge(&self, incoming: &Self) -> Result<Option<Self>> {
        self.merge_entries(incoming, true)
    }
    pub fn merge_verified(&self, incoming: &Verified) -> Result<Option<Self>> {
        self.merge_entries(incoming.list(), false)
    }
    fn merge_entries(&self, incoming: &Self, verify: bool) -> Result<Option<Self>> {
        if incoming.owner_pubkey != self.owner_pubkey {
            return Err(Error::forbidden("wrong Owner"));
        }
        if self == incoming {
            return Ok(None);
        }
        if verify {
            incoming.validate()?;
        }
        let key = self.owner_pubkey.key()?;
        let mut next = None;
        for e in &incoming.entries {
            if self
                .entry(&e.node_id)
                .is_some_and(|old| old.rank() >= e.rank())
            {
                continue;
            }
            if verify {
                key.verify(&e.digest(self.owner_pubkey)?, &e.owner_sig)
                    .map_err(|_| Error::forbidden("invalid roster signature"))?;
            }
            next.get_or_insert_with(|| self.clone()).put(e.clone());
        }
        if let Some(list) = &next {
            list.validate()?
        }
        Ok(next)
    }
}
