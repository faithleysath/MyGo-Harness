use std::{
    fmt,
    hash::{Hash, Hasher},
    marker::PhantomData,
    str::FromStr,
    sync::Mutex,
};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

const ALPHABET: &[u8; 32] = b"0123456789abcdefghjkmnpqrstvwxyz";

const DECODE: [u8; 256] = {
    let mut table = [0xffu8; 256];
    let mut i = 0;
    while i < 32 {
        table[ALPHABET[i] as usize] = i as u8;
        i += 1;
    }
    table
};

struct ClockState {
    last_ms: u64,
    seq: u16,
}

static CLOCK: Mutex<ClockState> = Mutex::new(ClockState { last_ms: 0, seq: 0 });

// Id::as_str relies on every prefix being ASCII.
mod sealed {
    pub trait Sealed {}
}

pub trait Prefix: sealed::Sealed + 'static {
    const PREFIX: &'static [u8; 3];
    const LABEL: &'static str;
}

macro_rules! define_ids {
    ($(($kind:ident, $alias:ident, $prefix:literal)),+ $(,)?) => {$(
        pub enum $kind {}
        impl sealed::Sealed for $kind {}
        impl Prefix for $kind {
            const PREFIX: &'static [u8; 3] = $prefix.as_bytes().first_chunk().unwrap();
            const LABEL: &'static str = $prefix;
        }
        pub type $alias = Id<$kind>;
    )+};
}

define_ids! {
    (Provider, ProviderId, "prv"), (Model, ModelId, "mdl"),
    (Entry, EntryId, "ent"), (Revision, RevisionId, "rev"),
    (Snapshot, SnapshotId, "snp"), (Placement, PlacementId, "plc"),
    (Comment, CommentId, "cmt"), (Link, LinkId, "lnk"),
    (Record, RecordId, "rec"), (Inbox, InboxId, "inb"),
    (Run, RunId, "run"), (Upload, UploadId, "upl"),
    (Job, JobId, "job"), (Command, CommandId, "cmd"),
    (Secret, SecretId, "sec"), (Login, LoginId, "lgn"),
    (HeadTag, HeadTagId, "tag"), (Cluster, ClusterId, "cls"),
}

pub struct Id<K: Prefix> {
    bytes: [u8; 30],
    _kind: PhantomData<fn() -> K>,
}

impl<K: Prefix> Clone for Id<K> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<K: Prefix> Copy for Id<K> {}

impl<K: Prefix> PartialEq for Id<K> {
    fn eq(&self, other: &Self) -> bool {
        self.bytes == other.bytes
    }
}

impl<K: Prefix> Eq for Id<K> {}

impl<K: Prefix> PartialOrd for Id<K> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl<K: Prefix> Ord for Id<K> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.bytes.cmp(&other.bytes)
    }
}

impl<K: Prefix> Hash for Id<K> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.bytes.hash(state);
    }
}

fn next_uuidv7() -> Result<[u8; 16], getrandom::Error> {
    let now_ms = crate::utc::now_ms() as u64;
    let (ts_ms, seq) = {
        let mut state = CLOCK.lock().unwrap();
        if now_ms > state.last_ms {
            state.last_ms = now_ms;
            state.seq = 0;
        } else if state.seq < 0x0fff {
            state.seq += 1;
        } else {
            state.last_ms = state.last_ms.saturating_add(1);
            state.seq = 0;
        }
        (state.last_ms, state.seq)
    };
    let mut rand = [0u8; 8];
    getrandom::fill(&mut rand)?;

    let mut raw = [0u8; 16];
    let ts_bytes = ts_ms.to_be_bytes();
    raw[0..6].copy_from_slice(&ts_bytes[2..8]);
    raw[6] = 0x70 | ((seq >> 8) as u8 & 0x0f);
    raw[7] = (seq & 0xff) as u8;
    raw[8] = 0x80 | (rand[0] & 0x3f);
    raw[9..16].copy_from_slice(&rand[1..8]);
    Ok(raw)
}

fn encode_base32(raw: [u8; 16], out: &mut [u8]) {
    let v = u128::from_be_bytes(raw);
    for (i, slot) in out.iter_mut().take(26).enumerate() {
        *slot = ALPHABET[((v >> ((25 - i) * 5)) & 0x1f) as usize];
    }
}

fn valid_suffix(suffix: &[u8]) -> bool {
    suffix.len() == 26
        && DECODE[suffix[0] as usize] < 8
        && suffix[1..].iter().all(|&b| DECODE[b as usize] < 32)
}

impl<K: Prefix> Id<K> {
    pub fn new() -> Result<Self, getrandom::Error> {
        Ok(Self::from_bytes(next_uuidv7()?))
    }

    pub fn from_bytes(raw: [u8; 16]) -> Self {
        let mut bytes = [0u8; 30];
        bytes[..3].copy_from_slice(K::PREFIX);
        bytes[3] = b'_';
        encode_base32(raw, &mut bytes[4..]);
        Self {
            bytes,
            _kind: PhantomData,
        }
    }

    pub fn as_str(&self) -> &str {
        // SAFETY: bytes only contains ASCII prefix, '_', and ALPHABET characters.
        unsafe { std::str::from_utf8_unchecked(&self.bytes) }
    }

    pub fn suffix(&self) -> &str {
        &self.as_str()[4..]
    }
}

impl EntryId {
    pub fn root() -> Self {
        Self::from_bytes([0; 16]).reserved("root")
    }

    pub fn is_reserved(self) -> bool {
        // The eleventh digit contains bits 79..75.
        DECODE[self.bytes[14] as usize] >> 1 == 8
    }

    pub fn reserved(self, slot: &str) -> Self {
        let mut h = blake3::Hasher::new_derive_key("MyGo reserved entry v2");
        h.update(self.as_str().as_bytes()).update(slot.as_bytes());
        let mut raw = *h.finalize().as_bytes().first_chunk::<16>().unwrap();
        // UUIDv8, disjoint from ordinary v7 entries.
        raw[6] = 0x80 | (raw[6] & 15);
        raw[8] = 0x80 | (raw[8] & 63);
        Self::from_bytes(raw)
    }
}

impl<K: Prefix> fmt::Display for Id<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl<K: Prefix> fmt::Debug for Id<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl<K: Prefix> FromStr for Id<K> {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        let b = s.as_bytes();
        if b.len() != 30 || &b[..3] != K::PREFIX || b[3] != b'_' || !valid_suffix(&b[4..]) {
            return Err(format!("expected a valid {}_ ID", K::LABEL));
        }
        let mut bytes = [0u8; 30];
        bytes.copy_from_slice(b);
        Ok(Self {
            bytes,
            _kind: PhantomData,
        })
    }
}

impl<K: Prefix> Serialize for Id<K> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de, K: Prefix> Deserialize<'de> for Id<K> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct IdVisitor<K>(PhantomData<fn() -> K>);

        impl<K: Prefix> de::Visitor<'_> for IdVisitor<K> {
            type Value = Id<K>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "a {}_ ID string", K::LABEL)
            }

            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                v.parse().map_err(de::Error::custom)
            }
        }

        deserializer.deserialize_str(IdVisitor(PhantomData))
    }
}
