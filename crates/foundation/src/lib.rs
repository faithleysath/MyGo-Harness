mod codec;
pub mod redact;
pub mod url_host;
pub mod utc;

pub use codec::{decompress_asset, decompress_asset_str};

pub fn truncate_utf8(s: &str, max: usize) -> String {
    s[..s.floor_char_boundary(max)].to_owned()
}

pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

pub fn hex_decode_32(hex: &str) -> std::result::Result<[u8; 32], blake3::HexError> {
    blake3::Hash::from_hex(hex).map(|h| *h.as_bytes())
}

mod blob;
pub mod id;
mod protocol;

pub use blob::{BlobOwnerKind, MAX_BLOB_BYTES, ResolvedBlobRef};
pub use protocol::Protocol;

mod action;
mod definitions;
mod host;
pub mod limits;
pub mod output;
mod pairs;

pub use action::{Action, ActionError, Script};
pub use definitions::{definitions, strict_definitions};
pub use host::{HostError, JsMemorySnapshot, Reply, StdioConfig};
pub use pairs::{PairError, ToolPairs};

pub mod access;
mod kinds;
pub mod trust;
mod uri;
pub use kinds::*;
pub use uri::{MygoUri, ObjectRef};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    BadRequest(String),
    Forbidden(String),
    Internal(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BadRequest(msg) | Self::Forbidden(msg) | Self::Internal(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for Error {}
