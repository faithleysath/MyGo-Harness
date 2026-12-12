mod codec;
pub mod net_addr;
#[cfg(feature = "url")]
pub mod redact;
#[cfg(feature = "url")]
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

#[cfg(feature = "blake3")]
pub fn hex_decode_32(hex: &str) -> Result<[u8; 32], blake3::HexError> {
    blake3::Hash::from_hex(hex).map(|h| *h.as_bytes())
}
