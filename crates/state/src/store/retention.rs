//! Immutable plans and snapshots retain their children before the body arrives.
//! The ordered pairs are accounting metadata only. Readers verify them against
//! the decoded body before using any media or file.
use super::{DbTx, Error, Result};
use crate::blobs;
use rusqlite::OptionalExtension;

const WIDTH: usize = 36;
pub(crate) type Part = ([u8; 32], i64);

// Touch each physical row once even if a large file appears in many slots.
pub(crate) fn counts(
    parts: impl IntoIterator<Item = Part>,
) -> std::collections::BTreeMap<Part, i64> {
    let mut counts = std::collections::BTreeMap::new();
    for part in parts {
        *counts.entry(part).or_default() += 1;
    }
    counts
}

pub(crate) fn pack(parts: &[Part]) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(parts.len() * WIDTH);
    for (hash, len) in parts {
        if !(0..=mygo_types::MAX_BLOB_BYTES as i64).contains(len) {
            return Err(Error::bad("invalid child length"));
        }
        bytes.extend_from_slice(hash);
        bytes.extend_from_slice(&(*len as u32).to_be_bytes());
    }
    Ok(bytes)
}

pub(crate) fn decode(hex: &str, limit: usize) -> Result<Vec<u8>> {
    if !hex.is_ascii() || !hex.len().is_multiple_of(WIDTH * 2) || hex.len() > limit * WIDTH * 2 {
        return Err(Error::bad("invalid child list size"));
    }
    let mut bytes = Vec::with_capacity(hex.len() / 2);
    for offset in (0..hex.len()).step_by(2 * WIDTH) {
        bytes.extend_from_slice(&blobs::hex_decode_32(&hex[offset..offset + 64])?);
        let len = &hex[offset + 64..offset + 2 * WIDTH];
        if !len.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Error::bad("invalid child length"));
        }
        let len = u32::from_str_radix(len, 16).map_err(|_| Error::bad("invalid child length"))?;
        if len as usize > mygo_types::MAX_BLOB_BYTES {
            return Err(Error::bad("invalid child length"));
        }
        bytes.extend_from_slice(&len.to_be_bytes());
    }
    Ok(bytes)
}

fn children(bytes: &[u8]) -> impl Iterator<Item = Part> + '_ {
    bytes.as_chunks::<WIDTH>().0.iter().map(|chunk| {
        (
            chunk[..32].try_into().unwrap(),
            i64::from(u32::from_be_bytes(chunk[32..].try_into().unwrap())),
        )
    })
}

pub(crate) fn check_snapshot(bytes: &[u8], count: usize, root_len: usize) -> Result<()> {
    if bytes.len() / WIDTH != count
        || root_len as u64 + children(bytes).map(|(_, len)| len as u64).sum::<u64>()
            > crate::vfs::MAX_TREE_BYTES as u64
    {
        return Err(Error::bad("snapshot count or byte budget mismatch"));
    }
    Ok(())
}

pub(crate) fn snapshot(tx: &mut DbTx<'_>, id: &str) -> Result<()> {
    let (hash, len, files): ([u8; 32], i64, Vec<u8>) = tx
        .prepare_cached(
            "SELECT manifest_blob_hash,manifest_byte_len,file_blobs FROM snapshots WHERE id=?",
        )?
        .query_row([id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
    blobs::acquire(tx, &hash, len)?;
    for ((hash, len), count) in counts(children(&files)) {
        blobs::acquire_count(tx, &hash, len, count)?;
    }
    Ok(())
}

pub(crate) fn plan_held(tx: &DbTx<'_>, id: &str) -> Result<bool> {
    Ok(tx
        .prepare_cached("SELECT 1 FROM input_plans WHERE id=? AND state<>'expired'")?
        .exists([id])?)
}

pub(crate) fn plan(tx: &mut DbTx<'_>, id: &str, was_held: bool) -> Result<()> {
    let row: Option<([u8; 32], i64, Vec<u8>)> = tx
        .prepare_cached(
            "SELECT segments_blob_hash,segments_byte_len,media_blobs FROM input_plans
        WHERE id=? AND (state<>'expired')<>?",
        )?
        .query_row((id, was_held), |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .optional()?;
    if let Some((hash, len, media)) = row {
        for ((hash, len), count) in counts(std::iter::once((hash, len)).chain(children(&media))) {
            if was_held {
                blobs::release(tx, &hash, len, count)?;
            } else {
                blobs::acquire_count(tx, &hash, len, count)?;
            }
        }
    }
    Ok(())
}
