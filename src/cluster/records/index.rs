use crate::{Error, Result};
use rusqlite::{Connection, OptionalExtension, params};

type Hash = [u8; 32];
const SPLIT_AT: u64 = 32;

fn xor(left: &mut Hash, right: &Hash) {
    for (a, b) in left.iter_mut().zip(right) {
        *a ^= b;
    }
}

fn bounds(prefix: &str) -> Result<(Hash, Hash)> {
    if prefix.len() > 64 {
        return Err(Error::bad("sync prefix too long"));
    }
    let mut low = [0; 32];
    let mut high = [255; 32];
    for (i, c) in prefix.bytes().enumerate() {
        let n = match c {
            b'0'..=b'9' => c - b'0',
            b'a'..=b'f' => c - b'a' + 10,
            _ => return Err(Error::bad("invalid sync prefix")),
        };
        if i % 2 == 0 {
            low[i / 2] = n << 4;
            high[i / 2] = (n << 4) | 15;
        } else {
            low[i / 2] |= n;
            high[i / 2] = low[i / 2];
        }
    }
    Ok((low, high))
}

pub(crate) fn leaves(
    conn: &Connection,
    scope: &str,
    prefix: &str,
    limit: usize,
) -> Result<Vec<(Hash, Hash)>> {
    let (low, high) = bounds(prefix)?;
    Ok(conn.prepare_cached("SELECT path,state_hash FROM sync_digests WHERE scope=? AND path BETWEEN ? AND ? ORDER BY path LIMIT ?")?.query_map(params![scope,low,high,i64::try_from(limit).map_err(|_| Error::bad("invalid leaf limit"))?], |r|Ok((r.get(0)?,r.get(1)?)))?.collect::<rusqlite::Result<_>>()?)
}

fn cached(conn: &Connection, scope: &str, prefix: &str) -> Result<Option<(u64, Hash, bool)>> {
    Ok(conn
        .prepare_cached(
            "SELECT item_count,fingerprint,split FROM sync_prefixes WHERE scope=? AND prefix=?",
        )?
        .query_row((scope, prefix), |r| {
            Ok((r.get::<_, i64>(0)? as u64, r.get(1)?, r.get(2)?))
        })
        .optional()?)
}

pub(crate) fn summary(conn: &Connection, scope: &str, prefix: &str) -> Result<(u64, Hash)> {
    if let Some((count, hash, _)) = cached(conn, scope, prefix)? {
        return Ok((count, hash));
    }
    // A missing materialized prefix is either empty or a subrange of an unsplit leaf.
    let rows = leaves(conn, scope, prefix, SPLIT_AT as usize + 1)?;
    if rows.len() as u64 > SPLIT_AT {
        return Err(Error::internal("inconsistent prefix index"));
    }
    let mut aggregate = [0; 32];
    for (_, hash) in &rows {
        xor(&mut aggregate, hash);
    }
    Ok((rows.len() as u64, aggregate))
}

fn store(
    conn: &Connection,
    scope: &str,
    prefix: &str,
    count: u64,
    hash: &Hash,
    split: bool,
) -> Result<()> {
    conn.prepare_cached("INSERT INTO sync_prefixes(scope,prefix,item_count,fingerprint,split) VALUES(?,?,?,?,?) ON CONFLICT(scope,prefix) DO UPDATE SET item_count=excluded.item_count,fingerprint=excluded.fingerprint,split=excluded.split")?.execute(params![scope,prefix,count as i64,hash,split])?;
    Ok(())
}

// On the first split the range contains exactly SPLIT_AT + 1 leaves. Long common
// prefixes materialize only the occupied children, including in the collision case.
fn split_range(conn: &Connection, scope: &str, prefix: &str, rows: &[(Hash, Hash)]) -> Result<()> {
    let nibble = prefix.len();
    let mut offset = 0;
    while offset < rows.len() {
        let hex = blake3::Hash::from_bytes(rows[offset].0).to_hex();
        let child = &hex[..nibble + 1];
        let digit = |path: &Hash| {
            if nibble.is_multiple_of(2) {
                path[nibble / 2] >> 4
            } else {
                path[nibble / 2] & 15
            }
        };
        let len = rows[offset..].partition_point(|(p, _)| digit(p) == digit(&rows[offset].0));
        let group = &rows[offset..offset + len];
        let mut hash = [0; 32];
        for (_, h) in group {
            xor(&mut hash, h);
        }
        let split = len as u64 > SPLIT_AT && child.len() < 64;
        store(conn, scope, child, len as u64, &hash, split)?;
        if split {
            split_range(conn, scope, child, group)?;
        }
        offset += len;
    }
    Ok(())
}

pub(super) fn update(conn: &Connection, scope: &str, key: &str, new: Option<Hash>) -> Result<()> {
    let path = *blake3::hash(key.as_bytes()).as_bytes();
    let old: Option<Hash> = conn
        .prepare_cached("SELECT state_hash FROM sync_digests WHERE scope=? AND path=?")?
        .query_row((scope, &path), |r| r.get(0))
        .optional()?;
    if old == new {
        return Ok(());
    }
    if let Some(hash) = new {
        conn.prepare_cached("INSERT INTO sync_digests(scope,path,item_key,state_hash) VALUES(?,?,?,?) ON CONFLICT(scope,path) DO UPDATE SET state_hash=excluded.state_hash")?.execute(params![scope,path,key,hash])?;
    } else {
        conn.prepare_cached("DELETE FROM sync_digests WHERE scope=? AND path=?")?
            .execute((scope, &path))?;
    }
    let hex = blake3::Hash::from_bytes(path).to_hex();
    for depth in 0..=64 {
        let prefix = &hex[..depth];
        let (count, mut hash, split) = cached(conn, scope, prefix)?.unwrap_or((0, [0; 32], false));
        let count = (count + u64::from(new.is_some()))
            .checked_sub(u64::from(old.is_some()))
            .ok_or_else(|| Error::internal("inconsistent prefix count"))?;
        if let Some(h) = old {
            xor(&mut hash, &h)
        }
        if let Some(h) = new {
            xor(&mut hash, &h)
        }
        if count == 0 {
            conn.prepare_cached("DELETE FROM sync_prefixes WHERE scope=? AND prefix=?")?
                .execute((scope, prefix))?;
        } else {
            let expand = !split && count > SPLIT_AT && depth < 64;
            store(conn, scope, prefix, count, &hash, split || expand)?;
            if expand {
                let rows = leaves(conn, scope, prefix, SPLIT_AT as usize + 1)?;
                split_range(conn, scope, prefix, &rows)?;
            }
        }
        if !split {
            break;
        }
    }
    Ok(())
}

pub(crate) fn clear_scope(conn: &Connection, scope: &str) -> Result<()> {
    conn.execute("INSERT INTO sync_excluded(scope,item_key) SELECT scope,item_key FROM sync_digests WHERE scope=? ON CONFLICT DO NOTHING",[scope])?;
    conn.execute("DELETE FROM sync_digests WHERE scope=?", [scope])?;
    conn.execute("DELETE FROM sync_prefixes WHERE scope=?", [scope])?;
    Ok(())
}
