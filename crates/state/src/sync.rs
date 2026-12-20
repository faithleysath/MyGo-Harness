use super::*;
use base64::prelude::{BASE64_STANDARD as B64, Engine as _};

fn secret(table: &str) -> Option<usize> {
    match table {
        "shared_secrets" => Some(4),
        "mcp_grants" => Some(5),
        _ => None,
    }
}
fn normalized(db: &Db, table: &str, id: &str, s: &str) -> Result<String> {
    let Some(i) = secret(table) else {
        return Ok(s.to_owned());
    };
    let mut v: V = serde_json::from_str(s).map_err(|_| Storage)?;
    if let Some(cipher) = v[i].as_str() {
        let owner = if table == "shared_secrets" {
            v[2].as_str().ok_or(Storage)?
        } else {
            id
        };
        v[i] = json!(protect::open(db, owner, cipher)?);
    }
    Ok(v.to_string())
}
fn digest(db: &Db, table: &str, id: &str, s: &str) -> Result<String> {
    Ok(
        blake3::hash(format!("{table}:{id}:{}", normalized(db, table, id, s)?).as_bytes())
            .to_hex()
            .to_string(),
    )
}
pub(super) fn audit(db: &Db) -> Result<u64> {
    let mut errors = 0;
    let mut tree = std::collections::BTreeMap::<String, (usize, [u8; 32])>::new();
    for &(table, pk, cols) in PROJECTIONS {
        let mut st = db.prepare(&format!("select {pk},json_array({cols}) from {table}"))?;
        let mut q = st.query([])?;
        while let Some(r) = q.next()? {
            let id: String = r.get(0)?;
            let key = format!("{table}:{id}");
            let path = blake3::hash(key.as_bytes()).to_hex().to_string();
            let Ok(hash) = digest(db, table, &id, &r.get::<_, String>(1)?) else {
                errors += 1;
                continue;
            };
            if !db.query_row("select exists(select 1 from sync_digests where item_key=? and path=? and state_hash=?)",params![key,path,hash],|r|r.get::<_,bool>(0))?{errors+=1}
            for p in ["", &path[..2]] {
                let (n, fp) = tree.entry(p.to_owned()).or_default();
                *n += 1;
                for (a, b) in fp
                    .iter_mut()
                    .zip(mygo_foundation::hex_decode_32(&hash).map_err(|_| Storage)?)
                {
                    *a ^= b
                }
            }
        }
    }
    let mut stmt = db.prepare("select prefix,item_count,split,fingerprint from sync_prefixes")?;
    let mut q = stmt.query([])?;
    while let Some(r) = q.next()? {
        let p: String = r.get(0)?;
        let (count, fp) = tree.remove(&p).unwrap_or_default();
        if count as i64 != r.get::<_, i64>(1)?
            || fp.as_slice() != r.get::<_, Vec<u8>>(3)?
            || r.get::<_, bool>(2)? != p.is_empty()
        {
            errors += 1
        }
    }
    Ok(errors + tree.len() as u64)
}

// Explicit projections only; never hash or transmit local bookkeeping columns.
mod exchange;
const PROJECTIONS: &[(&str, &str, &str)] = &[
    (
        "runs",
        "id",
        "id,branch_id,origin_node,driver,model_id,input_head,attempt_no,outcome,usage,metrics,error,times",
    ),
    (
        "providers",
        "id",
        "id,name,base_url,protocol,endpoint_ref,archived,hlc",
    ),
    (
        "models",
        "id",
        "id,provider_id,model_key,context_window,max_output,modalities,reasoning_options,cache_options,archived,hlc",
    ),
    (
        "shared_secrets",
        "id",
        "id,owner_kind,owner_id,endpoint_binding,protected_value,revoked,hlc",
    ),
    (
        "entries",
        "id",
        "id,parent_id,name,kind,ext_type,meta,field_clocks,deleted,deleted_ts",
    ),
    (
        "file_revisions",
        "id",
        "id,entry_id,parents,blob_hash,byte_len,mime,author,ts",
    ),
    (
        "snapshots",
        "id",
        "id,root_entry_id,label,manifest_hash,manifest_len,retained_refs",
    ),
    ("records", "id", "id,parent,kind,body,ts"),
    ("stream_heads", "tag", "stream_id,record_id,tag,removed"),
    (
        "mcp_grants",
        "server_entry_id",
        "server_entry_id,generation,auth_ref,auth_fingerprint,refresher_node,access_credentials,refreshable,revoked,hlc",
    ),
    (
        "cluster_membership",
        "cluster_id",
        "cluster_id,algorithm,owner_public_key,signed_roster,owner_key_vault",
    ),
    ("turn_settled", "record_id", "record_id"),
    (
        "inbox",
        "id",
        "id,branch_id,kind,idempotency_key,request_hash,payload,source,target_node,origin_node,notify,withdrawn,ts",
    ),
];

pub(super) fn touch(db: &Db, table: &str, id: &str) -> Result<()> {
    let &(_, pk, cols) = PROJECTIONS.iter().find(|t| t.0 == table).ok_or(Storage)?;
    let key = format!("{table}:{id}");
    let path = blake3::hash(key.as_bytes()).to_hex().to_string();
    let old = db
        .query_row(
            "select state_hash from sync_digests where item_key=?",
            [&key],
            |r| r.get::<_, String>(0),
        )
        .optional()?;
    let state = db
        .query_row(
            &format!("select json_array({cols}) from {table} where {pk}=?"),
            [id],
            |r| r.get::<_, String>(0),
        )
        .optional()?;
    let new = state.map(|s| digest(db, table, id, &s)).transpose()?;
    if new == old {
        return Ok(());
    }
    if let Some(h) = &new {
        db.execute(
            "insert or replace into sync_digests values(?,?,?)",
            params![path, key, h],
        )?;
    } else {
        db.execute("delete from sync_digests where item_key=?", [key])?;
    }
    for prefix in ["", &path[..2]] {
        let (mut count, mut fp) = db
            .query_row(
                "select item_count,fingerprint from sync_prefixes where prefix=?",
                [prefix],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, Vec<u8>>(1)?)),
            )
            .optional()?
            .unwrap_or((0, vec![0; 32]));
        for h in old.iter().chain(&new) {
            for (a, b) in fp
                .iter_mut()
                .zip(mygo_foundation::hex_decode_32(h).map_err(|_| Storage)?)
            {
                *a ^= b;
            }
        }
        count += i64::from(new.is_some()) - i64::from(old.is_some());
        db.execute(
            "insert or replace into sync_prefixes values(?,?,?,?)",
            params![prefix, count, prefix.is_empty(), fp],
        )?;
    }
    Ok(())
}
