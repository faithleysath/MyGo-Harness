use super::*;

// Explicit projections only; never hash or transmit local bookkeeping columns.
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
    let new = state.map(|s| {
        blake3::hash(format!("{key}:{s}").as_bytes())
            .to_hex()
            .to_string()
    });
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
