use super::*;

pub(super) fn check(db: &Db) -> Result<u64> {
    let mut errors = sync::audit(db)? + u64::from(cluster::current(db).is_err());
    let (seed, id): (Vec<u8>, String) =
        db.query_row("select iroh_secret_key,node_id from local_node", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    if seed.len() != 32
        || mygo_foundation::trust::SecretKey::from_bytes(seed.first_chunk().ok_or(Storage)?)
            .public()
            .to_string()
            != id
    {
        errors += 1
    }
    for sql in [
 "select count(*) from cluster_membership where cluster_id is not (select cluster_id from local_node) or algorithm!=json_extract(owner_public_key,'$.alg') or json(owner_public_key)!=json_extract(signed_roster,'$.owner_pubkey')",
 "select count(*) from mcp_pending_login p where previous_generation!=coalesce((select generation from mcp_grants g where g.server_entry_id=p.server_entry_id),0)",
 "select count(*) from driver_sessions s where not exists(select 1 from entries where id=s.branch_id and ext_type='mygo/branch') or (s.confirmed_head is not null and not exists(select 1 from records where id=s.confirmed_head)) or (delivery_ref is not null and not exists(select 1 from inbox where id=delivery_ref and branch_id=s.branch_id))",
 "select count(*) from local_mcp_oauth l left join mcp_grants g using(server_entry_id) where l.generation<1 or (g.server_entry_id is not null and (g.generation!=l.generation or g.revoked or g.auth_ref!=l.auth_ref or g.auth_fingerprint!=l.auth_fingerprint or g.refresher_node!=(select node_id from local_node)))",
 "select count(*) from mcp_grants where generation<1 or (revoked and access_credentials is not null)",
 "select count(*) from runs r where not exists(select 1 from records where id=r.input_head) or (r.origin_node=(select node_id from local_node) and r.outcome='running')!=exists(select 1 from local_jobs j where j.kind='loop' and j.branch_id=r.branch_id and j.attempt_id=r.id and j.origin_record_id is null)",
 "select count(*) from local_jobs j left join runs r on j.attempt_id=r.id where r.id is null or j.branch_id!=r.branch_id or (j.origin_record_id is not null and (r.outcome!='ok' or not exists(select 1 from records where id=j.origin_record_id and kind='assistant' and json_extract(body,'$.runId')=r.id))) or (j.kind='detached' and (j.origin_record_id is null or j.call_id is null or not exists(select 1 from records a,json_each(a.body,'$.parts') p where a.id=j.origin_record_id and json_extract(p.value,'$.type')='tool_call' and json_extract(p.value,'$.callId')=j.call_id) or j.completion_reserved!=1 or j.detach_receipt is null))",
 "select count(*) from records r where json_type(body,'$.branchId')='text' and not exists(select 1 from inbox where id=json_extract(r.body,'$.delivery') and withdrawn=1 and branch_id=json_extract(r.body,'$.branchId') and kind=json_extract(r.body,'$.source'))",
 "select count(*) from (select json_extract(body,'$.delivery') from records where json_type(body,'$.branchId')='text' group by 1 having count(*)>1)",
 "select count(*) from turn_settled s where not exists(select 1 from records where id=s.record_id and kind='assistant')",
 "with recursive reachable(id) as (select id from entries where parent_id is null and deleted=0 union select e.id from entries e join reachable r on e.parent_id=r.id where e.deleted=0) select count(*) from entries where deleted=0 and id not in reachable",
 "select count(*)!=1 from entries where parent_id is null and deleted=0 and name='' and kind='dir'",
 "select count(*) from entries e where e.deleted=0 and e.parent_id is not null and not exists(select 1 from entries where id=e.parent_id and kind='dir' and deleted=0)",
 "select count(*) from file_heads h where not exists(select 1 from file_revisions where entry_id=h.entry_id and id=h.revision_id)",
 "with used as (select distinct p.value id from file_revisions r,json_each(r.parents) p)
 select count(*) from file_revisions r left join used u using(id) left join file_heads h on h.revision_id=r.id where (u.id is null)!=(h.revision_id is not null)",
 "select count(*) from file_revisions r,json_each(r.parents) p where not exists(select 1 from file_revisions where id=p.value and entry_id=r.entry_id)",
 "select count(*) from entries e where kind='file' and not exists(select 1 from file_heads where entry_id=e.id)",
 "select count(*) from stream_heads h where removed=0 and (not exists(select 1 from records where id=h.record_id) or not exists(select 1 from entries where id=h.stream_id and kind='stream' and deleted=0))",
 "with recursive rooted(id) as (select id from records where parent is null union select r.id from records r join rooted on r.parent=rooted.id)
 select (select count(*) from records)-count(*) from rooted",
 "with parts(body) as (select body from records union all select payload from inbox where withdrawn=0),
 refs(hash) as (select blob_hash from file_revisions union all select manifest_hash from snapshots
 union all select json_extract(p.value,'$.hash') from snapshots,json_each(retained_refs) p where p.type='object'
 union all select json_extract(p.value,'$.hash') from parts,json_each(parts.body,'$.parts') p where p.type='object' and (json_extract(p.value,'$.type')='blob' or (json_extract(p.value,'$.type')='ref' and json_type(p.value,'$.hash')='text'))),
 counts as (select hash,count(*) n from refs group by hash)
 select (select count(*) from counts where not exists(select 1 from blobs where content_hash=hash and ready=1))+
 count(*) from blobs left join counts on content_hash=hash where ref_count!=coalesce(n,0) or length(data)!=byte_len",
 "select count(*) from file_revisions r join blobs b on b.content_hash=r.blob_hash where b.byte_len!=r.byte_len",
 "select (select count(*) from sync_digests)!=coalesce((select item_count from sync_prefixes where prefix=''),-1)"
 ]{errors+=db.query_row(sql,[],|r|r.get::<_,i64>(0))? as u64;}
    if errors != 0 {
        return Ok(errors);
    }
    let mut stmt=db.prepare("select id,parent_id,name,kind,ext_type,field_clocks from entries where deleted=0 and parent_id is not null")?;
    let mut q = stmt.query([])?;
    while let Some(r) = q.next()? {
        let id = r
            .get::<_, String>(0)?
            .parse::<EntryId>()
            .map_err(|_| Storage)?;
        let parent = r
            .get::<_, String>(1)?
            .parse::<EntryId>()
            .map_err(|_| Storage)?;
        let name: String = r.get(2)?;
        let clocks: V = r.get(5)?;
        if [
            "placement",
            "config",
            "pause",
            "subscriptions",
            "default_canvas",
        ]
        .iter()
        .any(|k| clocks.get(k).is_none())
        {
            errors += 1;
        }
        match content::slot(db, parent, &name) {
            Ok(Some((expected, kind, ext))) => {
                if id != expected
                    || r.get::<_, String>(3)? != kind
                    || r.get::<_, Option<String>>(4)?.as_deref() != ext
                {
                    errors += 1;
                }
            }
            Ok(None) => {
                if id.is_reserved()
                    || r.get::<_, Option<String>>(4)?.as_deref() == Some("mygo/annotations")
                {
                    errors += 1;
                }
            }
            Err(_) => errors += 1,
        }
    }
    // Do not walk corrupt ancestry after the acyclicity check failed.
    if errors != 0 {
        return Ok(errors);
    }
    let mut groups=db.prepare("select h.record_id,exists(select 1 from local_jobs j where j.branch_id=h.stream_id and j.origin_record_id is not null and j.kind='loop') from stream_heads h join entries e on e.id=h.stream_id where h.removed=0 and e.ext_type='mygo/branch'")?;
    let mut group = groups.query([])?;
    while let Some(r) = group.next()? {
        let mut cur = Some(r.get::<_, String>(0)?);
        let mut open = r.get::<_, bool>(1)?;
        while let Some(raw) = cur {
            let id = raw.parse().map_err(|_| Storage)?;
            let Ok((a, missing)) = branch::pending(db, id) else {
                errors += 1;
                break;
            };
            if !missing.is_empty() && !open {
                errors += 1
            }
            open = false;
            cur = branch::record(db, a)?["parent"].as_str().map(str::to_owned);
        }
    }
    Ok(errors)
}
