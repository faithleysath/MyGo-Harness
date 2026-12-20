use super::*;

pub(super) fn check(db: &Db) -> Result<u64> {
    let mut errors = 0;
    for sql in [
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
 union all select json_extract(p.value,'$.hash') from parts,json_each(parts.body,'$.parts') p where p.type='object' and json_extract(p.value,'$.type')='blob'),
 counts as (select hash,count(*) n from refs group by hash)
 select (select count(*) from counts where not exists(select 1 from blobs where content_hash=hash and ready=1))+
 count(*) from blobs left join counts on content_hash=hash where ref_count!=coalesce(n,0) or length(data)!=byte_len",
 "select count(*) from file_revisions r join blobs b on b.content_hash=r.blob_hash where b.byte_len!=r.byte_len",
 "select (select count(*) from sync_digests)!=coalesce((select item_count from sync_prefixes where prefix=''),-1)"
 ]{errors+=db.query_row(sql,[],|r|r.get::<_,i64>(0))? as u64;}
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
            Ok(None) => (),
            Err(_) => errors += 1,
        }
    }
    Ok(errors)
}
