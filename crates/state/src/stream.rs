use super::*;

pub(super) fn subscription(db: &Db, id: EntryId) -> Result<V> {
    let e = content::info(db, id)?;
    let sub = &e["meta"]["subscriptions"];
    let local: String = db.query_row("select node_id from local_node", [], |r| r.get(0))?;
    if sub["source"] != id.as_str()
        || sub["receiver"] != local
        || e["clocks"]["subscriptions"].is_null()
    {
        return Err(Forbidden);
    }
    Ok(sub.clone())
}
impl Ledger {
    pub async fn event(&self, id: EntryId, args: V) -> Result<(EntryId, V, bool)> {
        let s = self.1;
        self.run(true,move|db|{
            let sub=subscription(db,id)?;
            let target=field(&sub,"target")?.parse().map_err(|_|Invalid)?;
            let e=branch::info(db,target)?;
            let event=field(&args,"eventId")?;
            if event.len()>512||args["source"]!=id.as_str(){return Err(Invalid)}
            let key=format!("event:{}",blake3::hash(format!("{id}:{target}:{event}").as_bytes()));
            let hash=blake3::hash(args["payload"].to_string().as_bytes()).to_string();
            let text=format!("[External event {id} / {}] {}",json!(event),args.get("payload").ok_or(Invalid)?);
            let v=json!({"id":target,"action":"enqueue","payload":{"parts":[{"type":"text","text":text}]}});
            let exists:bool=db.query_row("select exists(select 1 from inbox where branch_id=? and idempotency_key=?)",params![target.as_str(),key],|r|r.get(0))?;
            let receipt=call(db,&v,&key,&hash,s,&json!({"external":id}))?;
            Ok((target,receipt,!exists&&sub["wake"]==true&&e["meta"]["pause"]!=true))
        }).await
    }
}
pub(super) fn heads(db: &Db, id: EntryId) -> Result<Vec<String>> {
    many(
        db,
        "select distinct record_id from stream_heads where stream_id=? and removed=0",
        [id.as_str()],
    )
}
pub(super) fn expected(db: &Db, id: EntryId, v: &V) -> Result<Option<RecordId>> {
    let h = heads(db, id)?;
    let expected = v.get("expectedHead").ok_or(Invalid)?;
    if expected.is_null() {
        return if h.is_empty() {
            Ok(None)
        } else {
            Err(Conflict)
        };
    }
    let rec = field(v, "expectedHead")?;
    if !h.iter().any(|s| s == rec) {
        return Err(Conflict);
    }
    Ok(Some(rec.parse().map_err(|_| Invalid)?))
}
pub(super) fn add(db: &Db, id: EntryId, rec: RecordId) -> Result<()> {
    let tag = new::<HeadTag>()?;
    db.execute(
        "insert into stream_heads(stream_id,record_id,tag) values(?,?,?)",
        [id.as_str(), rec.as_str(), tag.as_str()],
    )?;
    sync::touch(db, "stream_heads", tag.as_str())
}
pub(super) fn revoke(db: &Db, id: EntryId, only: Option<RecordId>) -> Result<()> {
    let tags = many(
        db,
        "update stream_heads set removed=1 where stream_id=?1 and removed=0 and (?2 is null or record_id=?2) returning tag",
        params![id.as_str(), only.as_ref().map(Id::as_str)],
    )?;
    for tag in tags {
        sync::touch(db, "stream_heads", &tag)?;
    }
    Ok(())
}
pub(super) fn remove(db: &Db, id: EntryId) -> Result<()> {
    if heads(db, id)?.len() > 1 {
        return Err(Conflict);
    }
    revoke(db, id, None)
}
fn lock_parts(db: &Db, body: &mut V) -> Result<()> {
    if let Some(parts) = body.get_mut("parts") {
        let parts = parts.as_array_mut().ok_or(Invalid)?;
        if parts.len() > 128 {
            return Err(Limit);
        }
        for part in parts {
            if part["type"] == "ref" && part["hash"].is_string() {
                return Err(Invalid);
            }
            if part["type"] == "blob" {
                let hash = media::upload(db, field(part, "uploadId")?)?;
                media::retain(db, &hash, 1)?;
                *part = json!({"type":"blob","hash":hash});
            }
        }
    }
    Ok(())
}
fn release(db: &Db, body: &V) -> Result<()> {
    if let Some(parts) = body["parts"].as_array() {
        for part in parts
            .iter()
            .filter(|p| p["type"] == "blob" || (p["type"] == "ref" && p["hash"].is_string()))
        {
            media::retain(db, field(part, "hash")?, -1)?;
        }
    }
    Ok(())
}
pub(super) fn on_chain(db: &Db, head: RecordId, cut: RecordId) -> Result<bool> {
    Ok(db.query_row("with recursive chain(id) as (select ?1 union select parent from records join chain c on records.id=c.id where parent is not null) select exists(select 1 from chain join records using(id) where id=?2)",[head.as_str(),cut.as_str()],|r|r.get(0))?)
}
pub(super) fn call(
    db: &Db,
    v: &V,
    key: &str,
    hash: &str,
    semantics: Semantics,
    refs: &V,
) -> Result<V> {
    let id = field(v, "id")?.parse::<EntryId>().map_err(|_| Invalid)?;
    let e = content::info(db, id)?;
    let action = field(v, "action")?;
    if action.starts_with("annotations.")
        && let Some(pin) = v.get("packageRevision")
    {
        let (name, _) = field(&e, "extType")?.split_once('/').ok_or(Invalid)?;
        let m = space::manifest(db, name, semantics).map_err(|_| Conflict)?;
        package::check_revision(db, &m, pin)?;
    }
    if action.starts_with("annotations.")
        || matches!(action, "place" | "move" | "remove" | "link" | "unlink")
    {
        return structured::action(db, id, &e, v, semantics);
    }
    let branch = e["extType"] == "mygo/branch";
    if branch && !matches!(action, "enqueue" | "withdraw") {
        return branch::action(db, id, &e, v, semantics);
    }
    if action == "events.subscribe" {
        space::annotatable(db, &e)?;
        let target = field(v, "target")?.parse().map_err(|_| Invalid)?;
        branch::info(db, target)?;
        let receiver: String = db.query_row("select node_id from local_node", [], |r| r.get(0))?;
        if v.get("source").is_some_and(|x| x != id.as_str())
            || v.get("wake").is_some_and(|x| !x.is_boolean())
        {
            return Err(Invalid);
        }
        let sub = json!({"source":id,"target":target,"receiver":receiver,"wake":v["wake"]==true});
        content::patch(db, id, "subscriptions", &sub)?;
        return Ok(sub);
    }
    if action == "events.unsubscribe" {
        content::patch(db, id, "subscriptions", &V::Null)?;
        return Ok(json!({"entryId":id}));
    }
    if action == "configure" {
        if v["group"] == "subscriptions" {
            return Err(Forbidden);
        }
        content::patch(db, id, field(v, "group")?, v.get("value").ok_or(Invalid)?)?;
        return Ok(json!({"entryId":id}));
    }
    if e["kind"] != "stream" || (!branch && !e["extType"].is_null()) {
        return Err(Invalid);
    }
    let parent = if branch { None } else { expected(db, id, v)? };
    match action {
        "append" => {
            if db.query_row(
                "select exists(select 1 from inbox where branch_id=? and withdrawn=0)",
                [id.as_str()],
                |r| r.get::<_, bool>(0),
            )? {
                return Err(Conflict);
            }
            let kind = field(v, "kind")?;
            let mut body = v.get("body").ok_or(Invalid)?.clone();
            lock_parts(db, &mut body)?;
            let rec = new::<Record>()?;
            db.execute(
                "insert into records values(?,?,?,?,?)",
                params![
                    rec.as_str(),
                    parent.as_ref().map(Id::as_str),
                    kind,
                    body.to_string(),
                    now_ms()
                ],
            )?;
            sync::touch(db, "records", rec.as_str())?;
            revoke(db, id, parent)?;
            add(db, id, rec)?;
            Ok(json!({"entryId":id,"head":rec}))
        }
        "fork" => {
            let cut = if let Some(at) = v.get("at") {
                let cut = at.as_str().ok_or(Invalid)?.parse().map_err(|_| Invalid)?;
                if !on_chain(db, parent.ok_or(Conflict)?, cut)? {
                    return Err(Conflict);
                }
                Some(cut)
            } else {
                parent
            };
            let fork = content::create(db, field(v, "uri")?, "stream")?;
            if let Some(cut) = cut {
                add(db, fork, cut)?;
            }
            Ok(json!({"entryId":fork,"head":cut}))
        }
        "enqueue" => {
            if let Some((old, req)) = db
                .query_row(
                    "select id,request_hash from inbox where branch_id=? and idempotency_key=?",
                    [id.as_str(), key],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                )
                .optional()?
            {
                if req != hash {
                    return Err(Conflict);
                }
                return Ok(json!({"entryId":id,"inboxId":old}));
            }
            let external = refs.get("external").and_then(V::as_str);
            let kind = if external.is_some() {
                "external_event"
            } else if branch {
                "user"
            } else {
                field(v, "kind")?
            };
            if !matches!(kind, "user" | "external_event" | "task_event") {
                return Err(Invalid);
            }
            let mut payload = v.get("payload").ok_or(Invalid)?.clone();
            if branch {
                payload = branch::input(db, id, &payload, semantics, refs)?;
            } else {
                lock_parts(db, &mut payload)?;
            }
            let payload = payload.to_string();
            let (count, bytes): (i64, i64) = db.query_row(
                "select count(*),coalesce(sum(length(cast(payload as blob))),0)
                 from inbox where branch_id=? and withdrawn=0",
                [id.as_str()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let reserved: i64 = db.query_row(
                "select coalesce(sum(completion_reserved),0) from local_jobs where branch_id=?",
                [id.as_str()],
                |r| r.get(0),
            )?;
            if count + reserved >= 128
                || bytes + reserved * 24576 + payload.len() as i64 > 4 * 1024 * 1024
            {
                return Err(Limit);
            }
            let digest =
                blake3::derive_key("MyGo Inbox delivery v2", format!("{id}:{key}").as_bytes());
            let msg = InboxId::from_bytes(*digest.first_chunk().ok_or(Storage)?);
            db.execute("insert into inbox(id,branch_id,kind,idempotency_key,request_hash,payload,source,origin_node,notify,ts) select ?,?,?,?,?,?,?,node_id,?,? from local_node",params![msg.as_str(),id.as_str(),kind,key,hash,payload,external.unwrap_or("admin"),v["notify"]==true,now_ms()])?;
            sync::touch(db, "inbox", msg.as_str())?;
            Ok(json!({"entryId":id,"inboxId":msg}))
        }
        "withdraw" => {
            let msg = field(v, "inboxId")?
                .parse::<InboxId>()
                .map_err(|_| Invalid)?;
            let body:V=db.query_row("update inbox set withdrawn=1 where id=? and branch_id=? and withdrawn=0 and target_node is null and not exists(select 1 from driver_sessions where delivery_ref=inbox.id) returning payload",[msg.as_str(),id.as_str()],|r|r.get(0)).optional()?.ok_or(Conflict)?;
            release(db, &body)?;
            sync::touch(db, "inbox", msg.as_str())?;
            Ok(json!({"inboxId":msg,"withdrawn":true}))
        }
        _ => Err(Invalid),
    }
}
pub(super) fn read(db: &Db, id: EntryId, op: Query, v: &V) -> Result<V> {
    if content::info(db, id)?["kind"] != "stream" {
        return Err(Invalid);
    }
    if matches!(op, Query::Inbox) {
        let limit = match v.get("limit") {
            None => 64,
            Some(n) => n
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .filter(|n| (1..=128).contains(n))
                .ok_or(Invalid)?,
        };
        let after = if let Some(cursor) = v.get("cursor") {
            db.query_row(
                "select ts,rowid from inbox where branch_id=? and id=?",
                [id.as_str(), cursor.as_str().ok_or(Invalid)?],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
            )
            .optional()?
            .ok_or(Invalid)?
        } else {
            (i64::MIN, 0)
        };
        let mut stmt = db.prepare(
            "select json_object('inboxId',id,'kind',kind,'source',source,'payload',json_remove(payload,'$._delivery_epoch'),'ts',ts)
             from inbox where branch_id=? and withdrawn=0 and (ts,rowid)>(?,?)
             order by ts,rowid limit ?",
        )?;
        let mut items = stmt.query(params![id.as_str(), after.0, after.1, limit])?;
        let mut page = Vec::new();
        let mut bytes = 2;
        while let Some(row) = items.next()? {
            let item: String = row.get(0)?;
            bytes += item.len() + 1;
            if bytes > 1024 * 1024 && !page.is_empty() {
                break;
            }
            page.push(serde_json::from_str::<V>(&item).map_err(|_| Storage)?);
        }
        return Ok(V::Array(page));
    }
    let h = heads(db, id)?;
    if h.is_empty() {
        return Ok(json!([]));
    }
    let head = match v["head"].as_str() {
        Some(s) if h.iter().any(|x| x == s) => s,
        None if h.len() == 1 => &h[0],
        _ => return Err(Conflict),
    };
    let start = if let Some(cursor) = v["cursor"].as_str() {
        if !on_chain(
            db,
            head.parse().map_err(|_| Storage)?,
            cursor.parse().map_err(|_| Invalid)?,
        )? {
            return Err(Invalid);
        }
        cursor
    } else {
        head
    };
    rows(db,"with recursive chain(id,n) as (select ?1,1 union all select parent,n+1 from chain c join records r on r.id=c.id where parent is not null and n<12)
 select json_object('id',r.id,'kind',kind,'body',json(body),'parent',parent,'ts',ts) from chain c join records r on r.id=c.id order by n desc",[start])
}

#[derive(Default)]
pub struct Sweep {
    after: i64,
    pending: Option<ReferenceScan>,
}

struct ReferenceScan {
    changes: u64,
    leaves: std::collections::HashSet<String>,
    source: usize,
    after: i64,
}

impl ReferenceScan {
    // Include inactive rows in the cursor budget, not in the reference set.
    fn complete(&mut self, db: &Db) -> Result<bool> {
        const SOURCES: [&str; 5] = [
            "select rowid,body from records where rowid>? order by rowid",
            "select rowid,retained_refs from snapshots where rowid>? order by rowid",
            "select rowid,case when withdrawn=0 then payload else '' end from inbox where rowid>? order by rowid",
            "select rowid,case when deleted=0 then meta else '' end from entries where rowid>? order by rowid",
            "select h.rowid,case when e.deleted=0 and e.ext_type='mygo/annotations' then
              (select json_group_array(json_extract(c.value,'$.anchor.record_id'))
               from file_revisions r join blobs b on b.content_hash=r.blob_hash,
                    json_each(cast(b.data as text)) c
               where r.id=h.revision_id and json_extract(c.value,'$.anchor.kind')='record_id')
             else '' end from file_heads h join entries e on e.id=h.entry_id
             where h.rowid>? order by h.rowid",
        ];
        let (mut rows, mut bytes) = (0, 0);
        while let Some(sql) = SOURCES.get(self.source) {
            let mut stmt = db.prepare(sql)?;
            let mut q = stmt.query([self.after])?;
            while let Some(row) = q.next()? {
                self.after = row.get(0)?;
                let text = row.get_ref(1)?.as_str().map_err(|_| Storage)?;
                for (pos, _) in text.match_indices("rec_") {
                    if let Some(id) = text.get(pos..pos + 30) {
                        self.leaves.remove(id);
                    }
                }
                if self.leaves.is_empty() {
                    return Ok(true);
                }
                rows += 1;
                bytes += text.len();
                if rows >= 2048 || bytes >= 1024 * 1024 {
                    return Ok(false);
                }
            }
            self.source += 1;
            self.after = 0;
        }
        Ok(true)
    }
}

fn candidates(db: &Db, cursor: &mut Sweep) -> Result<ReferenceScan> {
    let end:i64=db.query_row(
        "select coalesce(max(rowid),0) from (select rowid from records where rowid>? order by rowid limit 512)",
        [cursor.after],|r|r.get(0)
    )?;
    let mut stmt = db.prepare(
        "select r.rowid,r.id from records r where r.rowid>?1 and r.rowid<=?2
         and not exists(select 1 from records where parent=r.id)
         and not exists(select 1 from stream_heads where record_id=r.id and removed=0)
         and not exists(select 1 from turn_settled where record_id=r.id)
         and not exists(select 1 from runs where input_head=r.id)
         order by r.rowid limit 16",
    )?;
    let mut q = stmt.query([cursor.after, end])?;
    let mut leaves = std::collections::HashSet::new();
    while let Some(row) = q.next()? {
        cursor.after = row.get(0)?;
        leaves.insert(row.get::<_, String>(1)?);
    }
    if leaves.len() < 16 {
        cursor.after = end;
    }
    if !db.query_row(
        "select exists(select 1 from records where rowid>?)",
        [cursor.after],
        |r| r.get::<_, bool>(0),
    )? {
        cursor.after = 0;
    }
    Ok(ReferenceScan {
        changes: db.total_changes(),
        leaves,
        source: 0,
        after: 0,
    })
}

pub(super) fn collect(db: &Db, mut cursor: Sweep) -> Result<Sweep> {
    let now = now_ms();
    db.execute("delete from command_receipts where rowid in (select rowid from command_receipts where received_at<? limit 128)",[now-86400000])?;
    db.execute("delete from mcp_pending_login where expires_at<=?", [now])?;
    db.execute("delete from blob_staging where rowid in (select rowid from blob_staging where expires_at<? limit 128)",[now])?;
    // M1 has no peer frontier: once joined, no global reclamation proof is available.
    if db.query_row("select cluster_id is not null or membership_gen!=0 or exists(select 1 from local_jobs) from local_node",[],|r|r.get::<_,bool>(0))?{return Ok(cursor)}
    // Any intervening write invalidates a partial proof, including writes in this batch.
    let mut scan = match cursor.pending.take() {
        Some(scan) if scan.changes == db.total_changes() => scan,
        _ => candidates(db, &mut cursor)?,
    };
    if !scan.leaves.is_empty() && !scan.complete(db)? {
        cursor.pending = Some(scan);
        return Ok(cursor);
    }
    for id in scan.leaves {
        let body: V = db.query_row(
            "delete from records where id=? returning body",
            [&id],
            |r| r.get(0),
        )?;
        release(db, &body)?;
        sync::touch(db, "records", &id)?;
    }
    let mut bytes = 0i64;
    for hash in many(
        db,
        "select content_hash from blobs b where ref_count=0 and not exists(select 1 from blob_staging where blob_hash=b.content_hash) order by created_at limit 16",
        [],
    )? {
        bytes += db.query_row(
            "delete from blobs where content_hash=? returning byte_len",
            [hash],
            |r| r.get::<_, i64>(0),
        )?;
        if bytes >= 4 * 1024 * 1024 {
            break;
        }
    }
    Ok(cursor)
}
