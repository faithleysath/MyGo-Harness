use super::*;
use mygo_foundation::{BlobOwnerKind, MAX_BLOB_BYTES};

pub(super) fn put(db: &Db, data: &[u8]) -> Result<String> {
    let hash = blake3::hash(data).to_hex().to_string();
    db.execute("insert or ignore into blobs(content_hash,byte_len,ready,created_at,data) values(?,?,1,?,?)",params![hash,data.len() as i64,now_ms(),data])?;
    Ok(hash)
}
pub(super) fn retain(db: &Db, hash: &str, delta: i64) -> Result<()> {
    if db.execute(
        "update blobs set ref_count=ref_count+? where content_hash=? and ready=1",
        params![delta, hash],
    )? != 1
    {
        return Err(Missing);
    }
    Ok(())
}
pub(super) fn upload(db: &Db, id: &str) -> Result<String> {
    db.query_row("select blob_hash from blob_staging where kind='upload' and id=? and principal='admin' and expires_at>?",params![id,now_ms()],|r|r.get(0)).optional()?.ok_or(Missing)
}
pub(super) fn snapshot(db: &Db, v: &V) -> Result<V> {
    let id = content::locate(db, field(v, "uri")?)?;
    let manifest=rows(db,"with recursive tree(id) as (select ?1 union all select e.id from entries e join tree t on e.parent_id=t.id where deleted=0 limit 4097)
 select json_object('id',e.id,'parent',parent_id,'name',name,'kind',kind,'extType',ext_type,'meta',json(meta),
 'files',(select json_group_array(revision_id) from file_heads where entry_id=e.id),
 'records',(select json_group_array(record_id) from stream_heads where stream_id=e.id and removed=0)) from tree join entries e using(id)",[id.as_str()])?;
    let data = manifest.to_string();
    let hash = put(db, data.as_bytes())?;
    retain(db, &hash, 1)?;
    let snap = new::<Snapshot>()?;
    let mut refs = vec![];
    for item in manifest.as_array().ok_or(Storage)? {
        for rev in item["files"].as_array().ok_or(Storage)? {
            let hash: String = db.query_row(
                "select blob_hash from file_revisions where id=?",
                [rev.as_str().ok_or(Storage)?],
                |r| r.get(0),
            )?;
            retain(db, &hash, 1)?;
            refs.push(json!({"revision":rev,"hash":hash}));
        }
        refs.extend(item["records"].as_array().ok_or(Storage)?.iter().cloned());
    }
    db.execute(
        "insert into snapshots values(?,?,?,?,?,?)",
        params![
            snap.as_str(),
            id.as_str(),
            v["label"].as_str().unwrap_or(""),
            hash,
            data.len() as i64,
            json!(refs)
        ],
    )?;
    sync::touch(db, "snapshots", snap.as_str())?;
    Ok(json!({"id":snap,"hash":hash}))
}
fn authorized(db: &Db, v: &V, hash: &str) -> Result<bool> {
    let owner = field(v, "owner_id")?;
    let slot = field(v, "slot")?.parse::<usize>().map_err(|_| Invalid)?;
    if v["owner_kind"] == "snapshot" && slot == 0 {
        return Ok(db.query_row(
            "select exists(select 1 from snapshots where id=? and manifest_hash=?)",
            [owner, hash],
            |r| r.get(0),
        )?);
    }
    match field(v,"owner_kind")?.parse::<BlobOwnerKind>().map_err(|_|Invalid)? {
        BlobOwnerKind::Revision if slot==0=>Ok(db.query_row(
            "select exists(select 1 from file_revisions f join entries e on e.id=f.entry_id where f.id=? and blob_hash=? and deleted=0)",
            [owner,hash],|r|r.get(0)
        )?),
        BlobOwnerKind::RecordPart=>{
            let body:Option<V>=db.query_row("select body from records where id=?",[owner],|r|r.get(0)).optional()?;
            Ok(body.is_some_and(|v|matches!(v["parts"][slot]["type"].as_str(),Some("blob"|"ref"))&&v["parts"][slot]["hash"]==hash))
        }
        BlobOwnerKind::TempUpload if slot==0=>Ok(upload(db,owner)?==hash),
        _=>Ok(false)
    }
}
// The same conversion serves a read-only context and an inbox snapshot. Only the
// latter materializes inline bytes and pins the resulting blob in the writer.
pub(super) fn context_parts(db: &Db, parts: &V, freeze: bool) -> Result<Vec<V>> {
    use base64::prelude::{BASE64_STANDARD, Engine as _};
    let parts = parts.as_array().filter(|a| a.len() <= 128).ok_or(Invalid)?;
    let mut out = Vec::with_capacity(parts.len());
    for part in parts {
        let kind = field(part, "type")?;
        if kind == "text" {
            out.push(json!({"type":"text","text":part["text"].as_str().ok_or(Invalid)?}));
            continue;
        }
        if !matches!(kind, "image" | "audio" | "video") {
            return Err(Invalid);
        }
        let mut block = part.clone();
        let mut mime = part["mime_type"].as_str();
        let doc;
        let hash = if let Some(data) = part.get("data") {
            let raw = BASE64_STANDARD
                .decode(data.as_str().ok_or(Invalid)?)
                .map_err(|_| Invalid)?;
            if raw.is_empty() || mime.is_none() {
                return Err(Invalid);
            }
            if freeze {
                put(db, &raw)?
            } else {
                blake3::hash(&raw).to_string()
            }
        } else if part.get("entry_id").is_some() || part.get("vfs_path").is_some() {
            let uri = if let Some(id) = part.get("entry_id") {
                format!("mygo://{}", id.as_str().ok_or(Invalid)?)
            } else {
                field(part, "vfs_path")?.to_owned()
            };
            doc = content::query(
                db,
                Query::Read,
                &json!({"uri":uri,"revision":part["revision_id"]}),
            )?;
            if doc["kind"] != "file" {
                return Err(Invalid);
            }
            mime = mime.or(doc["mime"].as_str());
            block["source"] =
                json!({"owner_kind":"revision","owner_id":doc["revision"],"slot":"0"});
            field(&doc, "hash")?.to_owned()
        } else if let Some(id) = part.get("upload_id") {
            block["source"] = json!({"owner_kind":"temp_upload","owner_id":id,"slot":"0"});
            upload(db, id.as_str().ok_or(Invalid)?)?
        } else {
            let source = &mut block["source"];
            if source["slot"] == "" {
                source["slot"] = json!("0")
            }
            let owner = field(source, "owner_id")?;
            let hash = match field(source, "owner_kind")? {
                "revision" => db
                    .query_row(
                        "select blob_hash from file_revisions where id=?",
                        [owner],
                        |r| r.get(0),
                    )
                    .optional()?
                    .ok_or(Missing)?,
                "temp_upload" => upload(db, owner)?,
                "record_part" => {
                    let body: V = db
                        .query_row("select body from records where id=?", [owner], |r| r.get(0))
                        .optional()?
                        .ok_or(Missing)?;
                    let slot = field(source, "slot")?
                        .parse::<usize>()
                        .map_err(|_| Invalid)?;
                    field(&body["parts"][slot], "hash")?.to_owned()
                }
                _ => return Err(Invalid),
            };
            if !authorized(db, source, &hash)? {
                return Err(Forbidden);
            }
            hash
        };
        if mime.is_some_and(|value| {
            !value
                .split_once('/')
                .is_some_and(|(k, t)| k == kind && !t.is_empty())
        }) || part.get("blob_hash").is_some_and(|h| h != &hash)
        {
            return Err(Invalid);
        }
        if freeze {
            retain(db, &hash, 1)?;
            block = json!({"type":"blob","kind":kind,"hash":hash,"mime_type":mime,"filename":part["filename"]});
        } else {
            block["blob_hash"] = json!(hash);
            if let Some(m) = mime {
                block["mime_type"] = json!(m)
            }
        }
        out.push(block)
    }
    Ok(out)
}
impl Ledger {
    pub async fn context_parts(&self, parts: V) -> Result<V> {
        self.run(false, move |db| {
            context_parts(db, &parts, false).map(V::Array)
        })
        .await
    }
}
pub(super) fn discard(db: &Db, id: &str) -> Result<()> {
    db.execute(
        "delete from blob_staging where kind='writing' and id=?",
        [id],
    )?;
    db.execute("delete from blobs where ready=0 and content_hash=?", [id])?;
    Ok(())
}
pub(super) fn finish(db: &Db, v: &V) -> Result<V> {
    let id = field(v, "uploadId")?;
    let hash = field(v, "hash")?;
    if db.execute("update blob_staging set kind='upload',blob_hash=?1 where id=?2 and kind='writing' and expires_at>?3",params![hash,id,now_ms()])?!=1{return Err(Missing)}
    db.execute(
        "update or ignore blobs set content_hash=?,ready=1 where content_hash=? and ready=0",
        [hash, id],
    )?;
    db.execute("delete from blobs where content_hash=? and ready=0", [id])?;
    Ok(json!({"uploadId":id,"hash":hash}))
}
pub struct Incoming {
    db: Ledger,
    id: UploadId,
    len: usize,
    pos: usize,
    hasher: blake3::Hasher,
    pending: bool,
}
pub struct Reader {
    db: Ledger,
    id: UploadId,
    row: i64,
    len: usize,
    pos: usize,
}
impl Ledger {
    pub async fn begin_upload(&self, len: usize) -> Result<Incoming> {
        if len > MAX_BLOB_BYTES {
            return Err(Limit);
        }
        let id = new::<Upload>()?;
        let incoming = Incoming {
            db: self.clone(),
            id,
            len,
            pos: 0,
            hasher: blake3::Hasher::new(),
            pending: true,
        };
        self.run(true,move|db|{
            let len=len as i64;
            let full:bool=db.query_row(
                "select count(*)>=128 or coalesce(sum(byte_len),0)+?>536870912 from blob_staging where kind!='reading'",
                [len],|r|r.get(0)
            )?;
            if full{return Err(Limit)}
            db.execute(
                "insert into blobs(content_hash,byte_len,ready,created_at,data) values(?1,?2,0,?3,zeroblob(?2))",
                params![id.as_str(),len,now_ms()]
            )?;
            db.execute(
                "insert into blob_staging(kind,id,slot,blob_hash,byte_len,principal,expires_at) values('writing',?1,0,?1,?2,'admin',?3)",
                params![id.as_str(),len,now_ms()+600000]
            )?;
            Ok(())
        }).await?;
        Ok(incoming)
    }
    pub async fn reader(&self, v: V) -> Result<Reader> {
        let id = new::<Upload>()?;
        let (row,len)=self.run(true,move|db|{
            let hash=field(&v,"hash")?;
            if !authorized(db,&v,hash)?{return Err(Forbidden)}
            let (row,len):(i64,i64)=db.query_row(
                "select rowid,byte_len from blobs where content_hash=? and ready=1",
                [hash],|r|Ok((r.get(0)?,r.get(1)?))
            ).optional()?.ok_or(Missing)?;
            if db.query_row("select count(*)>=256 from blob_staging where kind='reading'",[],|r|r.get::<_,bool>(0))?{return Err(Limit)}
            db.execute(
                "insert into blob_staging(kind,id,slot,blob_hash,byte_len,principal,expires_at) values('reading',?,0,?,?,'admin',?)",
                params![id.as_str(),hash,len,now_ms()+60000]
            )?;
            Ok((row,usize::try_from(len).map_err(|_|Storage)?))
        }).await?;
        Ok(Reader {
            db: self.clone(),
            id,
            row,
            len,
            pos: 0,
        })
    }
}
impl Drop for Incoming {
    fn drop(&mut self) {
        // Cancellation can drop a write between chunks. Published upload handles are never discarded.
        if self.pending
            && let Ok(rt) = tokio::runtime::Handle::try_current()
        {
            let db = self.db.clone();
            let id = self.id;
            rt.spawn(async move {
                let _ = db.run(true, move |db| discard(db, id.as_str())).await;
            });
        }
    }
}
impl Incoming {
    pub async fn publish(mut self, expected: &str) -> Result<()> {
        let hash = self.hasher.finalize().to_hex().to_string();
        if self.pos != self.len || hash != expected {
            return Err(Invalid);
        }
        let id = self.id;
        self.db
            .run(true, move |db| {
                finish(db, &json!({"uploadId":id,"hash":hash}))?;
                db.execute("delete from blob_staging where id=?", [id.as_str()])?;
                Ok(())
            })
            .await?;
        self.pending = false;
        Ok(())
    }
    pub async fn write(mut self, mut args: V) -> Result<V> {
        if self.pos != self.len || !args.is_object() {
            return Err(Invalid);
        }
        let id = self.id;
        let hash = self.hasher.finalize().to_hex().to_string();
        let semantics = self.db.1;
        let result = self
            .db
            .run(true, move |db| {
                finish(db, &json!({"uploadId":id,"hash":hash}))?;
                args["uploadId"] = json!(id);
                let out = content::write(db, &args, None, semantics)?;
                db.execute("delete from blob_staging where id=?", [id.as_str()])?;
                Ok(out)
            })
            .await;
        if result.is_err() {
            self.db
                .run(true, move |db| discard(db, id.as_str()))
                .await?;
        }
        self.pending = false;
        result
    }
    pub async fn push(&mut self, data: Vec<u8>) -> Result<()> {
        let pos = self.pos;
        let id = self.id;
        let len = data.len();
        if pos + len > self.len || len > 65536 {
            return Err(Limit);
        }
        self.hasher.update(&data);
        self.db
            .run(true, move |db| {
                let row = db.query_row(
                    "select rowid from blobs where content_hash=? and ready=0",
                    [id.as_str()],
                    |r| r.get(0),
                )?;
                db.blob_open("main", "blobs", "data", row, false)?
                    .write_at(&data, pos)?;
                Ok(())
            })
            .await?;
        self.pos += len;
        Ok(())
    }
    pub async fn finish(mut self, key: String) -> Result<V> {
        if self.pos != self.len {
            return Err(Invalid);
        }
        let hash = self.hasher.finalize().to_hex().to_string();
        let (receipt, _) = self
            .db
            .commit(
                Command::Upload,
                json!({"uploadId":self.id,"hash":hash}),
                key,
                None,
                V::Null,
            )
            .await?;
        self.pending = false;
        Ok(receipt)
    }
}
impl Reader {
    pub async fn next_chunk(&mut self) -> Result<Option<Vec<u8>>> {
        let (row, id, pos) = (self.row, self.id, self.pos);
        if pos == self.len {
            self.db
                .run(true, move |db| {
                    db.execute("delete from blob_staging where id=?", [id.as_str()])?;
                    Ok(())
                })
                .await?;
            return Ok(None);
        }
        let n = (self.len - pos).min(65536);
        let chunk = self
            .db
            .run(false, move |db| {
                if !db.query_row(
                    "select exists(select 1 from blob_staging where id=? and expires_at>?)",
                    params![id.as_str(), now_ms()],
                    |r| r.get::<_, bool>(0),
                )? {
                    return Err(Missing);
                }
                let mut buf = vec![0; n];
                db.blob_open("main", "blobs", "data", row, true)?
                    .read_at_exact(&mut buf, pos)?;
                Ok(buf)
            })
            .await?;
        self.pos += n;
        Ok(Some(chunk))
    }
}
