use super::*;
use mygo_foundation::{EntryClockGroup, MygoUri, ObjectRef};

pub(super) fn root(db: &Db) -> Result<EntryId> {
    db.query_row("select id from entries where parent_id is null", [], |r| {
        r.get::<_, String>(0)
    })?
    .parse()
    .map_err(|_| Storage)
}
pub(super) fn child(db: &Db, parent: EntryId, name: &str) -> Result<Option<EntryId>> {
    let ids = many(
        db,
        "select id from entries where parent_id=? and name=? and deleted=0 limit 2",
        [parent.as_str(), name],
    )?;
    match ids.as_slice() {
        [] => Ok(None),
        [id] => Ok(Some(id.parse().map_err(|_| Storage)?)),
        _ => Err(Conflict),
    }
}
pub(super) fn info(db: &Db, id: EntryId) -> Result<V> {
    db.query_row("select json_object('entryId',id,'parent',parent_id,'name',name,'kind',kind,'extType',ext_type,'meta',json(meta),'clocks',json(field_clocks)) from entries where id=? and deleted=0",[id.as_str()],|r|r.get(0)).optional()?.ok_or(Missing)
}
impl Ledger {
    pub async fn mount(&self, path: String) -> Result<Option<V>> {
        if !path.starts_with('/') || path == "/" {
            return Ok(None);
        }
        self.run(false,move|db|{
 validate(&path)?;
 let mut parent=root(db)?;
 let mut parts=path[1..].split('/');
 while let Some(name)=parts.next(){
 let Some(id)=child(db,parent,name)? else{return Ok(None)};
 let entry=info(db,id)?;
 if entry["extType"]=="mygo/mount"{
 return Ok(Some(json!({"id":id,"node":entry["meta"]["node"],"relative":parts.collect::<Vec<_>>().join("/")})))
 }
 parent=id;
 }
 Ok(None)
 }).await
    }
}
fn validate(path: &str) -> Result<()> {
    if !path.starts_with('/')
        || path.len() > 4096
        || path.contains(['\0', '\\'])
        || path != "/"
            && (path[1..].split('/').count() > 128
                || path[1..]
                    .split('/')
                    .any(|s| matches!(s, "" | "." | "..") || s.len() > 255))
    {
        return Err(Invalid);
    }
    Ok(())
}
pub(super) fn locate(db: &Db, path: &str) -> Result<EntryId> {
    match path.parse::<MygoUri>().map_err(|_| Invalid)?.object() {
        ObjectRef::Entry {
            entry_id,
            record_id: None,
        } => {
            info(db, *entry_id)?;
            Ok(*entry_id)
        }
        ObjectRef::Vfs(_) => {
            validate(path)?;
            let mut id = root(db)?;
            for name in path.split('/').filter(|s| !s.is_empty()) {
                id = child(db, id, name)?.ok_or(Missing)?;
            }
            Ok(id)
        }
        _ => Err(Invalid),
    }
}
pub(super) fn clock(db: &Db) -> Result<V> {
    Ok(db.query_row("update local_node set hlc_high_water=max(hlc_high_water+1,?1) returning json_array(hlc_high_water,node_id)",[now_ms()],|r|r.get(0))?)
}
pub(super) fn insert(
    db: &Db,
    id: EntryId,
    parent: Option<EntryId>,
    name: &str,
    kind: &str,
    ext: Option<&str>,
) -> Result<()> {
    let clocks = json!({"placement":clock(db)?,"config":null,"default_canvas":null,"pause":null,"subscriptions":null});
    db.execute("insert into entries(id,parent_id,name,kind,ext_type,meta,field_clocks) values(?,?,?,?,?,'{}',?)",params![id.as_str(),parent.as_ref().map(Id::as_str),name,kind,ext,clocks])?;
    sync::touch(db, "entries", id.as_str())
}
pub(super) fn patch(db: &Db, id: EntryId, group: &str, value: &V) -> Result<()> {
    let _: EntryClockGroup = serde_json::from_value(json!(group)).map_err(|_| Invalid)?;
    db.execute("update entries set meta=json_set(meta,?1,json(?2)),field_clocks=json_set(field_clocks,?1,json(?3)) where id=?4",params![format!("$.{group}"),value.to_string(),clock(db)?,id.as_str()])?;
    sync::touch(db, "entries", id.as_str())
}
pub(super) fn slot(
    db: &Db,
    parent: EntryId,
    name: &str,
) -> Result<Option<(EntryId, &'static str, Option<&'static str>)>> {
    let p = info(db, parent)?;
    if name == ".mygo" && parent != root(db)?.reserved("annotations") {
        if space::inside_meta(db, parent)? {
            return Err(Invalid);
        }
        return Ok(Some((parent.reserved("meta"), "dir", None)));
    }
    let root = root(db)?;
    if name == "annotations" && parent == root.reserved("meta") {
        return Ok(Some((root.reserved("annotations"), "dir", None)));
    }
    if name == "default.canvas" && p["name"] == ".mygo" {
        let owner = field(&p, "parent")?
            .parse::<EntryId>()
            .map_err(|_| Storage)?;
        return Ok(Some((
            owner.reserved("default.canvas"),
            "file",
            Some("mygo/canvas"),
        )));
    }
    if parent == root.reserved("annotations") {
        let owner = name
            .strip_suffix(".annotations")
            .ok_or(Invalid)?
            .parse::<EntryId>()
            .map_err(|_| Invalid)?;
        space::annotatable(db, &info(db, owner)?)?;
        return Ok(Some((
            owner.reserved("sidecar"),
            "file",
            Some("mygo/annotations"),
        )));
    }
    if p["name"] == ".mygo" && name == "extensions" && parent != root.reserved("meta") {
        return Err(Invalid);
    }
    Ok(None)
}
fn destination<'a>(db: &Db, path: &'a str, creating: Option<&str>) -> Result<(EntryId, &'a str)> {
    validate(path)?;
    let (dir, name) = path.rsplit_once('/').ok_or(Invalid)?;
    if name.is_empty() {
        return Err(Invalid);
    }
    let parent = if dir.is_empty() {
        root(db)?
    } else {
        locate(db, dir)?
    };
    let p = info(db, parent)?;
    if p["kind"] != "dir" || p["extType"] == "mygo/mount" {
        return Err(Invalid);
    }
    if space::container(&p, name) && creating != Some("dir") {
        return Err(if creating.is_some() {
            Invalid
        } else {
            Forbidden
        });
    }
    Ok((parent, name))
}
pub(super) fn create(db: &Db, path: &str, kind: &str) -> Result<EntryId> {
    validate(path)?;
    if kind == "stream"
        && let Some((container, name)) = path.rsplit_once('/')
        && name.ends_with(".branch")
        && let Some(meta) = container.strip_suffix("/branch")
        && meta.ends_with("/.mygo")
    {
        for dir in [meta, container] {
            if matches!(locate(db, dir), Err(Missing)) {
                create(db, dir, "dir")?;
            }
        }
    }
    if let Some((dir, "default.canvas")) = path.rsplit_once('/')
        && dir.ends_with("/.mygo")
        && matches!(locate(db, dir), Err(Missing))
    {
        create(db, dir, "dir")?;
    }
    if path.starts_with("/.mygo/annotations/") {
        for dir in ["/.mygo", "/.mygo/annotations"] {
            if matches!(locate(db, dir), Err(Missing)) {
                create(db, dir, "dir")?;
            }
        }
    }
    let (parent, name) = destination(db, path, Some(kind))?;
    if child(db, parent, name)?.is_some() {
        return Err(Conflict);
    }
    let (id, ext) = if let Some((id, expected, ext)) = slot(db, parent, name)? {
        if kind != expected {
            return Err(Invalid);
        }
        (id, ext)
    } else {
        (new()?, None)
    };
    insert(db, id, Some(parent), name, kind, ext)?;
    Ok(id)
}
pub(super) fn heads(db: &Db, id: EntryId) -> Result<Vec<String>> {
    many(
        db,
        "select revision_id from file_heads where entry_id=?",
        [id.as_str()],
    )
}
fn check_base(db: &Db, id: EntryId, v: &V) -> Result<()> {
    let h = heads(db, id)?;
    if h.len() != 1 || v.get("baseRevision").ok_or(Invalid)? != &h[0] {
        return Err(Conflict);
    }
    Ok(())
}
pub(super) fn file_text(db: &Db, id: EntryId, rev: &str) -> Result<String> {
    let data:Vec<u8>=db.query_row("select data from file_revisions join blobs on content_hash=blob_hash where entry_id=? and id=? and ready=1 and blobs.byte_len<=262144",[id.as_str(),rev],|r|r.get(0)).optional()?.ok_or(Invalid)?;
    String::from_utf8(data).map_err(|_| Invalid)
}
pub(super) fn revision(
    db: &Db,
    id: EntryId,
    parents: &[String],
    hash: &str,
    mime: &str,
) -> Result<String> {
    let rev = new::<Revision>()?;
    media::retain(db, hash, 1)?;
    db.execute("insert into file_revisions select ?1,?2,?3,content_hash,byte_len,?4,node_id,?5 from blobs,local_node where content_hash=?6",params![rev.as_str(),id.as_str(),json!(parents),mime,now_ms(),hash])?;
    for parent in parents {
        db.execute("delete from file_heads where revision_id=?", [parent])?;
    }
    db.execute(
        "insert into file_heads values(?,?)",
        [id.as_str(), rev.as_str()],
    )?;
    sync::touch(db, "file_revisions", rev.as_str())?;
    Ok(rev.to_string())
}
pub(super) fn merge_input(db: &Db, path: &str, base: &str) -> Result<(String, String, String)> {
    let id = locate(db, path)?;
    if matches!(
        info(db, id)?["extType"].as_str(),
        Some("mygo/canvas" | "mygo/annotations")
    ) {
        return Err(Invalid);
    }
    let h = heads(db, id)?;
    let [head] = h.as_slice() else {
        return Err(Conflict);
    };
    Ok((
        head.clone(),
        file_text(db, id, base)?,
        file_text(db, id, head)?,
    ))
}

pub(super) fn write(
    db: &Db,
    v: &V,
    merge: Option<Result<(String, String)>>,
    s: Semantics,
) -> Result<V> {
    let path = field(v, "uri")?;
    if let Some(kind) = v.get("kind")
        && kind != "file"
        && kind != "stream"
    {
        return Err(Invalid);
    }
    let base = v.get("baseRevision").ok_or(Invalid)?;
    let ext = space::ext(v)?;
    if v["kind"] == "stream" {
        if !base.is_null() {
            return Err(Conflict);
        }
        let id = create(db, path, "stream")?;
        if ext == Some("mygo/branch") {
            branch::init(db, id, &v["config"])?
        } else {
            space::declare(db, id, v)?
        }
        return Ok(json!({"entryId":id,"head":null}));
    }
    let id = match locate(db, path) {
        Ok(id) if info(db, id)?["kind"] == "file" => id,
        Ok(_) => return Err(Conflict),
        Err(Missing) if base.is_null() => {
            let id = create(db, path, "file")?;
            space::declare(db, id, v)?;
            id
        }
        Err(e) => return Err(e),
    };
    let entry = info(db, id)?;
    if ext.is_some_and(|x| entry["extType"] != x) {
        return Err(Invalid);
    }
    let mut parents = heads(db, id)?;
    if matches!(
        entry["extType"].as_str(),
        Some("mygo/canvas" | "mygo/annotations" | "mygo/mcp")
    ) {
        let text = if let Some(text) = v["text"].as_str() {
            text.to_owned()
        } else {
            let hash = media::upload(db, field(v, "uploadId")?)?;
            let bytes: Vec<u8> = db
                .query_row(
                    "select data from blobs where content_hash=? and byte_len<=262144 and ready=1",
                    [hash],
                    |r| r.get(0),
                )
                .optional()?
                .ok_or(Limit)?;
            String::from_utf8(bytes).map_err(|_| Invalid)?
        };
        if entry["extType"] == "mygo/annotations" {
            structured::validate_anchors(db, id, &entry, base, &text, s)?;
        }
        return structured::save(db, id, field(&entry, "extType")?, v, &text);
    }
    let mime = v["mime"].as_str().unwrap_or(if path.ends_with(".md") {
        "text/markdown"
    } else {
        "text/plain"
    });
    let merge = merge.transpose()?;
    let merging = merge.is_some();
    if !parents.is_empty() && !merging {
        check_base(db, id, v)?;
    }
    let hash = match (v["text"].as_str(), v["uploadId"].as_str()) {
        (Some(text), None) if merging => {
            let base = field(v, "baseRevision")?;
            let [head] = parents.as_slice() else {
                return Err(Conflict);
            };
            let (observed, merged) = merge.ok_or(Invalid)?;
            if head != &observed {
                return Err(Conflict);
            }
            if head != base {
                let draft = media::put(db, text.as_bytes())?;
                parents.push(revision(db, id, &[base.to_owned()], &draft, mime)?);
            }
            media::put(db, merged.as_bytes())?
        }
        (Some(text), None) => media::put(db, text.as_bytes())?,
        (None, Some(upload)) if !merging => media::upload(db, upload)?,
        _ => return Err(Invalid),
    };
    let rev = revision(db, id, &parents, &hash, mime)?;
    Ok(json!({"entryId":id,"revision":rev,"hash":hash}))
}
fn retire(db: &Db, id: EntryId) -> Result<()> {
    if let Some(meta) = child(db, id, ".mygo")? {
        if let Some(canvas) = child(db, meta, "default.canvas")? {
            retire(db, canvas)?;
        }
        retire(db, meta)?;
    }
    if db.query_row("select exists(select 1 from entries where parent_id=?1 and deleted=0) or exists(select 1 from local_jobs where branch_id=?1) or exists(select 1 from inbox where branch_id=?1 and withdrawn=0)",[id.as_str()],|r|r.get::<_,bool>(0))?{return Err(Conflict)}
    let side = id.reserved("sidecar");
    if db.query_row(
        "select exists(select 1 from entries where id=? and deleted=0)",
        [side.as_str()],
        |r| r.get::<_, bool>(0),
    )? {
        retire(db, side)?;
    }
    stream::remove(db, id)?;
    db.execute(
        "delete from driver_sessions where branch_id=?",
        [id.as_str()],
    )?;
    patch(db, id, "placement", &info(db, id)?["meta"]["placement"])?;
    db.execute(
        "update entries set deleted=1,deleted_ts=? where id=?",
        params![now_ms(), id.as_str()],
    )?;
    sync::touch(db, "entries", id.as_str())
}
pub(super) fn change(db: &Db, op: Command, v: &V) -> Result<V> {
    let path = field(v, "uri")?;
    if matches!(op, Command::Mkdir) {
        let id = create(db, path, "dir")?;
        space::declare(db, id, v)?;
        return Ok(json!({"entryId":id}));
    }
    let id = locate(db, path)?;
    let entry = info(db, id)?;
    if (v.get("baseRevision").is_some() && entry["kind"] != "file")
        || (v.get("expectedHead").is_some() && entry["kind"] != "stream")
    {
        return Err(Conflict);
    }
    let parent = field(&entry, "parent")?.parse().map_err(|_| Invalid)?;
    if slot(db, parent, field(&entry, "name")?)?.is_some() {
        return Err(Forbidden);
    }
    if entry["kind"] == "file" {
        check_base(db, id, v)?;
    }
    if entry["kind"] == "stream" {
        stream::expected(db, id, v)?;
    }
    match op {
        Command::Move => {
            let (p, name) = destination(db, field(v, "to")?, None)?;
            if child(db, p, name)?.is_some() || slot(db, p, name)?.is_some() {
                return Err(Conflict);
            }
            if db.query_row("with recursive ancestors(id) as (select ?1 union select parent_id from entries join ancestors a on entries.id=a.id) select exists(select 1 from ancestors where id=?2)",[p.as_str(),id.as_str()],|r|r.get::<_,bool>(0))?{return Err(Conflict)}
            let branch = entry["extType"] == "mygo/branch";
            if entry["kind"]=="dir" && space::inside_meta(db,p)? && db.query_row(
                "with recursive dirs(id) as (select ? union all select e.id from entries e join dirs d on e.parent_id=d.id where e.kind='dir' and e.deleted=0) select exists(select 1 from dirs join entries using(id) where name='.mygo')",
                [id.as_str()],|r| r.get::<_,bool>(0))?{return Err(Forbidden)}
            let old = if branch {
                Some(branch::space(db, id)?)
            } else {
                None
            };
            if space::structural(db, &entry)?
                || (name == "default.canvas" && space::inside_meta(db, p)?)
            {
                return Err(Forbidden);
            }
            db.execute(
                "update entries set parent_id=?,name=? where id=?",
                [p.as_str(), name, id.as_str()],
            )?;
            patch(db, id, "placement", &entry["meta"]["placement"])?;
            if let Some(old) = old {
                let binding = if old == branch::space(db, id)? {
                    branch::binding(&entry)
                } else {
                    V::Null
                };
                branch::bind(db, id, &binding)?;
            }
        }
        Command::Copy => {
            if entry["kind"] != "file" {
                return Err(Invalid);
            }
            let to = field(v, "to")?;
            let (p, n) = destination(db, to, None)?;
            if slot(db, p, n)?.is_some() {
                return Err(Forbidden);
            }
            let copy = create(db, to, "file")?;
            space::declare(db, copy, &entry)?;
            let (hash, mime): (String, String) = db.query_row(
                "select blob_hash,mime from file_revisions where id=?",
                [field(v, "baseRevision")?],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            return Ok(json!({"entryId":copy,"revision":revision(db,copy,&[],&hash,&mime)?}));
        }
        Command::Delete => retire(db, id)?,
        _ => return Err(Invalid),
    }
    Ok(json!({"entryId":id}))
}
pub(super) fn query(db: &Db, op: Query, v: &V) -> Result<V> {
    use Query::*;
    match op {
        Status => return Ok(json!({"status":"ok","root":root(db)?})),
        Snapshots => {
            return rows(
                db,
                "select json_object('id',id,'root',root_entry_id,'label',label,'hash',manifest_hash) from snapshots limit 4097",
                [],
            );
        }
        _ => (),
    }
    let id = if let Some(id) = v["id"].as_str() {
        id.parse().map_err(|_| Invalid)?
    } else {
        locate(db, field(v, "uri")?)?
    };
    let mut e = info(db, id)?;
    match op {
        List | Glob => {
            if e["kind"] != "dir" {
                return Err(Invalid);
            }
            let pat = if matches!(op, Glob) {
                field(v, "pattern")?
            } else {
                "*"
            };
            rows(
                db,
                "select json_object('entryId',id,'name',name,'kind',kind,'extType',ext_type) from entries where parent_id=? and deleted=0 and name glob ? order by name limit 4097",
                [id.as_str(), pat],
            )
        }
        Revisions => rows(
            db,
            "select json_object('revision',id,'parents',json(parents),'hash',blob_hash,'length',byte_len,'mime',mime) from file_revisions where entry_id=? order by rowid desc limit 4097",
            [id.as_str()],
        ),
        Records | Inbox => stream::read(db, id, op, v),
        Entry | Stat | Read => {
            if e["kind"] == "dir" {
                e["structural"] = json!(space::structural(db, &e)?);
            }
            if e["kind"] == "file" {
                let h = heads(db, id)?;
                if matches!(op, Read) {
                    let rev = v["revision"]
                        .as_str()
                        .or_else(|| {
                            if h.len() == 1 {
                                Some(h[0].as_str())
                            } else {
                                None
                            }
                        })
                        .ok_or(Conflict)?;
                    let (hash,len,mime):(String,i64,String)=db.query_row("select blob_hash,byte_len,mime from file_revisions where entry_id=? and id=?",[id.as_str(),rev],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?.ok_or(Missing)?;
                    e["revision"] = json!(rev);
                    e["hash"] = json!(hash);
                    e["mime"] = json!(mime);
                    e["length"] = json!(len);
                    if len <= 262144
                        && let Ok(s) = file_text(db, id, rev)
                    {
                        e["text"] = json!(s);
                    }
                }
                e["heads"] = json!(h);
            } else if e["kind"] == "stream" {
                e["heads"] = json!(stream::heads(db, id)?);
            }
            Ok(e)
        }
        _ => Err(Invalid),
    }
}
