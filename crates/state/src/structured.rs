use super::*;
use content::{file_text, heads, info, locate, query, revision};

const CANVAS: &str = "mygo/canvas";
const NOTES: &str = "mygo/annotations";
fn parse(ext: &str, text: &str) -> Result<V> {
    if text.len() > 262144 {
        return Err(Limit);
    }
    let mut v: V = serde_json::from_str(text).map_err(|_| Invalid)?;
    if !v.is_object() {
        return Err(Invalid);
    }
    match ext {
        CANVAS => {
            if v == json!({}) {
                v = json!({"placements":{},"links":{}})
            }
            let cards = v["placements"].as_object().ok_or(Invalid)?;
            if v.as_object().ok_or(Invalid)?.len() != 2 || cards.len() > 1024 {
                return Err(Invalid);
            }
            for (id, p) in cards {
                id.parse::<PlacementId>().map_err(|_| Invalid)?;
                field(p, "target")?
                    .parse::<EntryId>()
                    .map_err(|_| Invalid)?;
                for k in ["x", "y", "w", "h"] {
                    let n = p[k].as_f64().ok_or(Invalid)?;
                    if n.abs() > 1e8 || (matches!(k, "w" | "h") && n <= 0.) {
                        return Err(Invalid);
                    }
                }
            }
            for (id, l) in v["links"].as_object().ok_or(Invalid)? {
                id.parse::<LinkId>().map_err(|_| Invalid)?;
                if l.get("label").is_some_and(|v| !v.is_string()) {
                    return Err(Invalid);
                }
                for k in ["from", "to"] {
                    if !cards.contains_key(field(l, k)?) {
                        return Err(Invalid);
                    }
                }
            }
        }
        NOTES => {
            let notes = v.as_object().ok_or(Invalid)?;
            if notes.len() > 512 {
                return Err(Limit);
            }
            for (id, c) in notes {
                id.parse::<CommentId>().map_err(|_| Invalid)?;
                if c["id"] != *id
                    || field(c, "body")?.len() > 16384
                    || !matches!(field(c, "status")?, "open" | "resolved")
                {
                    return Err(Invalid);
                }
            }
        }
        _ => {}
    }
    Ok(v)
}
fn combine(base: &V, current: &V, proposed: &V) -> Result<V> {
    let mut out = current.as_object().ok_or(Invalid)?.clone();
    for k in base
        .as_object()
        .ok_or(Invalid)?
        .keys()
        .chain(proposed.as_object().ok_or(Invalid)?.keys())
    {
        let (a, b, c) = (base.get(k), current.get(k), proposed.get(k));
        if a == c || b == c {
            continue;
        }
        if a != b {
            if let (Some(x), Some(y), Some(z)) = (a, b, c)
                && x.is_object()
                && y.is_object()
                && z.is_object()
            {
                out.insert(k.clone(), combine(x, y, z)?);
                continue;
            }
            return Err(Conflict);
        }
        if let Some(value) = c {
            out.insert(k.clone(), value.clone());
        } else {
            out.remove(k);
        }
    }
    Ok(V::Object(out))
}
pub(super) fn reconcile(db: &Db, id: EntryId) -> Result<()> {
    let Ok(e) = info(db, id) else { return Ok(()) };
    let Some(ext @ (CANVAS | NOTES)) = e["extType"].as_str() else {
        return Ok(());
    };
    let mut h = heads(db, id)?;
    h.sort();
    let [a, b] = h.as_slice() else { return Ok(()) };
    // Use the nearest shared revision, not just the two immediate parents.
    let ancestors = |start: &str| -> Result<Option<std::collections::BTreeMap<String, usize>>> {
        let mut depths = std::collections::BTreeMap::new();
        let mut queue = std::collections::VecDeque::from([(start.to_owned(), 0)]);
        let mut stmt =
            db.prepare("select parents from file_revisions where id=? and entry_id=?")?;
        while let Some((rev, d)) = queue.pop_front() {
            if depths.contains_key(&rev) {
                continue;
            }
            if depths.len() >= 16384 {
                return Ok(None);
            }
            let Some(parents) = stmt
                .query_row(params![rev, id.as_str()], |r| r.get::<_, String>(0))
                .optional()?
            else {
                return Ok(None);
            };
            depths.insert(rev, d);
            for parent in serde_json::from_str::<Vec<String>>(&parents).map_err(|_| Storage)? {
                queue.push_back((parent, d + 1));
            }
        }
        Ok(Some(depths))
    };
    let (Some(left), Some(right)) = (ancestors(a)?, ancestors(b)?) else {
        return Ok(());
    };
    let common = left
        .iter()
        .filter_map(|(r, d)| right.get(r).map(|other| (d.max(other), d + other, r)))
        .min();
    let load = |r: &str| parse(ext, &file_text(db, id, r)?);
    let base = match common {
        Some((_, _, r)) => load(r)?,
        None if id.is_reserved() => parse(ext, "{}")?,
        _ => return Ok(()),
    };
    let Ok(data) = merge(ext, &base, &load(a)?, &load(b)?) else {
        return Ok(());
    };
    let data = parse(ext, &data.to_string())?.to_string();
    let hash = media::put(db, data.as_bytes())?;
    // Both peers may independently produce the same merge.
    let digest = blake3::hash(format!("merge:{id}:{a}:{b}:{hash}").as_bytes());
    let rev = RevisionId::from_bytes(*digest.as_bytes().first_chunk().ok_or(Storage)?);
    db.execute("insert into file_revisions select ?,?,?,?,?,'application/json',min(author),max(ts) from file_revisions where id in (?,?)",params![rev.as_str(),id.as_str(),json!(h),hash,data.len() as i64,a,b])?;
    media::retain(db, &hash, 1)?;
    db.execute("delete from file_heads where entry_id=?", [id.as_str()])?;
    db.execute(
        "insert into file_heads values(?,?)",
        [id.as_str(), rev.as_str()],
    )?;
    sync::touch(db, "file_revisions", rev.as_str())
}
fn merge(ext: &str, base: &V, current: &V, proposed: &V) -> Result<V> {
    if ext == NOTES {
        return combine(base, current, proposed);
    }
    let mut out = json!({});
    for k in ["placements", "links"] {
        out[k] = combine(&base[k], &current[k], &proposed[k])?;
    }
    parse(ext, &out.to_string()).map_err(|_| Conflict)
}
pub(super) fn save(db: &Db, id: EntryId, ext: &str, v: &V, text: &str) -> Result<V> {
    let value = parse(ext, text)?;
    let base = v.get("baseRevision").ok_or(Invalid)?;
    let mut parents = heads(db, id)?;
    let mut hash = media::put(db, text.as_bytes())?;
    let mime = "application/json";
    match parents.as_slice() {
        [] if base.is_null() => {}
        [h] if base == h => {}
        [h] if ext != "mygo/mcp" && v["merge"] == true => {
            let ancestor = if base.is_null() {
                parse(ext, "{}")?
            } else {
                parse(ext, &file_text(db, id, base.as_str().ok_or(Invalid)?)?)?
            };
            let current = parse(ext, &file_text(db, id, h)?)?;
            let draft = revision(
                db,
                id,
                &base
                    .as_str()
                    .map(String::from)
                    .into_iter()
                    .collect::<Vec<_>>(),
                &hash,
                mime,
            )?;
            match merge(ext, &ancestor, &current, &value) {
                Ok(merged) => {
                    let data = merged.to_string();
                    parse(ext, &data)?;
                    hash = media::put(db, data.as_bytes())?;
                    parents.push(draft)
                }
                Err(Conflict) => {
                    return Ok(
                        json!({"entryId":id,"revision":draft,"conflict":true,"heads":heads(db,id)?}),
                    );
                }
                Err(e) => return Err(e),
            }
        }
        _ if parents.len() > 1
            && base.as_array().is_some_and(|a| {
                a.len() == parents.len() && parents.iter().all(|h| a.iter().any(|r| r == h))
            }) => {}
        _ => return Err(Conflict),
    }
    let rev = revision(db, id, &parents, &hash, mime)?;
    Ok(json!({"entryId":id,"revision":rev,"hash":hash}))
}
fn read(db: &Db, id: EntryId) -> Result<V> {
    query(db, Query::Read, &json!({"id":id}))
}
fn sidecar(id: EntryId) -> String {
    format!("/.mygo/annotations/{id}.annotations")
}
fn source(db: &Db, id: EntryId, e: &V, v: &V) -> Result<V> {
    space::annotatable(db, e)?;
    let source = read(db, id)?;
    if let Some(rev) = v.get("targetRevision")
        && *rev != source["revision"]
    {
        return Err(Conflict);
    }
    Ok(source)
}
// One walk for all message anchors, even when the branch has several active heads.
fn active_records<'a>(
    db: &Db,
    id: EntryId,
    source: &mut V,
    items: impl Iterator<Item = &'a V>,
) -> Result<()> {
    let records: Vec<_> = items
        .map(|c| &c["anchor"])
        .filter(|a| a["kind"] == "record_id")
        .filter_map(|a| a["record_id"].as_str())
        .collect();
    if !records.is_empty() && source["extType"] == "mygo/branch" {
        source["activeRecords"] = db.query_row(
            "with recursive chain(id) as (
            select record_id from stream_heads where stream_id=? and removed=0
            union select parent from chain join records using(id) where parent is not null)
            select json_group_object(id,1) from chain join records using(id)
            where kind in ('user','assistant') and id in (select value from json_each(?))",
            params![id.as_str(), json!(records)],
            |r| r.get(0),
        )?;
    }
    Ok(())
}
pub(super) fn validate_anchors(
    db: &Db,
    file: EntryId,
    entry: &V,
    base: &V,
    text: &str,
    s: Semantics,
) -> Result<()> {
    let mut changed = parse(NOTES, text)?;
    let notes = changed.as_object_mut().ok_or(Invalid)?;
    let revisions = if let Some(array) = base.as_array() {
        let current = heads(db, file)?;
        if array.len() != current.len() || !current.iter().all(|r| array.iter().any(|x| x == r)) {
            return Err(Conflict);
        }
        array.as_slice()
    } else {
        std::slice::from_ref(base)
    };
    // Reusing an anchor from either parent must not rebind it to today's target.
    for rev in revisions {
        let old = load(db, file, NOTES, rev)?;
        notes.retain(|id, c| {
            old.get(id)
                .is_none_or(|p| p["anchor"] != c["anchor"] || p["revision"] != c["revision"])
        });
    }
    if notes.is_empty() {
        return Ok(());
    }
    let owner = field(entry, "name")?
        .strip_suffix(".annotations")
        .ok_or(Invalid)?
        .parse()
        .map_err(|_| Invalid)?;
    let mut target = source(db, owner, &info(db, owner)?, &V::Null)?;
    active_records(db, owner, &mut target, notes.values())?;
    for c in notes.values() {
        (s.anchor)(
            &target,
            &json!({"anchor":c["anchor"],"targetRevision":c["revision"]}),
        )?;
    }
    Ok(())
}
fn load(db: &Db, id: EntryId, ext: &str, rev: &V) -> Result<V> {
    if rev.is_null() {
        parse(ext, "{}")
    } else {
        parse(ext, &file_text(db, id, rev.as_str().ok_or(Invalid)?)?)
    }
}
fn single(db: &Db, id: EntryId) -> Result<V> {
    match heads(db, id)?.as_slice() {
        [] => Ok(V::Null),
        [h] => Ok(json!(h)),
        _ => Err(Conflict),
    }
}
pub(super) fn action(db: &Db, id: EntryId, e: &V, v: &V, s: Semantics) -> Result<V> {
    let action = field(v, "action")?;
    let notes = action.starts_with("annotations.");
    let (file, ext, source) = if notes {
        let mut source = source(db, id, e, v)?;
        let file = id.reserved("sidecar");
        if action == "annotations.list" {
            let rev = single(db, file)?;
            let mut data = load(db, file, NOTES, &rev)?;
            active_records(
                db,
                id,
                &mut source,
                data.as_object().ok_or(Invalid)?.values(),
            )?;
            let items = (s.edit)(&mut data, &source, v)?;
            return Ok(json!({"entryId":id,"revision":rev,"comments":items}));
        }
        if action == "annotations.add" && matches!(info(db, file), Err(Missing)) {
            content::create(db, &sidecar(id), "file")?;
        }
        info(db, file)?;
        active_records(db, id, &mut source, std::iter::once(v))?;
        (file, NOTES, source)
    } else {
        let file = if e["kind"] == "dir"
            && e["extType"] != "mygo/mount"
            && action == "place"
            && !space::inside_meta(db, id)?
        {
            let meta = id.reserved("meta");
            if matches!(info(db, meta), Err(Missing)) {
                content::insert(db, meta, Some(id), ".mygo", "dir", None)?;
            }
            let file = id.reserved("default.canvas");
            if matches!(info(db, file), Err(Missing)) {
                content::insert(db, file, Some(meta), "default.canvas", "file", Some(CANVAS))?;
            }
            file
        } else if e["extType"] == CANVAS {
            id
        } else {
            return Err(Invalid);
        };
        let source = if action == "place" {
            let raw = field(v, "target")?;
            let target = match raw.parse::<EntryId>() {
                Ok(t) => t,
                Err(_) => locate(db, raw)?,
            };
            info(db, target)?
        } else {
            V::Null
        };
        (file, CANVAS, source)
    };
    let base = if let Some(b) = v.get("baseRevision") {
        b.clone()
    } else if notes {
        return Err(Invalid);
    } else {
        single(db, file)?
    };
    let mut data = load(db, file, ext, &base)?;
    let result = (s.edit)(&mut data, &source, v)?;
    let mut out = save(
        db,
        file,
        ext,
        &json!({"baseRevision":base,"merge":true}),
        &data.to_string(),
    )?;
    out.as_object_mut()
        .ok_or(Storage)?
        .extend(result.as_object().ok_or(Storage)?.clone());
    Ok(out)
}
pub(super) fn reference(db: &Db, uri: &str, cid: &str, s: Semantics) -> Result<(V, V)> {
    let id = locate(db, uri)?;
    let e = info(db, id)?;
    let list = action(db, id, &e, &json!({"action":"annotations.list"}), s)?;
    let item = list["comments"]
        .as_array()
        .ok_or(Storage)?
        .iter()
        .find(|c| c["id"] == cid)
        .ok_or(Missing)?;
    let text = json!({"entryId":id,"name":e["name"],"annotation":item}).to_string();
    if text.len() > 262144 {
        return Err(Limit);
    }
    Ok((
        json!([{"type":"text","text":text}]),
        list["revision"].clone(),
    ))
}
impl Ledger {
    pub async fn annotations(&self, id: EntryId) -> Result<V> {
        let s = self.1;
        self.run(false, move |db| {
            action(
                db,
                id,
                &info(db, id)?,
                &json!({"action":"annotations.list"}),
                s,
            )
        })
        .await
    }
}
