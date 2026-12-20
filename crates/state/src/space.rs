use super::*;
use content::{child, info, query, root};

pub(super) fn inside_meta(db: &Db, mut id: EntryId) -> Result<bool> {
    for _ in 0..130 {
        let e = info(db, id)?;
        if e["name"] == ".mygo" {
            return Ok(true);
        }
        let Some(p) = e["parent"].as_str() else {
            return Ok(false);
        };
        id = p.parse().map_err(|_| Storage)?;
    }
    Err(Limit)
}
pub(super) fn container(parent: &V, name: &str) -> bool {
    parent["name"] == ".mygo"
        && matches!(
            name,
            "branch" | "skills" | "mcp" | "extensions" | "annotations"
        )
}
pub(super) fn structural(db: &Db, e: &V) -> Result<bool> {
    if e["kind"] != "dir" {
        return Ok(false);
    }
    if e["name"] == ".mygo" {
        return Ok(true);
    }
    let Some(parent) = e["parent"].as_str() else {
        return Ok(false);
    };
    Ok(container(
        &info(db, parent.parse().map_err(|_| Storage)?)?,
        field(e, "name")?,
    ))
}
pub(super) fn annotatable(db: &Db, e: &V) -> Result<()> {
    if e["extType"] == "mygo/annotations" || structural(db, e)? {
        return Err(Forbidden);
    }
    Ok(())
}
pub(super) fn ext(v: &V) -> Result<Option<&str>> {
    match v.get("extType").or_else(|| v.get("type")) {
        None | Some(V::Null) => Ok(None),
        Some(t) => Ok(Some(t.as_str().ok_or(Invalid)?)),
    }
}
pub(super) fn declare(db: &Db, id: EntryId, v: &V) -> Result<()> {
    let Some(ext) = ext(v)? else { return Ok(()) };
    let e = info(db, id)?;
    if !e["extType"].is_null() {
        return if e["extType"] == ext {
            Ok(())
        } else {
            Err(Invalid)
        };
    }
    if structural(db, &e)? {
        return Err(Invalid);
    }
    let mut meta = v.get("meta").cloned().unwrap_or(json!({}));
    if let Some(obj) = meta.as_object_mut() {
        obj.remove("subscriptions");
    }
    if !meta.is_object() || meta.to_string().len() > 16384 {
        return Err(Invalid);
    }
    match (ext, field(&e, "kind")?) {
        ("mygo/canvas" | "mygo/mcp", "file") | ("mygo/skill", "dir") => {}
        ("mygo/mount", "dir") => {
            meta = json!({"node":field(&meta,"node")?,"path":field(&meta,"path")?});
        }
        _ if ext.starts_with("mygo/") || !valid_type(ext) => return Err(Invalid),
        _ => {}
    }
    db.execute("update entries set ext_type=?,meta=?,field_clocks=json_set(field_clocks,'$.config',json(?)) where id=?",params![ext,meta,content::clock(db)?,id.as_str()])?;
    sync::touch(db, "entries", id.as_str())
}
pub fn valid_type(ext: &str) -> bool {
    ext.split_once('/').is_some_and(|(a, b)| {
        [a, b].iter().all(|s| {
            !s.is_empty()
                && s.len() <= 128
                && !matches!(*s, "." | "..")
                && s.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
        })
    })
}
fn read(db: &Db, id: EntryId) -> Result<V> {
    query(db, Query::Read, &json!({"id":id}))
}
fn plain_file(db: &Db, parent: EntryId, name: &str) -> Result<Option<EntryId>> {
    let Some(id) = child(db, parent, name)? else {
        return Ok(None);
    };
    let e = info(db, id)?;
    Ok((e["kind"] == "file" && e["extType"].is_null()).then_some(id))
}
pub(super) fn skill(db: &Db, id: EntryId) -> Result<V> {
    let Some(doc) = plain_file(db, id, "SKILL.md")? else {
        return Ok(V::Null);
    };
    let e = read(db, doc)?;
    if !e["text"].is_string() {
        return Err(Limit);
    }
    Ok(e)
}
fn skill_intro(db: &Db, id: EntryId) -> Result<V> {
    let Some(doc) = plain_file(db, id, "SKILL.md")? else {
        return Ok(V::Null);
    };
    let heads = content::heads(db, doc)?;
    let [head] = heads.as_slice() else {
        return Err(Conflict);
    };
    let bytes:Vec<u8>=db.query_row("select substr(data,1,8192) from file_revisions join blobs on blob_hash=content_hash where id=? and ready=1",[head],|r|r.get(0)).optional()?.ok_or(Missing)?;
    let text = String::from_utf8_lossy(&bytes);
    let mut lines = text.trim_start_matches('\u{feff}').lines();
    if lines.next() == Some("---") {
        let mut front = String::from("---\n");
        for line in lines {
            if line == "---" {
                return Ok(json!(front));
            }
            front.push_str(line);
            front.push('\n');
        }
    }
    Ok(json!(""))
}
pub(super) fn inherited(db: &Db, path: &str) -> Result<V> {
    let mut rules = vec![];
    let mut result = json!({"skills":{},"mcp":{},"space":path});
    let mut budget = 1048576usize;
    let mut dir = root(db)?;
    let mut base = String::new();
    for part in path.split('/') {
        if !part.is_empty() {
            dir = child(db, dir, part)?.ok_or(Missing)?;
            base.push('/');
            base.push_str(part);
        } else if !base.is_empty() {
            continue;
        }
        if let Some(id) = plain_file(db, dir, "AGENTS.md")? {
            let e = read(db, id)?;
            let text = e["text"].as_str().ok_or(Limit)?;
            budget = budget.checked_sub(text.len()).ok_or(Limit)?;
            rules.push(json!({"path":format!("{base}/AGENTS.md"),"text":text}))
        }
        let Some(meta) = child(db, dir, ".mygo")? else {
            continue;
        };
        for group in ["skills", "mcp"] {
            let Some(parent) = child(db, meta, group)? else {
                continue;
            };
            let entries = query(db, Query::List, &json!({"id":parent}))?;
            let mut seen = std::collections::BTreeSet::new();
            for item in entries.as_array().ok_or(Storage)? {
                let name = field(item, "name")?;
                if !seen.insert(name) {
                    return Err(Conflict);
                }
                let id = field(item, "entryId")?.parse().map_err(|_| Storage)?;
                let mut value = info(db, id)?;
                value["path"] = json!(format!("{base}/.mygo/{group}/{name}"));
                if group == "skills" && value["extType"] == "mygo/skill" {
                    value["intro"] = skill_intro(db, id)?;
                } else if group == "mcp" && value["extType"] == "mygo/mcp" {
                    let doc = read(db, id)?;
                    value["declaration"] = serde_json::from_str(doc["text"].as_str().ok_or(Limit)?)
                        .map_err(|_| Invalid)?;
                } else {
                    continue;
                }
                budget = budget.checked_sub(value.to_string().len()).ok_or(Limit)?;
                result[group][name] = value;
            }
        }
        if path == "/" {
            break;
        }
    }
    result["rules"] = json!(rules);
    Ok(result)
}
pub(super) fn manifest(db: &Db, name: &str, s: Semantics) -> Result<V> {
    if !valid_type(&format!("{name}/type")) || name == "mygo" {
        return Err(Invalid);
    }
    let uri = format!("/.mygo/extensions/{name}/manifest.json");
    let doc = query(db, Query::Read, &json!({"uri":uri}))?;
    let mut m = (s.manifest)(name, field(&doc, "text")?)?;
    m["revision"] = doc["revision"].clone();
    m["enabled"]=json!(db.query_row("select exists(select 1 from local_installations where kind='extension' and subject_id=? and enabled=1)",[name],|r|r.get::<_,bool>(0))?);
    Ok(m)
}
pub(super) fn install(db: &Db, v: &V, s: Semantics) -> Result<V> {
    let kind = field(v, "kind")?;
    let subject = field(v, "subjectId")?;
    let enabled = v["enabled"].as_bool().ok_or(Invalid)?;
    if enabled {
        match kind {
            "extension" => {
                manifest(db, subject, s)?;
            }
            "mcp" if info(db, subject.parse().map_err(|_| Invalid)?)?["extType"] == "mygo/mcp" => {}
            _ => return Err(Invalid),
        }
    }
    let config = v.get("config");
    if !matches!(kind, "extension" | "mcp")
        || config.is_some_and(|c| !c.is_object() || c.to_string().len() > 16384)
    {
        return Err(Invalid);
    }
    db.execute("insert into local_installations values(?1,?2,?3,coalesce(?4,'{}')) on conflict(kind,subject_id) do update set enabled=?3,config=coalesce(?4,config)",params![kind,subject,enabled,config])?;
    Ok(json!({"kind":kind,"subjectId":subject,"enabled":enabled}))
}
impl Ledger {
    pub async fn structural(&self, id: EntryId) -> Result<bool> {
        self.run(false, move |db| structural(db, &info(db, id)?))
            .await
    }
    pub async fn extensions(&self) -> Result<V> {
        let s = self.1;
        self.run(false, move |db| {
            let list = match query(db, Query::List, &json!({"uri":"/.mygo/extensions"})) {
                Err(Missing) => return Ok(json!([])),
                v => v?,
            };
            let mut out = vec![];
            let mut budget = 4194304usize;
            for item in list.as_array().ok_or(Storage)? {
                let name = field(item, "name")?;
                let m = match manifest(db, name, s) {
                    Ok(m) => m,
                    Err(Conflict) => return Err(Conflict),
                    Err(_) => json!({"id":name,"enabled":false,"error":"invalid manifest"}),
                };
                budget = budget.checked_sub(m.to_string().len()).ok_or(Limit)?;
                out.push(m)
            }
            Ok(V::Array(out))
        })
        .await
    }
    pub async fn scope(&self, id: EntryId) -> Result<(String, String)> {
        self.run(false, move |db| {
            let path = branch::space(db, id)?;
            let e = branch::info(db, id)?;
            let canvas = branch::binding(&e)
                .as_str()
                .map(|v| format!("mygo://{v}"))
                .unwrap_or_else(|| format!("{}/.mygo/default.canvas", path.trim_end_matches('/')));
            Ok((path, canvas))
        })
        .await
    }
}
