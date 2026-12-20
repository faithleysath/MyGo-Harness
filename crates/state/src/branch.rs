use super::*;
use std::collections::BTreeSet;

pub(super) fn init(db: &Db, id: EntryId, config: &V) -> Result<()> {
    db.execute(
        "update entries set ext_type='mygo/branch' where id=?",
        [id.as_str()],
    )?;
    if config.is_null() {
        sync::touch(db, "entries", id.as_str())
    } else {
        configure(db, id, config)
    }
}
fn configure(db: &Db, id: EntryId, config: &V) -> Result<()> {
    if let Some(canvas) = config.get("default_canvas") {
        if !canvas.is_null()
            && content::info(
                db,
                canvas
                    .as_str()
                    .ok_or(Invalid)?
                    .parse()
                    .map_err(|_| Invalid)?,
            )?["extType"]
                != "mygo/canvas"
        {
            return Err(Invalid);
        }
        bind(db, id, canvas)?;
        if config.get("modelId").is_none() {
            return Ok(());
        }
    }
    if let Some(driver) = config["driver"].as_str().filter(|s| *s != "mygo/native") {
        if !space::valid_type(driver) || driver.starts_with("mygo/") {
            return Err(Invalid);
        }
        return content::patch(
            db,
            id,
            "config",
            &json!({"driver":driver,"modelId":config["modelId"].as_str().unwrap_or("default")}),
        );
    }
    let model = field(config, "modelId")?;
    catalog::settings(db, model)?;
    content::patch(
        db,
        id,
        "config",
        &json!({"modelId":model,"driver":"mygo/native"}),
    )
}
pub(super) fn binding(e: &V) -> V {
    if e["meta"]["canvas_placement"] == e["clocks"]["placement"] {
        e["meta"]["default_canvas"].clone()
    } else {
        V::Null
    }
}
pub(super) fn bind(db: &Db, id: EntryId, value: &V) -> Result<()> {
    db.execute("update entries set meta=json_set(meta,'$.canvas_placement',json_extract(field_clocks,'$.placement')) where id=?",[id.as_str()])?;
    content::patch(db, id, "default_canvas", value)
}
pub(super) fn info(db: &Db, id: EntryId) -> Result<V> {
    let e = content::info(db, id)?;
    if e["extType"] != "mygo/branch" {
        return Err(Invalid);
    }
    Ok(e)
}
pub(super) fn space(db: &Db, id: EntryId) -> Result<String> {
    let mut path = vec![];
    let mut e = info(db, id)?;
    while let Some(p) = e["parent"].as_str() {
        e = content::info(db, p.parse().map_err(|_| Storage)?)?;
        if e["parent"].is_null() {
            break;
        }
        path.push(field(&e, "name")?.to_owned());
        if path.len() > 128 {
            return Err(Limit);
        }
    }
    if path.first().is_some_and(|name| name == "branch")
        && path.get(1).is_some_and(|name| name == ".mygo")
    {
        path.drain(..2);
    }
    path.reverse();
    Ok(format!("/{}", path.join("/")))
}
pub(super) fn head(db: &Db, id: EntryId) -> Result<Option<RecordId>> {
    match stream::heads(db, id)?.as_slice() {
        [] => Ok(None),
        [s] => Ok(Some(s.parse().map_err(|_| Storage)?)),
        _ => Err(Conflict),
    }
}
pub(super) fn record(db: &Db, id: RecordId) -> Result<V> {
    db.query_row("select json_object('kind',kind,'parent',parent,'body',json(body),'id',id) from records where id=?",[id.as_str()],|r|r.get(0)).optional()?.ok_or(Missing)
}
fn context(db: &Db, uri: &str, s: Semantics) -> Result<(V, V)> {
    let (path, cut) = if uri.starts_with("mygo://") {
        uri.split_once('#')
            .map_or((uri, None), |(p, c)| (p, Some(c)))
    } else {
        (uri, None)
    };
    let mut e = content::query(db, Query::Read, &json!({"uri":path}))?;
    let id = field(&e, "entryId")?.parse().map_err(|_| Invalid)?;
    if cut.is_some() && e["kind"] != "stream" {
        return Err(Invalid);
    }
    let text = if !e["extType"].is_null() && e["extType"] != "mygo/branch" {
        if e["extType"] == "mygo/skill" {
            let doc = space::skill(db, id)?;
            e["revision"] = doc["revision"].clone();
            e["skill"] = doc;
        }
        (s.context)(&e)?
    } else {
        match field(&e,"kind")?{
      "file"=>match e["text"].as_str(){
         Some(text) if !field(&e,"name")?.ends_with(".html") || (text.len()<=32768 && !text.contains(";base64,"))=>text.to_owned(),
         _=>json!({"name":e["name"],"bytes":e["length"],"mime":e["mime"],"excerpt":"metadata only"}).to_string()
      },
      "dir"=>content::query(db,Query::List,&json!({"id":id}))?.to_string(),
      "stream"=>{
        let data=if let Some(c)=cut{
            let c=c.parse().map_err(|_|Invalid)?;
            if !stream::on_chain(db,head(db,id)?.ok_or(Missing)?,c)?{return Err(Missing)}
            json!([record(db,c)?])
        }else{stream::read(db,id,Query::Records,&V::Null)?};
        let mut lines=vec![field(&e,"name")?.to_owned()];
        for r in data.as_array().ok_or(Storage)?{
            if matches!(r["kind"].as_str(),Some("user"|"assistant")) && let Some(parts)=r["body"]["parts"].as_array(){
                for p in parts.iter().filter(|p|p["type"]=="text"&&p["host"].is_null()){
                    lines.push(format!("{}: {}",field(r,"kind")?,p["text"].as_str().ok_or(Invalid)?))
                }
            }
        }
        lines.join("\n")
      }
      _=>return Err(Invalid)
    }
    };
    if text.len() > 262144 {
        return Err(Limit);
    }
    Ok((json!([{"type":"text","text":text}]), e["revision"].clone()))
}
impl Ledger {
    pub async fn context(&self, uri: String) -> Result<V> {
        let s = self.1;
        self.run(false, move |db| context(db, &uri, s).map(|v| v.0))
            .await
    }
    pub async fn space(&self, id: EntryId) -> Result<String> {
        self.run(false, move |db| space(db, id)).await
    }
}
pub(super) fn input(db: &Db, id: EntryId, v: &V, s: Semantics, refs: &V) -> Result<V> {
    let mut parts = vec![];
    let mut bytes = 0;
    let raw = v["parts"]
        .as_array()
        .filter(|a| !a.is_empty() && a.len() <= 128)
        .ok_or(Invalid)?;
    for (index, p) in raw.iter().enumerate() {
        match field(p, "type")? {
            "text" => parts.push(json!({"type":"text","text":field(p,"text")?})),
            "ref" => {
                let mut uri = field(p, "uri")?.to_owned();
                if !uri.starts_with('/') && !uri.contains("://") {
                    uri = format!("{}/{}", space(db, id)?.trim_end_matches('/'), uri)
                }
                let (blocks, rev) = if let Some(cid) = p.get("commentId") {
                    structured::reference(db, &uri, cid.as_str().ok_or(Invalid)?, s)?
                } else {
                    context(db, &uri, s)?
                };
                if p.get("revision").is_some_and(|r| r != &rev) {
                    return Err(Conflict);
                }
                let compiled = &refs[index];
                let mut text = field(&blocks[0], "text")?.to_owned();
                if !compiled.is_null() {
                    let item = content::query(db, Query::Read, &json!({"uri":uri}))?;
                    if compiled["id"] != item["entryId"]
                        || compiled["revision"] != item["revision"]
                        || compiled["heads"] != item["heads"]
                        || p.get("commentId").is_some() && compiled["notes"] != rev
                    {
                        return Err(Conflict);
                    }
                    if p.get("commentId").is_none() {
                        text.clear()
                    }
                    for mut block in media::context_parts(db, &compiled["parts"], true)? {
                        if !text.is_empty() {
                            text.push('\n')
                        }
                        if block["type"] == "text" {
                            text.push_str(block["text"].as_str().ok_or(Invalid)?);
                        } else {
                            text.push_str(&format!(
                                "[{}: {}]",
                                field(&block, "kind")?,
                                field(&block, "hash")?
                            ));
                            block["uri"] = json!(uri);
                            block["revision"] = rev.clone();
                            block["commentId"] = p["commentId"].clone();
                            parts.push(block);
                        }
                    }
                }
                bytes += text.len();
                if bytes > 1048576 || text.len() > 262144 || parts.len() > 256 {
                    return Err(Limit);
                }
                let hash = media::put(db, text.as_bytes())?;
                media::retain(db, &hash, 1)?;
                parts.push(json!({"type":"ref","uri":uri,"commentId":p["commentId"],"revision":rev,"hash":hash,"content":{"hash":hash}}));
            }
            _ => return Err(Invalid),
        }
    }
    Ok(json!({"parts":parts}))
}
pub(super) fn environment(
    db: &Db,
    id: EntryId,
    body: &mut V,
    previous: Option<&str>,
    s: Semantics,
) -> Result<Option<V>> {
    let text = (s.environment)(space::inherited(db, &space(db, id)?)?)?;
    if text.len() > 262144 {
        return Err(Limit);
    }
    let digest = blake3::hash(text.as_bytes()).to_hex().to_string();
    if previous == Some(&digest) {
        return Ok(None);
    }
    let part = json!({"type":"text","text":text,"host":"environment"});
    let update = json!({"part":part,"digest":digest});
    attach(body, &update)?;
    Ok(Some(update))
}
pub(super) fn attach(body: &mut V, update: &V) -> Result<()> {
    body["parts"]
        .as_array_mut()
        .ok_or(Storage)?
        .insert(0, update["part"].clone());
    body["environment"] = update["digest"].clone();
    Ok(())
}
pub(super) fn push(
    db: &Db,
    id: EntryId,
    parent: Option<RecordId>,
    kind: &str,
    body: &V,
) -> Result<RecordId> {
    let rid = new::<Record>()?;
    let data = body.to_string();
    if data.len() > 2097152 {
        return Err(Limit);
    }
    db.execute(
        "insert into records values(?,?,?,?,?)",
        params![
            rid.as_str(),
            parent.as_ref().map(Id::as_str),
            kind,
            data,
            now_ms()
        ],
    )?;
    sync::touch(db, "records", rid.as_str())?;
    stream::revoke(db, id, parent)?;
    stream::add(db, id, rid)?;
    Ok(rid)
}
pub(super) fn calls(body: &V) -> Result<BTreeSet<String>> {
    let mut calls = BTreeSet::new();
    for p in body["parts"]
        .as_array()
        .ok_or(Invalid)?
        .iter()
        .filter(|p| p["type"] == "tool_call")
    {
        let call = field(p, "callId")?;
        if call.len() > 256 || !calls.insert(call.to_owned()) || calls.len() > 16 {
            return Err(Invalid);
        }
    }
    Ok(calls)
}
// Walk only the current group, never the whole history, when parallel results race.
pub(super) fn pending(db: &Db, mut tail: RecordId) -> Result<(RecordId, BTreeSet<String>)> {
    let mut seen = vec![];
    loop {
        let r = record(db, tail)?;
        if r["kind"] != "tool" {
            if !matches!(r["kind"].as_str(), Some("user" | "assistant")) {
                return Err(Invalid);
            }
            let mut rest = calls(&r["body"])?;
            if !rest.is_empty() && r["kind"] != "assistant" {
                return Err(Invalid);
            }
            for (a, c) in seen {
                if a != tail.as_str() || !rest.remove(&c) {
                    return Err(Conflict);
                }
            }
            return Ok((tail, rest));
        }
        let b = &r["body"];
        if b["parts"][0]["type"] != "tool_result" {
            return Err(Invalid);
        }
        seen.push((
            field(b, "assistantId")?.to_owned(),
            field(&b["parts"][0], "callId")?.to_owned(),
        ));
        if seen.len() > 16 {
            return Err(Limit);
        }
        tail = field(&r, "parent")?.parse().map_err(|_| Storage)?;
    }
}
fn closed(db: &Db, id: RecordId) -> Result<()> {
    if !pending(db, id)?.1.is_empty() {
        return Err(Conflict);
    }
    Ok(())
}
pub(super) fn settle(db: &Db, id: RecordId) -> Result<()> {
    db.execute("insert into turn_settled values(?)", [id.as_str()])?;
    sync::touch(db, "turn_settled", id.as_str())
}
fn user_environment(
    db: &Db,
    id: EntryId,
    parent: Option<RecordId>,
    body: &mut V,
    s: Semantics,
) -> Result<()> {
    let previous:Option<String>=db.query_row("with recursive chain(id) as (select ? union all select parent from records join chain using(id) where parent is not null limit 4096) select json_extract(body,'$.environment') from chain join records using(id) where json_type(body,'$.environment')='text' limit 1",[parent.as_ref().map(Id::as_str)],|r|r.get(0)).optional()?;
    environment(db, id, body, previous.as_deref(), s)?;
    Ok(())
}
pub(super) fn action(db: &Db, id: EntryId, e: &V, v: &V, s: Semantics) -> Result<V> {
    let action = field(v, "action")?;
    if action == "append" && v.get("kind").is_some_and(|k| k != "user") {
        return Err(Invalid);
    }
    if db.query_row(
        "select exists(select 1 from local_jobs where branch_id=? and kind='loop')",
        [id.as_str()],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(Conflict);
    }
    if action == "configure" {
        configure(db, id, &v["value"])?;
        return Ok(json!({"entryId":id}));
    }
    let parent = stream::expected(db, id, v)?;
    if let Some(p) = parent {
        closed(db, p)?;
    }
    if action == "fork" || action == "setHead" {
        let cut = if let Some(at) = v.get("at") {
            let cut = at.as_str().ok_or(Invalid)?.parse().map_err(|_| Invalid)?;
            if !stream::on_chain(db, parent.ok_or(Conflict)?, cut)? {
                return Err(Conflict);
            }
            closed(db, cut)?;
            Some(cut)
        } else {
            parent
        };
        let target = if action == "fork" {
            let fork = content::create(db, field(v, "uri")?, "stream")?;
            init(db, fork, &e["meta"]["config"])?;
            let canvas = if space(db, fork)? == space(db, id)? {
                binding(e)
            } else {
                V::Null
            };
            bind(db, fork, &canvas)?;
            fork
        } else {
            stream::revoke(db, id, None)?;
            id
        };
        if let Some(c) = cut {
            stream::add(db, target, c)?;
        }
        return Ok(json!({"entryId":target,"head":cut}));
    }
    if db.query_row(
        "select exists(select 1 from inbox where branch_id=? and withdrawn=0)",
        [id.as_str()],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(Conflict);
    }
    let head = match action {
        "append" => {
            let mut b = input(db, id, &v["body"], s, &V::Null)?;
            user_environment(db, id, parent, &mut b, s)?;
            push(db, id, parent, "user", &b)?
        }
        "merge" => {
            let src = field(v, "source")?.parse().map_err(|_| Invalid)?;
            info(db, src)?;
            let mut cur = head(db, src)?.ok_or(Conflict)?;
            let ids = v["records"]
                .as_array()
                .filter(|a| !a.is_empty() && a.len() <= 64)
                .ok_or(Invalid)?;
            let mut selected = vec![];
            let mut budget = 4194304usize;
            for val in ids.iter().rev() {
                let rid = val.as_str().ok_or(Invalid)?.parse().map_err(|_| Invalid)?;
                if !stream::on_chain(db, cur, rid)? {
                    return Err(Conflict);
                }
                let r = record(db, rid)?;
                budget = budget.checked_sub(r.to_string().len()).ok_or(Limit)?;
                selected.push(r);
                if selected.len() < ids.len() {
                    cur = field(selected.last().ok_or(Invalid)?, "parent")?
                        .parse()
                        .map_err(|_| Invalid)?;
                }
            }
            let mut tail = parent;
            let mut group: Option<(&V, RecordId)> = None;
            let mut waiting = BTreeSet::<String>::new();
            let mut needs_environment = true;
            for r in selected.iter().rev() {
                let mut b = json!({"parts":r["body"]["parts"],"sourceRecord":r["id"],"sourceBranch":src,"vendor":r["body"]["vendor"]});
                let kind = field(r, "kind")?;
                if kind == "user" {
                    b["parts"]
                        .as_array_mut()
                        .ok_or(Storage)?
                        .retain(|p| p["host"] != "environment");
                    if needs_environment {
                        user_environment(db, id, parent, &mut b, s)?;
                        needs_environment = false;
                    }
                }
                if kind == "tool" {
                    let (old, new_id) = group.ok_or(Conflict)?;
                    if r["body"]["assistantId"] != *old
                        || !waiting.remove(field(&b["parts"][0], "callId")?)
                    {
                        return Err(Conflict);
                    }
                    b["assistantId"] = json!(new_id);
                } else {
                    if !waiting.is_empty() {
                        return Err(Conflict);
                    }
                    waiting = calls(&b)?;
                }
                for p in b["parts"].as_array().ok_or(Storage)? {
                    if let Some(h) = p["hash"].as_str() {
                        media::retain(db, h, 1)?
                    }
                }
                let rid = push(db, id, tail, kind, &b)?;
                if kind == "assistant" {
                    group = Some((&r["id"], rid));
                    if waiting.is_empty() {
                        settle(db, rid)?
                    }
                }
                tail = Some(rid)
            }
            if !waiting.is_empty() {
                return Err(Conflict);
            }
            tail.ok_or(Invalid)?
        }
        _ => return Err(Invalid),
    };
    Ok(json!({"entryId":id,"head":head}))
}
