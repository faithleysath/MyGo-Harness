use super::*;
use content::{info, query};

pub(super) fn files(db: &Db, m: &V) -> Result<V> {
    let mut files = json!({});
    for path in [m.get("backend"), m["ui"].get("entry")]
        .into_iter()
        .flatten()
        .chain(m["ui"]["assets"].as_array().into_iter().flatten())
    {
        let name = path.as_str().ok_or(Invalid)?;
        let doc = query(
            db,
            Query::Stat,
            &json!({"uri":format!("/.mygo/extensions/{}/{}",field(m,"id")?,name)}),
        )?;
        if doc["heads"].as_array().is_none_or(|a| a.len() != 1) || doc["kind"] != "file" {
            return Err(Conflict);
        }
        files[name] = doc["heads"][0].clone();
    }
    Ok(files)
}
pub(super) fn check_revision(db: &Db, m: &V, pin: &V) -> Result<()> {
    if m["enabled"] != true
        || pin["manifest"] != m["revision"]
        || pin["files"] != files(db, m).map_err(|_| Conflict)?
    {
        return Err(Conflict);
    }
    Ok(())
}
impl Ledger {
    pub async fn view_package(&self, id: EntryId) -> Result<V> {
        let s = self.1;
        self.run(false, move |db| {
            let item = query(db, Query::Stat, &json!({"id":id}))?;
            let (name, _) = field(&item, "extType")?.split_once('/').ok_or(Invalid)?;
            let mut m = space::manifest(db, name, s)?;
            if m["enabled"] != true {
                return Err(Forbidden);
            }
            m["files"] = files(db, &m)?;
            m["entryState"] = json!([item["heads"], item["clocks"]]);
            m["notesState"] = json!(content::heads(db, id.reserved("sidecar"))?);
            Ok(json!([m]))
        })
        .await
    }
    pub async fn asset(&self, id: String, path: String, revision: String) -> Result<V> {
        let s = self.1;
        self.run(false, move |db| {
            let m = space::manifest(db, &id, s)?;
            if m["enabled"] != true
                || !path.starts_with("ui/")
                || (m["ui"]["entry"] != path
                    && !m["ui"]["assets"]
                        .as_array()
                        .is_some_and(|a| a.iter().any(|p| p == &path)))
            {
                return Err(Forbidden);
            }
            let file = query(
                db,
                Query::Read,
                &json!({"uri":format!("/.mygo/extensions/{id}/{path}")}),
            )?;
            if file["revision"] != revision {
                return Err(Conflict);
            }
            if file["length"]
                .as_u64()
                .is_none_or(|n| n > 64 << 20 || n > 1 << 20 && m["ui"]["entry"] == path)
            {
                return Err(Limit);
            }
            Ok(file)
        })
        .await
    }
    pub async fn backend(&self, id: EntryId, args: Option<V>) -> Result<Option<(String, V)>> {
        let s = self.1;
        self.run(false, move |db| {
            let e = info(db, id)?;
            let Some((name, local)) = e["extType"]
                .as_str()
                .and_then(|x| x.split_once('/'))
                .filter(|(n, _)| *n != "mygo")
            else {
                return Ok(None);
            };
            let pin = args.as_ref().and_then(|v| v.get("packageRevision"));
            let m = match space::manifest(db, name, s) {
                Ok(m) => m,
                Err(_) if pin.is_some() => return Err(Conflict),
                Err(_) => return Ok(None),
            };
            if let Some(pin) = pin {
                check_revision(db, &m, pin)?;
            }
            if m["enabled"] != true || m["backend"] != "backend.js" {
                return Ok(None);
            }
            let Some(t) = m["types"].as_array().and_then(|a| {
                a.iter()
                    .find(|t| t["local_type"] == local && t["kind"] == e["kind"])
            }) else {
                return Ok(None);
            };
            let mut item = query(db, Query::Read, &json!({"id":id}))?;
            item["uri"] = json!(format!("mygo://{id}"));
            if let Some(v) = args {
                let action = t["actions"]
                    .as_array()
                    .and_then(|a| a.iter().find(|x| x["name"] == v["action"]))
                    .ok_or(Invalid)?;
                if let Some(schema) = action.get("params_schema") {
                    if let Some(keys) = schema.get("required") {
                        for key in keys.as_array().ok_or(Invalid)? {
                            v.get(key.as_str().ok_or(Invalid)?).ok_or(Invalid)?;
                        }
                    }
                    if let Some(props) = schema.get("properties") {
                        for (name, rule) in props.as_object().ok_or(Invalid)? {
                            let Some(arg) = v.get(name) else { continue };
                            let valid = match rule["type"].as_str() {
                                Some("string") => arg.is_string(),
                                Some("number") => arg.is_number(),
                                Some("integer") => arg.is_i64() || arg.is_u64(),
                                Some("array") => arg.is_array(),
                                Some("object") => arg.is_object(),
                                Some("boolean") => arg.is_boolean(),
                                Some("null") => arg.is_null(),
                                None => true,
                                _ => false,
                            };
                            if !valid
                                || rule["enum"]
                                    .as_array()
                                    .is_some_and(|values| !values.contains(arg))
                            {
                                return Err(Invalid);
                            }
                        }
                    }
                }
                if item["kind"] == "file"
                    && (v.get("baseRevision") != item.get("revision")
                        || v.get("targetRevision")
                            .is_some_and(|r| r != &item["revision"]))
                {
                    return Err(Conflict);
                }
                if item["kind"] == "stream" {
                    stream::expected(db, id, &v)?;
                }
            }
            let doc = query(
                db,
                Query::Read,
                &json!({"uri":format!("/.mygo/extensions/{name}/backend.js")}),
            )?;
            Ok(Some((field(&doc, "text")?.to_owned(), item)))
        })
        .await
    }
    // Reserve before running arbitrary side effects. An interrupted call is never silently replayed.
    pub async fn reserve_extension(
        &self,
        id: EntryId,
        key: String,
        args: V,
    ) -> Result<std::result::Result<ControlTicket, V>> {
        if key.is_empty() || key.len() > 128 || !key.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(Invalid);
        }
        let hash = format!("ext:{}", blake3::hash(args.to_string().as_bytes()));
        self.run(true,move|db|{
            if let Some((old,result))=db.query_row("select request_hash,result from command_receipts where principal='admin' and command_id=?",[&key],|r|Ok((r.get::<_,String>(0)?,r.get::<_,V>(1)?))).optional()?{
                if old!=hash{return Err(Conflict)}
                return result.get("done").cloned().map(Err).ok_or(DeliveryUnknown)
            }
            let ticket=ControlTicket{key,hash};
            ticket.record(db,Some(id.as_str()),&json!({}))?;
            Ok(Ok(ticket))
        }).await
    }
    pub async fn finish_extension(&self, ticket: ControlTicket, result: Result<V>) -> Result<V> {
        self.run(true,move|db|{
            match result{
                Ok(v)=>{
                    let done=json!({"done":v});
                    if db.execute("update command_receipts set result=? where principal='admin' and command_id=? and request_hash=?",params![done,ticket.key,ticket.hash])?!=1{return Err(DeliveryUnknown)}
                    Ok(Ok(v))
                }
                Err(e)=>{
                    db.execute("delete from command_receipts where principal='admin' and command_id=? and request_hash=?",params![ticket.key,ticket.hash])?;
                    Ok(Err(e))
                }
            }
        }).await?
    }
}
