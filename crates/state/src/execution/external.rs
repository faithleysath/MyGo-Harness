use super::*;
pub(super) fn package(
    db: &Db,
    id: EntryId,
    h: Option<RecordId>,
    cfg: &V,
    s: Semantics,
) -> Result<V> {
    let driver = field(cfg, "driver")?;
    let (package, name) = driver.split_once('/').ok_or(Invalid)?;
    let manifest = space::manifest(db, package, s)?;
    let item = manifest["drivers"]
        .as_array()
        .ok_or(Invalid)?
        .iter()
        .find(|e| e["id"] == name)
        .ok_or(Missing)?;
    if manifest["enabled"] != true || item["adapter"] != "backend.js#driver" {
        return Err(Forbidden);
    }
    let local:V=db.query_row("select config from local_installations where kind='extension' and subject_id=? and enabled",[package],|r|r.get(0))?;
    let doc = content::query(
        db,
        Query::Read,
        &json!({"uri":format!("/.mygo/extensions/{package}/backend.js")}),
    )?;
    let key = blake3::hash(
        json!([cfg, doc["revision"], manifest["revision"], local])
            .to_string()
            .as_bytes(),
    )
    .to_hex()
    .to_string();
    let session:Option<String>=db.query_row("select native_session_ref from driver_sessions where branch_id=? and driver_id=? and binding_key=? and confirmed_head is ? and delivery_ref is null",params![id.as_str(),driver,key,h.as_ref().map(Id::as_str)],|r|r.get(0)).optional()?.flatten();
    let env = (s.environment)(space::inherited(db, &branch::space(db, id)?)?)?;
    Ok(
        json!({"driver":driver,"source":field(&doc,"text")?,"modelId":cfg["modelId"],"local":local,"binding":key,"session":session,"capabilities":item["capabilities"],"environment":env}),
    )
}
fn confirmed(db: &Db, id: EntryId) -> Result<Option<RecordId>> {
    let tail:Option<String>=db.query_row("select confirmed_head from driver_sessions s where branch_id=? and exists(select 1 from stream_heads where stream_id=s.branch_id and record_id=s.confirmed_head and removed=0)",[id.as_str()],|r|r.get(0)).optional()?;
    tail.map(|x| x.parse().map_err(|_| Storage)).transpose()
}
fn reserve(db: &Db, id: EntryId, msg: &str) -> Result<()> {
    if db.execute("update inbox set target_node=(select node_id from local_node) where branch_id=? and id=? and withdrawn=0 and target_node is null and not exists(select 1 from records where json_extract(body,'$.delivery')=inbox.id)",params![id.as_str(),msg])?!=1{return Err(DeliveryUnknown)}
    sync::touch(db, "inbox", msg)
}
impl Ledger {
    pub async fn release_unsent(&self, id: EntryId, msg: String) -> Result<()> {
        self.run(true,move|db|{
            if db.execute("update driver_sessions set delivery_ref=null,updated_at=? where branch_id=? and delivery_ref=?",params![now_ms(),id.as_str(),msg])?!=1{return Err(Conflict)}
            // A later clear must beat a delayed copy of this reservation.
            if db.execute("update inbox set target_node=null,payload=json_set(payload,'$._delivery_epoch',coalesce(json_extract(payload,'$._delivery_epoch'),0)+1) where id=? and branch_id=? and withdrawn=0 and target_node=(select node_id from local_node)",params![msg,id.as_str()])?==1{
                sync::touch(db,"inbox",&msg)?;
            }
            Ok(())
        }).await
    }
    pub async fn delivery(&self, msg: String) -> Result<V> {
        self.run(false,move|db|{
 let target:Option<String>=db.query_row("select target_node from inbox where id=?",[&msg],|r|r.get(0)).optional()?.flatten();
 let resolved:bool=db.query_row("select exists(select 1 from records where json_extract(body,'$.delivery')=?1) or exists(select 1 from inbox where id=?1 and withdrawn=1)",[&msg],|r|r.get(0))?;
 let pending:bool=db.query_row("select exists(select 1 from driver_sessions where delivery_ref=?)",[&msg],|r|r.get(0))?;
 Ok(json!({"target":target,"resolved":resolved,"pending":pending||target.is_some()}))
 }).await
    }
    pub async fn steer(&self, id: EntryId, run: RunId, plan: V, ack: bool) -> Result<()> {
        self.run(true,move|db|{
 owner(db,id,run)?;
 let msg=plan["ids"][0].as_str().ok_or(Invalid)?;
 let tail=head(db,id)?.ok_or(Conflict)?;
 if !pending(db,tail)?.1.is_empty(){return Err(Conflict)}
 let changed=if ack{
 let input=consume(db,id,Some(tail),&plan)?.ok_or(Storage)?;
 db.execute("update driver_sessions set delivery_ref=null,confirmed_head=?,updated_at=? where branch_id=? and delivery_ref=?",params![input.as_str(),now_ms(),id.as_str(),msg])?
 }else{
 reserve(db,id,msg)?;
 db.execute("update driver_sessions set delivery_ref=?,updated_at=? where branch_id=? and delivery_ref is null",params![msg,now_ms(),id.as_str()])?
 };
 if changed!=1{return Err(Conflict)}
 Ok(())
 }).await
    }
    pub async fn sending(&self, id: EntryId, plan: V) -> Result<()> {
        self.run(true,move|db|{
 let config=&plan["config"];
 let msg=plan["ids"][0].as_str();
 if json!(head(db,id)?)!=plan["head"]{return Err(Conflict)}
 let unresolved:bool=db.query_row("select exists(select 1 from driver_sessions s join inbox i on s.delivery_ref=i.id where s.branch_id=? and i.withdrawn=0 and not exists(select 1 from records where json_extract(body,'$.delivery')=i.id))",[id.as_str()],|r|r.get(0))?;
 if unresolved{return Err(DeliveryUnknown)}
 if let Some(msg)=msg{reserve(db,id,msg)?}
 db.execute("insert or replace into driver_sessions values(?,?,?,?,?,?,?)",params![id.as_str(),config["driver"].as_str(),config["binding"].as_str(),config["session"].as_str(),plan["head"].as_str(),msg,now_ms()])?;
 Ok(())
 }).await
    }
    pub async fn acknowledged(
        &self,
        id: EntryId,
        plan: V,
        ticket: Option<ControlTicket>,
    ) -> Result<RunId> {
        self.run(true,move|db|{
 let (run,input)=begin(db,id,plan.clone(),1,None)?;
 if db.execute("update driver_sessions set delivery_ref=null,confirmed_head=?,updated_at=? where branch_id=? and delivery_ref is ?",params![input.as_str(),now_ms(),id.as_str(),plan["ids"][0].as_str()])?!=1{return Err(Conflict)}
 if let Some(t)=ticket{t.record(db,Some(id.as_str()),&json!({"running":true}))?}
 Ok(run)
 }).await
    }
    pub async fn frame(&self, id: EntryId, run: RunId, mut v: V) -> Result<()> {
        self.run(true,move|db|{
 owner(db,id,run)?;
 let tail=confirmed(db,id)?.ok_or(Conflict)?;
 let kind=field(&v,"type")?;
 if kind=="session_ref"{
 let path=field(&v,"native_session_ref")?;
 if path.len()>4096{return Err(Limit)}
 db.execute("update driver_sessions set native_session_ref=?,confirmed_head=?,updated_at=? where branch_id=?",params![path,tail.as_str(),now_ms(),id.as_str()])?;
 return Ok(())
 }
 if kind=="done"||kind=="error"{
 return cleanup(db,id,if kind=="done"{"ok"}else{"error"})
 }
 let event=field(&v,"source_event_id")?.to_owned();
 if event.len()>256{return Err(Invalid)}
 if db.query_row("select exists(select 1 from records where json_extract(body,'$.originBranch')=? and json_extract(body,'$.source_event_id')=?)",params![id.as_str(),event],|r|r.get::<_,bool>(0))?{return Ok(())}
 let (a,missing)=pending(db,tail)?;
 let role=match kind{"message"=>field(&v,"role")?,"tool_call"=>"assistant","tool_result"=>"tool",_=>return Err(Invalid)}.to_owned();
 let parts=if kind=="message"{v["parts"].take()}else{json!([v])};
 if role=="tool"&&parts.as_array().is_none_or(|a|a.len()!=1||!a[0]["text"].is_string()){return Err(Invalid)}
 let mut body=json!({"runId":run,"originBranch":id,"source_event_id":event,"parts":parts});
 if role=="tool"{
 if parts[0]["type"]!="tool_result"||!missing.contains(field(&parts[0],"callId")?){return Err(Conflict)}
 body["assistantId"]=json!(a)
 }else if role=="assistant"&&missing.is_empty(){
 calls(&body)?;
 if parts.as_array().is_none_or(|a|a.is_empty()||a.iter().any(|p|!matches!(p["type"].as_str(),Some("text"|"tool_call")))){return Err(Invalid)}
 }else{return Err(Conflict)}
 let rid=push(db,id,Some(tail),&role,&body)?;
 db.execute("update driver_sessions set confirmed_head=?,updated_at=? where branch_id=?",params![rid.as_str(),now_ms(),id.as_str()])?;
 Ok(())
 }).await
    }
}
pub(super) fn close(db: &Db, id: EntryId, run: RunId, status: &str) -> Result<()> {
    let tail = confirmed(db, id)?;
    if status == "ok" {
        let tail = tail.ok_or(Conflict)?;
        let last = record(db, tail)?;
        if !pending(db, tail)?.1.is_empty()
            || last["kind"] != "assistant"
            || last["body"]["runId"] != json!(run)
        {
            return Err(Conflict);
        }
        settle(db, tail)?
    } else {
        if let Some(mut tail) = tail
            && let Ok((a, missing)) = pending(db, tail)
            && record(db, a)?["body"]["runId"] == json!(run)
        {
            for call in missing {
                let body = result_body(db, a, &call, json!({"text":"unknown","error":true}), None)?;
                tail = push(db, id, Some(tail), "tool", &body)?;
            }
        }
        db.execute(
            "update driver_sessions set native_session_ref=null where branch_id=?",
            [id.as_str()],
        )?;
    }
    finish(db, run, status, &V::Null)
}
