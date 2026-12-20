use super::*;
use branch::*;
mod external;

pub(super) fn intent(db: &Db, args: &V, running: bool) -> Result<V> {
    let id = field(args, "id")?.parse().map_err(|_| Invalid)?;
    let entry = info(db, id)?;
    if let Some(source) = args.get("wakeSource") {
        let sub = stream::subscription(
            db,
            source
                .as_str()
                .ok_or(Invalid)?
                .parse()
                .map_err(|_| Invalid)?,
        )?;
        if running
            || entry["meta"]["pause"] == true
            || sub["target"] != id.as_str()
            || sub["wake"] != true
        {
            return Err(Forbidden);
        }
    }
    let pause = match field(args, "action")? {
        "start" => false,
        "pause" | "stop" => true,
        _ => return Err(Invalid),
    };
    let intent = if pause {
        json!({"paused":true})
    } else {
        // Registration alone is not proof that the first request compiled.
        if running
            && !db.query_row(
                "select exists(select 1 from local_jobs where branch_id=? and kind='loop')",
                [id.as_str()],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(Conflict);
        }
        let ready=running || db.query_row("select exists(select 1 from inbox where branch_id=?1 and withdrawn=0) or exists(select 1 from stream_heads h where stream_id=?1 and removed=0 and not exists(select 1 from turn_settled where record_id=h.record_id))",[id.as_str()],|r|r.get::<_,bool>(0))?;
        if ready
            && !running
            && entry["meta"]["config"]["driver"]
                .as_str()
                .is_none_or(|d| d == "mygo/native")
        {
            catalog::settings(db, field(&entry["meta"]["config"], "modelId")?)?;
        }
        json!({"running":ready})
    };
    content::patch(db, id, "pause", &json!(pause))?;
    Ok(intent)
}
fn owner(db: &Db, id: EntryId, run: RunId) -> Result<Option<String>> {
    db.query_row("select origin_record_id from local_jobs where kind='loop' and branch_id=? and attempt_id=?",[id.as_str(),run.as_str()],|r|r.get(0)).optional()?.ok_or(Conflict)
}
fn finish(db: &Db, run: RunId, outcome: &str, usage: &V) -> Result<()> {
    if db.execute("update runs set outcome=?,usage=?,times=json_set(times,'$.end',?) where id=? and outcome='running'",params![outcome,usage.to_string(),now_ms(),run.as_str()])?!=1{return Err(Conflict)}
    sync::touch(db, "runs", run.as_str())
}
fn result_body(
    db: &Db,
    assistant: RecordId,
    call: &str,
    mut output: V,
    full: Option<Vec<u8>>,
) -> Result<V> {
    output["type"] = json!("tool_result");
    output["callId"] = json!(call);
    let mut parts = vec![output];
    if let Some(bytes) = full {
        let hash = media::put(db, &bytes)?;
        media::retain(db, &hash, 1)?;
        parts.push(json!({"type":"blob","hash":hash}))
    }
    Ok(json!({"assistantId":assistant,"parts":parts}))
}
fn background(db: &Db, job: &str, output: V, full: Option<Vec<u8>>) -> Result<()> {
    let (bid,origin,call):(String,String,String)=db.query_row("delete from local_jobs where id=? and kind='detached' returning branch_id,origin_record_id,call_id",[job],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?.ok_or(Conflict)?;
    let mut b = result_body(
        db,
        origin.parse().map_err(|_| Storage)?,
        &call,
        output,
        full,
    )?;
    b["parts"][0]["type"] = json!("text");
    b["taskId"] = json!(job);
    let msg = new::<Inbox>()?;
    db.execute("insert into inbox(id,branch_id,kind,idempotency_key,request_hash,payload,source,origin_node,notify,ts) select ?,?,'task_event',?,'task',?,'native',node_id,0,? from local_node",params![msg.as_str(),bid,format!("task:{job}"),b.to_string(),now_ms()])?;
    sync::touch(db, "inbox", msg.as_str())
}
fn cleanup(db: &Db, id: EntryId, status: &str) -> Result<()> {
    let Some((run,origin))=db.query_row("delete from local_jobs where branch_id=? and kind='loop' returning attempt_id,origin_record_id",[id.as_str()],|r|Ok((r.get::<_,String>(0)?,r.get::<_,Option<String>>(1)?))).optional()? else{return Ok(())};
    let external: bool = db.query_row(
        "select driver!='mygo/native' from runs where id=?",
        [&run],
        |r| r.get(0),
    )?;
    if external {
        return external::close(db, id, run.parse().map_err(|_| Storage)?, status);
    }
    if let Some(origin) = origin {
        let mut tails = Vec::new();
        for h in stream::heads(db, id)? {
            let tail = h.parse().map_err(|_| Storage)?;
            if let Ok((a, rest)) = pending(db, tail)
                && a.as_str() == origin
            {
                tails.push((tail, a, rest))
            }
        }
        if tails.len() != 1 {
            return Ok(());
        }
        let (mut tail, a, rest) = tails.pop().ok_or(Storage)?;
        for c in rest {
            let b = result_body(db, a, &c, json!({"text":"unknown","error":true}), None)?;
            tail = push(db, id, Some(tail), "tool", &b)?
        }
    } else {
        finish(db, run.parse().map_err(|_| Storage)?, status, &V::Null)?
    }
    Ok(())
}
pub(super) fn recover(db: &Db) -> Result<()> {
    for bid in many(db, "select distinct branch_id from local_jobs", [])? {
        let id = bid.parse().map_err(|_| Storage)?;
        cleanup(db, id, "unknown")?;
        content::patch(db, id, "pause", &json!(true))?;
    }
    for job in many(db, "select id from local_jobs where kind='detached'", [])? {
        background(db, &job, json!({"text":"unknown","error":true}), None)?
    }
    Ok(())
}
fn hydrate(db: &Db, b: &mut V, budget: &mut usize) -> Result<()> {
    for p in b["parts"]
        .as_array_mut()
        .ok_or(Storage)?
        .iter_mut()
        .filter(|p| p["type"] == "ref")
    {
        let text:String=db.query_row("select cast(data as text) from blobs where content_hash=? and ready=1 and byte_len<=262144",[field(p,"hash")?],|r|r.get(0)).optional()?.ok_or(Missing)?;
        *budget = budget.checked_sub(text.len()).ok_or(Limit)?;
        p["content"] = json!(text);
    }
    Ok(())
}
impl Ledger {
    pub async fn runs(&self, id: EntryId) -> Result<V> {
        self.run(false,move|db|{info(db,id)?;rows(db,"select json_object('id',id,'driver',driver,'modelId',model_id,'inputHead',input_head,'attemptNo',attempt_no,'outcome',outcome,'usage',json(usage),'times',json(times)) from runs where branch_id=? order by rowid desc limit 128",[id.as_str()])}).await
    }
    pub async fn candidate(&self, id: EntryId) -> Result<Option<V>> {
        let semantics = self.1;
        self.run(false, move |db| {
            let e = info(db, id)?;
            if e["meta"]["pause"] == true {
                return Ok(None);
            }
            let h = head(db, id)?;
            let mut queue = stream::read(db, id, Query::Inbox, &V::Null)?;
            if queue == json!([])
                && (h.is_none()
                    || db.query_row(
                        "select exists(select 1 from turn_settled where record_id=?)",
                        [h.as_ref().map(Id::as_str)],
                        |r| r.get::<_, bool>(0),
                    )?)
            {
                return Ok(None);
            }
            let driver = field(&e["meta"]["config"], "driver")?;
            let cfg = if driver == "mygo/native" {
                catalog::settings(db, field(&e["meta"]["config"], "modelId")?)?
            } else {
                queue.as_array_mut().ok_or(Storage)?.truncate(1);
                external::package(db, id, h, &e["meta"]["config"], semantics)?
            };
            let mut history = vec![];
            let mut budget = 8 * 1024 * 1024usize;
            let mut cursor = h;
            while let Some(rid) = cursor {
                let mut r = record(db, rid)?;
                if history.len() >= 4096 {
                    return Err(Limit);
                }
                budget = budget.checked_sub(r.to_string().len()).ok_or(Limit)?;
                hydrate(db, &mut r["body"], &mut budget)?;
                cursor = r["parent"]
                    .as_str()
                    .map(str::parse)
                    .transpose()
                    .map_err(|_| Storage)?;
                history.push(r)
            }
            history.reverse();
            let mut ids = vec![];
            let mut env = V::Null;
            let mut checked = false;
            for item in queue.as_array_mut().ok_or(Storage)? {
                let mut body = item["payload"].take();
                if !checked && item["kind"] == "user" {
                    checked = true;
                    let previous = history
                        .iter()
                        .rev()
                        .find_map(|r| r["body"]["environment"].as_str());
                    if let Some(update) = environment(db, id, &mut body, previous, semantics)? {
                        env = json!({"id":item["inboxId"],"update":update});
                    }
                }
                body["delivery"] = item["inboxId"].clone();
                body["source"] = item["kind"].clone();
                ids.push(item["inboxId"].clone());
                hydrate(db, &mut body, &mut budget)?;
                history.push(json!({"kind":"user","body":body}))
            }
            Ok(Some(
                json!({"config":cfg,"history":history,"head":h,"ids":ids,"env":env}),
            ))
        })
        .await
    }
    pub async fn begin(
        &self,
        id: EntryId,
        plan: V,
        attempt: i64,
        previous: Option<RunId>,
        ticket: Option<ControlTicket>,
    ) -> Result<(RunId, RecordId)> {
        self.run(true, move |db| {
            let started = begin(db, id, plan, attempt, previous)?;
            if let Some(ticket) = ticket {
                ticket.record(db, Some(id.as_str()), &json!({"running":true}))?;
            }
            Ok(started)
        })
        .await
    }
}
fn consume(db: &Db, id: EntryId, mut tail: Option<RecordId>, plan: &V) -> Result<Option<RecordId>> {
    for mid in plan["ids"].as_array().ok_or(Invalid)? {
        let msg = mid.as_str().ok_or(Invalid)?;
        if plan["config"]["driver"].is_null()
            && db.query_row(
                "select exists(select 1 from inbox where id=? and target_node is not null)",
                [msg],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(DeliveryUnknown);
        }
        let (mut b,kind):(V,String)=db.query_row("update inbox set withdrawn=1 where id=? and id=(select id from inbox where branch_id=? and withdrawn=0 order by ts,rowid limit 1) returning payload,kind",[msg,id.as_str()],|r|Ok((r.get(0)?,r.get(1)?))).optional()?.ok_or(Conflict)?;
        b.as_object_mut().ok_or(Storage)?.remove("_delivery_epoch");
        if plan["env"]["id"] == msg {
            attach(&mut b, &plan["env"]["update"])?;
        }
        b["delivery"] = json!(msg);
        b["source"] = json!(kind);
        b["branchId"] = json!(id);
        tail = Some(push(db, id, tail, "user", &b)?);
        sync::touch(db, "inbox", msg)?;
    }
    Ok(tail)
}
fn begin(
    db: &Db,
    id: EntryId,
    plan: V,
    attempt: i64,
    previous: Option<RunId>,
) -> Result<(RunId, RecordId)> {
    let e = info(db, id)?;
    let model = field(&e["meta"]["config"], "modelId")?;
    let driver = field(&e["meta"]["config"], "driver")?;
    let mut tail = head(db, id)?;
    if e["meta"]["pause"] == true
        || plan["head"] != json!(tail)
        || if driver == "mygo/native" {
            catalog::settings(db, model)? != plan["config"]
        } else {
            plan["config"]["driver"] != driver || plan["config"]["modelId"] != model
        }
    {
        return Err(Conflict);
    }
    if let Some(old) = previous {
        if owner(db, id, old)?.is_none() {
            finish(db, old, "error", &V::Null)?;
        }
        db.execute(
            "delete from local_jobs where attempt_id=? and kind='loop'",
            [old.as_str()],
        )?;
    }
    if let Some(t) = tail
        && !pending(db, t)?.1.is_empty()
    {
        return Err(Conflict);
    }
    tail = consume(db, id, tail, &plan)?;
    let input = tail.ok_or(Conflict)?;
    let run = new::<Run>()?;
    let job = new::<mygo_foundation::id::Job>()?;
    db.execute("insert into runs select ?,?,node_id,?,?,?,?,'running',null,null,null,json_object('start',?) from local_node",params![run.as_str(),id.as_str(),driver,model,input.as_str(),attempt,now_ms()])?;
    sync::touch(db, "runs", run.as_str())?;
    db.execute("insert into local_jobs(id,kind,branch_id,attempt_id,completion_reserved,started_at) values(?,'loop',?,?,0,?)",params![job.as_str(),id.as_str(),run.as_str(),now_ms()])?;
    Ok((run, input))
}
impl Ledger {
    pub async fn assistant(
        &self,
        id: EntryId,
        run: RunId,
        input: RecordId,
        mut body: V,
        usage: V,
    ) -> Result<(RecordId, bool)> {
        self.run(true, move |db| {
            if owner(db, id, run)?.is_some() || head(db, id)? != Some(input) {
                return Err(Conflict);
            }
            let done = calls(&body)?.is_empty();
            body["runId"] = json!(run);
            let rid = push(db, id, Some(input), "assistant", &body)?;
            finish(db, run, "ok", &usage)?;
            db.execute(
                "update local_jobs set origin_record_id=? where attempt_id=?",
                [rid.as_str(), run.as_str()],
            )?;
            if done {
                settle(db, rid)?
            }
            Ok((rid, done))
        })
        .await
    }
    pub async fn tool(
        &self,
        id: EntryId,
        run: RunId,
        a: RecordId,
        call: String,
        output: V,
        full: Option<Vec<u8>>,
    ) -> Result<RecordId> {
        self.run(true, move |db| tool(db, id, run, a, call, output, full))
            .await
    }
}
fn tool(
    db: &Db,
    id: EntryId,
    run: RunId,
    a: RecordId,
    call: String,
    output: V,
    full: Option<Vec<u8>>,
) -> Result<RecordId> {
    if owner(db, id, run)?.as_deref() != Some(a.as_str()) {
        return Err(Conflict);
    }
    let tail = head(db, id)?.ok_or(Conflict)?;
    let (origin, rest) = pending(db, tail)?;
    if origin != a || !rest.contains(&call) {
        return Err(Conflict);
    }
    if let Some(job) = output["taskId"].as_str() {
        let (count,bytes):(i64,i64)=db.query_row("select count(*),coalesce(sum(length(cast(payload as blob))),0) from inbox where branch_id=? and withdrawn=0",[id.as_str()],|r|Ok((r.get(0)?,r.get(1)?)))?;
        let reserved: i64 = db.query_row(
            "select count(*) from local_jobs where kind='detached' and branch_id=?",
            [id.as_str()],
            |r| r.get(0),
        )?;
        if count + reserved >= 128 || bytes + (reserved + 1) * 24576 > 4194304 {
            return Err(Limit);
        }
        db.execute(
            "insert into local_jobs values(?,'detached',?,?,?,?,?,1,?)",
            params![
                job,
                id.as_str(),
                a.as_str(),
                call,
                run.as_str(),
                output.to_string(),
                now_ms()
            ],
        )?;
    }
    let b = result_body(db, a, &call, output, full)?;
    push(db, id, Some(tail), "tool", &b)
}
impl Ledger {
    pub async fn complete(&self, job: String, output: V, full: Option<Vec<u8>>) -> Result<()> {
        self.run(true, move |db| background(db, &job, output, full))
            .await
    }
    pub async fn end(&self, id: EntryId, status: &'static str) -> Result<()> {
        self.run(true, move |db| cleanup(db, id, status)).await
    }
}
