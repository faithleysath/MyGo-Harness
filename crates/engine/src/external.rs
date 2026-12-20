use super::*;
use mygo_ports::{Bridge, Reply};

pub(super) struct Bound {
    pub engine: Arc<Engine>,
    pub id: EntryId,
    pub control: Arc<Control>,
}
impl Bridge for Bound {
    fn invoke(&self, name: String, args: V) -> Reply {
        let engine = self.engine.clone();
        let id = self.id;
        let control = self.control.clone();
        Box::pin(async move { engine.bridge(id, control, name, args).await })
    }
}
fn delivery(plan: &V, resume: bool) -> Result<V> {
    let history = plan["history"].as_array().ok_or(Invalid)?;
    let fresh = plan["ids"][0].is_string();
    let mut portable = vec![];
    for row in history.iter().take(history.len() - usize::from(fresh)) {
        if resume {
            break;
        }
        let parts = row["body"]["parts"]
            .as_array()
            .ok_or(Invalid)?
            .iter()
            .filter(|p| p["host"] != "environment")
            .filter_map(|p| match p["type"].as_str()? {
                "text" | "tool_result" => Some(json!({"type":p["type"],"text":p["text"]})),
                "ref" => Some(json!({"type":"ref","uri":p["uri"],"content":p["content"]})),
                "tool_call" => Some(json!({"type":"tool_call","name":p["name"]})),
                _ => None,
            })
            .collect::<Vec<_>>();
        portable.push(json!({"role":row["kind"],"parts":parts}))
    }
    let mut msg = json!({"type":"input","delivery_id":plan["ids"][0],"parts":if fresh{history.last().ok_or(Invalid)?["body"]["parts"].clone()}else{json!([])}});
    if !resume {
        msg["handoff"] = json!(format!(
            "Handoff\n{}\n{}\n未移交隐私思考、活进程或凭据。",
            plan["config"]["environment"].as_str().ok_or(Invalid)?,
            json!(portable)
        ));
    }
    Ok(msg)
}
async fn send(session: &mut dyn mygo_ports::Session, c: &Control, input: V) -> Result<()> {
    tokio::select! {biased;
    _=c.stop.cancelled()=>Err(Conflict),
    result=tokio::time::timeout(Duration::from_secs(8),session.send(input))=>result.ok().flatten().map(|_|()).ok_or(DeliveryUnknown)
    }
}
impl Engine {
    async fn check_delivery(&self, msg: &str) -> Result<()> {
        let state = self.db.delivery(msg.into()).await?;
        let mut peers = self.net.connected();
        if let Some(target) = state["target"].as_str()
            && target != self.net.local_id()
            && !peers.iter().any(|id| id == target)
        {
            peers.push(target.into())
        }
        for p in peers {
            let reply = tokio::time::timeout(
                Duration::from_secs(3),
                self.net.request(p, json!({"op":"delivery","id":msg})),
            )
            .await
            .ok()
            .flatten()
            .ok_or(DeliveryUnknown)?;
            if reply["resolved"] == true {
                return Err(Conflict);
            }
            if reply["pending"] != false {
                return Err(DeliveryUnknown);
            }
        }
        if state["pending"] == true || state["resolved"] == true {
            return Err(DeliveryUnknown);
        }
        Ok(())
    }
    async fn announce(&self, msg: &str) -> Result<()> {
        let package = self
            .db
            .projection(json!({"key":format!("inbox:{msg}")}))
            .await?;
        for peer in self.net.connected() {
            let ack = tokio::time::timeout(
                Duration::from_secs(4),
                self.net
                    .request(peer, json!({"op":"dispatching","package":package})),
            )
            .await;
            if !matches!(ack, Ok(Some(V::Bool(true)))) {
                return Err(Conflict);
            }
        }
        Ok(())
    }
    async fn dispatch(
        &self,
        id: EntryId,
        session: &mut dyn mygo_ports::Session,
        c: &Control,
        input: V,
    ) -> Result<()> {
        let Some(msg) = input["delivery_id"].as_str() else {
            return send(session, c, input).await;
        };
        let announced = tokio::select! {biased;
            _=c.stop.cancelled()=>Err(Conflict),
            result=self.announce(msg)=>result
        };
        if announced.is_err() || c.stop.is_cancelled() {
            self.db.release_unsent(id, msg.to_owned()).await?;
            return Err(Conflict);
        }
        // From this boundary on, cancellation cannot prove the child saw no bytes.
        send(session, c, input).await
    }
    pub(super) async fn external(
        self: &Arc<Self>,
        id: EntryId,
        c: &Arc<Control>,
        started: &mut Option<Starting>,
        mut plan: V,
    ) -> Result<()> {
        if let Some(msg) = plan["ids"][0].as_str() {
            self.check_delivery(msg).await?
        }
        if c.stop.is_cancelled() {
            return Err(Forbidden);
        }
        let bridge = Arc::new(Bound {
            engine: self.clone(),
            id,
            control: c.clone(),
        });
        let mut process = tokio::select! {biased;
            _=c.stop.cancelled()=>return Err(Forbidden),
            result=self.external.launch(id.to_string(),plan["config"].clone(),bridge)=>result.ok_or(Invalid)?
        };
        let mut run = None;
        let mut calls: Vec<V> = Vec::new();
        let outcome=async{
        let resume = process.next().await.ok_or(Storage)?["resume"] == true;
        let input = delivery(&plan, resume)?;
        let delivery_id = input["delivery_id"].clone();
        plan["history"].take();
        if !resume {
            plan["config"]["session"] = V::Null
        }
        self.db.sending(id, plan.clone()).await?;
        let mut paused = false;
        let mut steering: Option<V> = None;
        let can_steer = plan["config"]["capabilities"]["steer"] == true;
        self.dispatch(id,process.as_mut(),c,input).await?;
        let deadline = tokio::time::sleep(Duration::from_secs(30));
        tokio::pin!(deadline);
        loop {
            if run.is_none() && delivery_id.is_null() {
                let r = self
                    .db
                    .acknowledged(id, plan.clone(), started.as_ref().map(|s| s.ticket.clone()))
                    .await?;
                run = Some(r);
                self.hub.start_call(id, r);
                if let Some(first) = started.take() {
                    let _ = first.tx.send(Ok(true));
                }
            }
            let frame = tokio::select! {
            biased;
            _=c.stop.cancelled()=>{
            let _=tokio::time::timeout(Duration::from_millis(300),process.send(json!({"type":"cancel"}))).await;
            return Err(Conflict)
            }
            _=&mut deadline,if run.is_none()=>return Err(Conflict),
            _=c.pause.cancelled(),if !paused=>{
            paused=true;
            if plan["config"]["capabilities"]["soft_pause"]==true{send(process.as_mut(),c,json!({"type":"pause"})).await?;}
            continue
            }
            _=c.input.notified(),if can_steer&&run.is_some()&&!paused&&steering.is_none()=>{
             if let Some(mut next)=self.db.candidate(id).await?&&next["ids"][0].is_string(){
             let mut message=delivery(&next,true)?;
             message["type"]=json!("steer");
             next["history"].take();
             if self.db.steer(id,run.ok_or(Conflict)?,next.clone(),false).await.is_ok(){
             self.dispatch(id,process.as_mut(),c,message).await?;
             steering=Some(next);
             }
             }
             continue
            }
            event=process.next()=>event.ok_or(if run.is_some(){Storage}else{DeliveryUnknown})?
            };
            if frame["type"] == "message" && frame["role"] == "user" {
                if let Some(next) = steering.as_ref()
                    && frame["delivery_id"] == next["ids"][0]
                {
                    self.db
                        .steer(
                            id,
                            run.ok_or(Conflict)?,
                            steering.take().ok_or(Storage)?,
                            true,
                        )
                        .await?;
                    self.changed(id);
                    continue;
                }
                if frame["delivery_id"] != delivery_id {
                    return Err(Conflict);
                }
                if run.is_none() {
                    let r = self
                        .db
                        .acknowledged(id, plan.clone(), started.as_ref().map(|s| s.ticket.clone()))
                        .await?;
                    run = Some(r);
                    self.hub.start_call(id, r);
                    if let Some(first) = started.take() {
                        let _ = first.tx.send(Ok(true));
                    }
                    self.changed(id)
                }
                continue;
            }
            let r = run.ok_or(Conflict)?;
            if frame["type"] == "delta" {
                self.hub.append_delta(
                    id,
                    r,
                    frame["part_index"].as_u64().unwrap_or(0) as u32,
                    "text",
                    frame["text"].as_str().ok_or(Invalid)?,
                );
                continue;
            }
            if frame["type"]=="tool_call"{
             if calls.iter().any(|p|p["source_event_id"]==frame["source_event_id"]){continue}
             if calls.len()>=16||!frame["source_event_id"].is_string(){return Err(Invalid)}
             calls.push(frame);continue
            }
            if !calls.is_empty()&&frame["type"]!="session_ref"{
                flush(&self.db,id,r,&mut calls).await?;
                self.changed(id)
            }
            let terminal = matches!(frame["type"].as_str(), Some("done" | "error"));
            let success = frame["type"] == "done";
            if terminal{process.terminate().await.ok_or(Storage)?;}
            self.db.frame(id, r, frame).await?;
            self.changed(id);
            if terminal {

                if success {
                    return Ok(());
                }
                return Err(Storage);
            }
        }
        }.await;
        let _ = process.terminate().await;
        if let Some(r) = run {
            if !calls.is_empty() {
                flush(&self.db, id, r, &mut calls).await?
            }
            self.hub.clear_call(id, r, true)
        }
        outcome
    }
}
async fn flush(db: &Ledger, id: EntryId, r: RunId, calls: &mut Vec<V>) -> Result<()> {
    let event = calls[0]["source_event_id"].clone();
    db.frame(id,r,json!({"type":"message","role":"assistant","parts":std::mem::take(calls),"source_event_id":event})).await
}
