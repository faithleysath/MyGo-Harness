mod external;
mod remote;
mod space;
mod tools;
use futures_util::StreamExt;
use mygo_events::Hub;
use mygo_foundation::id::*;
use mygo_ports::{Driver, Failure};
use mygo_state::{Command as Op, ControlTicket, Error::*, Ledger, Query, Result};
use serde_json::{Value as V, json};
pub use space::environment;
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, Semaphore};
use tokio_util::sync::CancellationToken;
use tools::Worker;

struct Pending {
    args: V,
    result: tokio::sync::watch::Receiver<Option<Result<V>>>,
}
struct Starting {
    ticket: ControlTicket,
    tx: tokio::sync::oneshot::Sender<Result<bool>>,
}
struct Control {
    pause: CancellationToken,
    stop: CancellationToken,
    source: mygo_ports::Source,
    ended: CancellationToken,
    input: Notify,
    requested: AtomicBool,
}
struct Background {
    branch: EntryId,
    cancel: CancellationToken,
    ended: CancellationToken,
}
pub struct Engine {
    db: Ledger,
    pub hub: Hub,
    net: Arc<dyn mygo_ports::Network>,
    external: Arc<dyn mygo_ports::External>,
    #[cfg(unix)]
    transfers: remote::Transfers,
    claims: Mutex<HashMap<EntryId, std::time::Instant>>,
    driver: Arc<dyn Driver>,
    actions: fn(&str) -> V,
    active: Mutex<HashMap<EntryId, Arc<Control>>>,
    tasks: Mutex<HashMap<JobId, Background>>,
    pool: mygo_sandbox::Pool<Worker>,
    slots: Arc<Semaphore>,
    background: Arc<Semaphore>,
    controls: tokio::sync::Mutex<()>,
    pending: Mutex<HashMap<String, Pending>>,
    http: reqwest::Client,
}
impl Engine {
    pub fn new(
        db: Ledger,
        hub: Hub,
        driver: impl Driver + 'static,
        actions: fn(&str) -> V,
        net: Arc<dyn mygo_ports::Network>,
        external: impl mygo_ports::External + 'static,
    ) -> std::io::Result<Arc<Self>> {
        Ok(Arc::new(Self {
            db,
            hub,
            driver: Arc::new(driver),
            actions,
            net,
            external: Arc::new(external),
            claims: Default::default(),
            #[cfg(unix)]
            transfers: Default::default(),
            active: Mutex::default(),
            tasks: Mutex::default(),
            pool: mygo_sandbox::Pool::new(2)?,
            slots: Arc::new(Semaphore::new(32)),
            background: Arc::new(Semaphore::new(28)), // Keep four JS slots for foreground calls.
            controls: tokio::sync::Mutex::new(()),
            pending: Mutex::default(),
            http: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(60))
                .build()
                .map_err(std::io::Error::other)?,
        }))
    }
    pub async fn actions(&self, id: EntryId) -> Result<V> {
        let e = self.db.query(Query::Entry, json!({"id":id})).await?;
        let mut actions = (self.actions)(e["extType"].as_str().unwrap_or_default());
        if let Some((package, local)) = e["extType"].as_str().and_then(|t| t.split_once('/'))
            && package != "mygo"
            && let Some(items) = self.db.extensions().await?.as_array()
            && let Some(types) = items
                .iter()
                .find(|m| m["id"] == package && m["enabled"] == true)
                .and_then(|m| m["types"].as_array())
            && let Some(names) = types
                .iter()
                .find(|t| t["local_type"] == local && t["kind"] == e["kind"])
                .and_then(|t| t["actions"].as_array())
        {
            actions = V::Array(names.iter().map(|a| a["name"].clone()).collect());
        }
        if e["extType"] != "mygo/annotations" && !self.db.structural(id).await? {
            if e["extType"] != "mygo/branch" {
                actions
                    .as_array_mut()
                    .ok_or(Storage)?
                    .extend(["events.subscribe", "events.unsubscribe", "events.emit"].map(V::from));
            }
            for op in ["list", "add", "update", "remove"] {
                actions
                    .as_array_mut()
                    .ok_or(Storage)?
                    .push(json!(format!("annotations.{op}")))
            }
        }
        Ok(actions)
    }
    pub fn occupied(&self, id: EntryId) -> bool {
        self.current(id).is_some()
            || self
                .claims
                .lock()
                .unwrap()
                .get(&id)
                .is_some_and(|t| t.elapsed() < Duration::from_secs(5))
    }
    pub async fn delete(&self, args: V, key: String) -> Result<V> {
        let entry = self.db.query(Query::Stat, args.clone()).await?;
        let id = entry["entryId"]
            .as_str()
            .ok_or(Invalid)?
            .parse()
            .map_err(|_| Invalid)?;
        self.claim(id).await?;
        let result = self.db.execute(Op::Delete, args, key).await;
        self.release(id);
        result
    }
    pub async fn claim(&self, id: EntryId) -> Result<()> {
        {
            let mut claims = self.claims.lock().unwrap();
            claims.retain(|_, t| t.elapsed() < Duration::from_secs(5));
            if claims.insert(id, std::time::Instant::now()).is_some() {
                return Err(Conflict);
            }
        }
        let result = tokio::time::timeout(
            Duration::from_secs(3),
            futures_util::future::join_all(
                self.net
                    .connected()
                    .into_iter()
                    .map(|p| self.net.request(p, json!({"op":"occupied","id":id}))),
            ),
        )
        .await;
        if !result.is_ok_and(|a| a.iter().all(|x| x.as_ref() == Some(&V::Bool(false)))) {
            self.release(id);
            return Err(Conflict);
        }
        Ok(())
    }
    pub fn release(&self, id: EntryId) {
        self.claims.lock().unwrap().remove(&id);
    }
    fn current(&self, id: EntryId) -> Option<Arc<Control>> {
        self.active.lock().unwrap().get(&id).cloned()
    }
    fn input(&self, id: EntryId) {
        if let Some(c) = self.current(id) {
            c.input.notify_waiters()
        }
    }
    fn changed(&self, id: EntryId) {
        self.hub.publish_branch(id, "branch.changed", V::Null)
    }
    pub async fn call_from(
        self: &Arc<Self>,
        id: EntryId,
        args: V,
        key: String,
        source: mygo_ports::Source,
    ) -> Result<V> {
        if source.revoked.is_cancelled() {
            return Err(Forbidden);
        }
        let action = args["action"].as_str().ok_or(Invalid)?;
        if action == "annotations.list" {
            return self.db.annotations(id).await;
        }
        if action.starts_with("events.") {
            if source.node != self.net.local_id() || source.epoch != 0 {
                return Err(Forbidden);
            }
            if action == "events.emit" {
                let (target, receipt, wake) = self.db.event(id, args).await?;
                self.input(target);
                self.changed(target);
                if wake
                    && self.current(target).is_none()
                    && let Ok(command) = CommandId::new()
                    && self.claim(target).await.is_ok()
                {
                    let engine = self.clone();
                    tokio::spawn(async move {
                        let _ = engine
                            .control(
                                target,
                                json!({"id":target,"action":"start","wakeSource":id}),
                                command.to_string(),
                                source,
                            )
                            .await;
                        engine.release(target);
                    });
                }
                return Ok(receipt);
            }
            return self.db.execute(Op::Call, args, key).await;
        }
        if !action.starts_with("annotations.") {
            let e = self.db.query(Query::Entry, json!({"id":id})).await?;
            if e["extType"]
                .as_str()
                .is_some_and(|x| !x.starts_with("mygo/"))
            {
                return self.extension(id, args, key, source).await;
            }
        }
        if action.starts_with("annotations.")
            || matches!(action, "place" | "move" | "remove" | "link" | "unlink")
        {
            return self.db.execute(Op::Call, args, key).await;
        }
        if !matches!(action, "start" | "pause" | "stop") {
            let enqueue = action == "enqueue";
            let receipt = if enqueue {
                if let Some(prior) = self.db.enqueue_receipt(&args, key.clone()).await? {
                    return Ok(prior);
                }
                let refs = self.references(id, &args, source).await?;
                self.db.enqueue(args, key, refs).await?
            } else {
                self.db.execute(Op::Call, args, key).await?
            };
            if enqueue {
                self.input(id)
            }
            self.changed(id);
            return Ok(receipt);
        }
        let mut result = {
            let mut pending = self.pending.lock().unwrap();
            if let Some(first) = pending.get(&key) {
                if first.args != args {
                    return Err(Conflict);
                }
                first.result.clone()
            } else {
                let (tx, rx) = tokio::sync::watch::channel(None);
                pending.insert(
                    key.clone(),
                    Pending {
                        args: args.clone(),
                        result: rx.clone(),
                    },
                );
                let engine = self.clone();
                tokio::spawn(async move {
                    let claim = args["action"] == "start" && engine.current(id).is_none();
                    let outcome = if claim && engine.claim(id).await.is_err() {
                        Err(Conflict)
                    } else {
                        let result = engine.control(id, args, key.clone(), source).await;
                        if claim {
                            engine.release(id)
                        }
                        result
                    };
                    let mut pending = engine.pending.lock().unwrap();
                    tx.send_replace(Some(outcome));
                    pending.remove(&key);
                });
                rx
            }
        };
        result.changed().await.map_err(|_| Storage)?;
        result.borrow_and_update().clone().ok_or(Storage)?
    }
    async fn control(
        self: &Arc<Self>,
        id: EntryId,
        args: V,
        key: String,
        source: mygo_ports::Source,
    ) -> Result<V> {
        // Serialize admission through registration only, never through execution or cancellation.
        let gate = self.controls.lock().await;
        if source.revoked.is_cancelled() {
            return Err(Forbidden);
        }
        let start = args["action"] == "start";
        let stop = args["action"] == "stop";
        let admission = if start {
            let active = self.active.lock().unwrap();
            if args["node"].as_str().is_some_and(|n| n != "local") {
                Err(Invalid)
            } else if let Some(prev) = active.get(&id) {
                if prev.pause.is_cancelled() {
                    Err(Conflict)
                } else {
                    Ok(true)
                }
            } else if active.len() >= 32 {
                Err(Limit)
            } else {
                Ok(false)
            }
        } else {
            Ok(false)
        };
        let (mut receipt, ticket) = self.db.control(args, key, admission).await?;
        let Some(ticket) = ticket else {
            return Ok(receipt);
        };
        if start {
            if receipt["running"] != true {
                return self.db.confirm(id, ticket, receipt).await;
            }
            if source.revoked.is_cancelled() {
                return Err(Forbidden);
            }
            let c = Arc::new(Control {
                stop: source.revoked.child_token(),
                source,
                pause: Default::default(),
                ended: Default::default(),
                input: Default::default(),
                requested: Default::default(),
            });
            let existing = {
                let mut active = self.active.lock().unwrap();
                if let Some(prev) = active.get(&id) {
                    prev.requested.store(true, Ordering::Release);
                    true
                } else {
                    active.insert(id, c.clone());
                    false
                }
            };
            if existing {
                return self.db.confirm(id, ticket, receipt).await;
            }
            drop(gate);
            let engine = self.clone();
            let (tx, rx) = tokio::sync::oneshot::channel();
            let first = ticket.clone();
            tokio::spawn(async move {
                let mut started = Some(Starting { ticket: first, tx });
                let result = loop {
                    let outcome = engine.drive(id, &c, &mut started).await;
                    let status = if c.stop.is_cancelled() {
                        "cancelled"
                    } else {
                        "error"
                    };
                    let cleanup = engine.db.end(id, status).await;
                    let result = outcome.and(cleanup);
                    let mut active = engine.active.lock().unwrap();
                    // A start racing the final empty read must not strand a new delivery.
                    if result.is_ok()
                        && !c.pause.is_cancelled()
                        && c.requested.swap(false, Ordering::AcqRel)
                    {
                        continue;
                    }
                    active.remove(&id);
                    break result;
                };
                c.ended.cancel();
                engine.hub.publish_branch(
                    id,
                    "branch.idle",
                    json!({"error":result.is_err()&&!c.stop.is_cancelled()}),
                );
                if let Some(first) = started {
                    let _ = first.tx.send(result.map(|_| false));
                }
            });
            if rx.await.map_err(|_| Storage)?? {
                return Ok(receipt);
            }
            receipt = json!({"running":false});
        } else {
            let current = self.current(id);
            if let Some(c) = &current {
                c.pause.cancel();
                if stop {
                    c.stop.cancel()
                }
            }
            drop(gate);
            if stop {
                if let Some(c) = current {
                    c.ended.cancelled().await
                }
                let waits = self
                    .tasks
                    .lock()
                    .unwrap()
                    .values()
                    .filter(|t| t.branch == id)
                    .map(|t| {
                        t.cancel.cancel();
                        t.ended.clone()
                    })
                    .collect::<Vec<_>>();
                for t in waits {
                    t.cancelled().await
                }
            }
            self.changed(id);
        }
        self.db.confirm(id, ticket, receipt).await
    }
    async fn drive(
        self: &Arc<Self>,
        id: EntryId,
        c: &Arc<Control>,
        started: &mut Option<Starting>,
    ) -> Result<()> {
        if c.source.revoked.is_cancelled() || c.stop.is_cancelled() || c.pause.is_cancelled() {
            return Ok(());
        }
        let mut previous = None;
        let mut conflicts = 0;
        for _ in 0..128 {
            if c.pause.is_cancelled() {
                return Ok(());
            }
            c.requested.store(false, Ordering::Release);
            let Some(mut plan) = self.db.candidate(id).await? else {
                return Ok(());
            };
            if c.stop.is_cancelled() {
                return Err(Forbidden);
            }
            if plan["config"]["driver"].is_string() {
                return self.external(id, c, started, plan).await;
            }
            let driver = self.driver.clone();
            let (mut plan2, wire) = tokio::task::spawn_blocking(move || {
                let wire = driver.compile(&plan);
                plan["history"].take();
                (plan, wire)
            })
            .await
            .map_err(|_| Storage)?;
            let wire = wire.ok_or(Limit)?;
            let mut attempt = 1;
            let (rid, done, parts) = loop {
                if c.pause.is_cancelled() {
                    return Ok(());
                }
                let (run, input) = match self
                    .db
                    .begin(
                        id,
                        plan2.clone(),
                        attempt,
                        previous,
                        started.as_ref().map(|s| s.ticket.clone()),
                    )
                    .await
                {
                    Ok(x) => x,
                    Err(Conflict) if attempt == 1 && conflicts < 3 => {
                        conflicts += 1;
                        break (None, false, vec![]);
                    }
                    Err(e) => return Err(e),
                };
                conflicts = 0;
                previous = Some(run);
                plan2["head"] = json!(input);
                plan2["ids"] = json!([]);
                if let Some(first) = started.take() {
                    let _ = first.tx.send(Ok(true));
                }
                self.changed(id);
                self.hub.start_call(id, run);
                let request =
                    self.driver
                        .request(id.as_str(), run.as_str(), &plan2["config"], wire.clone());
                let response =
                    tokio::select! {biased;_=c.stop.cancelled()=>None,r=request=>Some(r)};
                let Some(Ok(answer)) = response else {
                    self.hub.clear_call(id, run, true);
                    if matches!(response, Some(Err(Failure::Transient))) && attempt < 3 {
                        tokio::select! {_=c.pause.cancelled()=>return Ok(()),_=tokio::time::sleep(Duration::from_millis(200*attempt as u64))=>{}}
                        attempt += 1;
                        continue;
                    }
                    return Err(Storage);
                };
                let parts = answer.body["parts"]
                    .as_array()
                    .ok_or(Invalid)?
                    .iter()
                    .filter(|p| p["type"] == "tool_call")
                    .cloned()
                    .collect::<Vec<_>>();
                let saved = self
                    .db
                    .assistant(id, run, input, answer.body, answer.usage)
                    .await;
                self.hub.clear_call(id, run, true);
                let (a, done) = saved?;
                self.changed(id);
                break (Some((run, a)), done, parts);
            };
            let Some((run, a)) = rid else { continue };
            if !done {
                let mut group = futures_util::stream::FuturesUnordered::new();
                for part in parts {
                    group.push(self.tool(id, run, a, part, c.clone()))
                }
                let mut result = Ok(());
                while let Some(r) = group.next().await {
                    result = result.and(r)
                }
                result?;
            }
        }
        Err(Limit)
    }
}
