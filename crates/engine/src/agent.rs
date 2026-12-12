mod execution;
use crate::{Engine, Error, Result, delegation};
use mygo_state::{
    plans::Selection,
    store::{RunAnchor, StartRun, WakeDispatch},
};
use mygo_trust::delegation::DelegationContext;
use mygo_types::{
    Branch,
    id::{BranchId, HistoryId},
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

/// A coordinator can retry this launch after a membership change. The intent,
/// review receipt and remote anchor stay bound to this branch and caller.
pub struct Start<'a> {
    engine: &'a Arc<Engine>,
    bid: BranchId,
    principal: String,
    selection: Selection,
    accepted: Option<Arc<AtomicBool>>,
    anchor: Option<RunAnchor>,
    ticket: Option<HistoryId>,
}
impl Engine {
    pub async fn start(
        self: &Arc<Self>,
        bid: BranchId,
        node: Option<String>,
        principal: String,
        selection: Selection,
    ) -> Result<Branch> {
        if selection.plan_id.is_some() && selection.preview_fingerprint.is_some() {
            return Err(Error::bad("specify plan_id or preview_fingerprint"));
        }
        let node = match node {
            Some(target) if selection.reviewed() => {
                self.db().require_review_target(target).await?;
                // Pin the local route. The name may change hands before coordination.
                None
            }
            other => other,
        };
        self.launch(bid, node, principal, selection, None).await
    }
    pub async fn start_remote(
        self: &Arc<Self>,
        bid: BranchId,
        principal: String,
        anchor: RunAnchor,
    ) -> Result<Branch> {
        self.launch(bid, None, principal, Selection::default(), Some(anchor))
            .await
    }
    async fn launch(
        self: &Arc<Self>,
        bid: BranchId,
        node: Option<String>,
        principal: String,
        selection: Selection,
        anchor: Option<RunAnchor>,
    ) -> Result<Branch> {
        self.capabilities()
            .checked_current()
            .await?
            .require_exec()?;
        let start = Start {
            engine: self,
            bid,
            principal,
            accepted: selection.reviewed().then(Arc::default),
            selection,
            anchor,
            ticket: None,
        };
        let result = if node.is_none() && self.presence.known_peer_count() == 0 {
            match start.local(true).await {
                Err(err) if err.is_membership_changed() => {
                    self.coordinator.start(&start, None).await?
                }
                other => other?,
            }
        } else {
            self.coordinator.start(&start, node).await?
        };
        if start
            .accepted
            .is_some_and(|receipt| !receipt.load(Ordering::Acquire))
        {
            return Err(Error::conflict("branch already running"));
        }
        Ok(result)
    }
    pub fn wake_dispatch(self: &Arc<Self>) -> WakeDispatch {
        // Queued VM jobs retain this callback. Only a committed start owns its worker.
        let engine = Arc::downgrade(self);
        Arc::new(move |bid, ticket| {
            if let Some(engine) = engine.upgrade() {
                engine.wake(bid, ticket)
            }
        })
    }
    fn wake(self: &Arc<Self>, bid: BranchId, ticket: HistoryId) {
        let engine = self.clone();
        self.workers.spawn(delegation::inherit(async move {
            let start = Start {
                engine: &engine,
                bid,
                principal: "inbox_wake".into(),
                ticket: Some(ticket),
                selection: Selection::default(),
                accepted: None,
                anchor: None,
            };
            loop {
                let result = engine.coordinator.start(&start, None).await;
                let stopping = engine.stopping.is_cancelled();
                if !matches!(
                    engine.db().finish_wake(bid, ticket, stopping, result).await,
                    Ok(true)
                ) {
                    break;
                }
            }
        }));
    }
}
impl Start<'_> {
    pub fn branch(&self) -> BranchId {
        self.bid
    }
    pub fn is_wake(&self) -> bool {
        self.ticket.is_some()
    }
    pub async fn outbound(&self) -> Result<DelegationContext> {
        if self.selection.reviewed() {
            return Err(Error::conflict(
                "reviewed plan must be sent on its originating node",
            ));
        }
        let ctx = self.engine.capabilities().checked_current().await?;
        if ctx.is_remote() {
            return Err(Error::forbidden("multi-hop execution is forbidden"));
        }
        ctx.require_exec()?;
        Ok(ctx)
    }
    pub async fn local(&self, verify_standalone: bool) -> Result<Branch> {
        let engine = self.engine;
        let bid = self.bid;
        engine
            .capabilities()
            .checked_current()
            .await?
            .require_exec()?;
        let db = engine.db();
        if self.is_wake() && engine.presence.remote_owner(bid).is_some() {
            return db.branch_view(bid).await;
        }
        let prepared = if self.selection.reviewed() {
            db.require_inactive_run(bid).await?;
            Some(mygo_state::plans::prepare(db, bid, &self.selection).await?)
        } else {
            None
        };
        let review_fingerprint = prepared.as_ref().map(|plan| plan.fingerprint().to_owned());
        let request = StartRun {
            bid,
            ticket: self.ticket,
            verify_standalone,
            prepared,
            principal: self.principal.clone(),
            accepted: self.accepted.clone(),
            anchor: self.anchor.clone(),
        };
        let worker = engine.clone();
        let result = db
            .start_run(request, move |run| {
                let tracker = worker.workers.clone();
                tracker.spawn(delegation::inherit(worker.run(run)));
            })
            .await;
        match (result, review_fingerprint) {
            (Err(err), Some(fp)) if mygo_state::plans::is_drift(&err) => {
                Err(mygo_state::plans::drift_details(db, bid, &fp, err).await)
            }
            (result, _) => result,
        }
    }
}
