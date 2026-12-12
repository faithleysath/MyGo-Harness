use super::{
    Branch, BranchId, BranchStatus, Db, Enqueued, ExternalEventInput, HistoryId, MessageId,
    PendingWake, Store, WakeDispatch, WakeSource, branch, tasks,
};
use crate::{Error, Result, id::InboxId};
use std::collections::{BTreeMap, HashMap};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

#[derive(Clone, Default)]
pub(crate) struct Control {
    pub soft: CancellationToken,
    pub hard: CancellationToken,
    pub run_gen: u64,
}

#[derive(Default)]
pub(crate) struct RuntimeState {
    pub(super) pending_wakes: HashMap<BranchId, PendingWake>,
    pub(super) active: HashMap<BranchId, Control>,
    pub(super) tasks: HashMap<MessageId, tasks::Task>,
    pub(super) capacity: tasks::Capacity,
    pub(super) task_counts: HashMap<BranchId, usize>,
    pub mcp: super::mcp::Connections,
    pub(super) wake_sequences: BTreeMap<BranchId, watch::Sender<u64>>,
    pub(super) wake_cleanup_after: Option<BranchId>,
    pub(super) branch_run_gen: HashMap<BranchId, u64>,
    pub(super) branch_reset_gen: HashMap<BranchId, u64>,
    pub(super) closing: bool,
}
impl RuntimeState {
    pub(super) fn run(&self, bid: BranchId) -> Option<&Control> {
        self.active.get(&bid)
    }
    pub(super) fn register_run(&mut self, bid: BranchId, control: Control) {
        self.active.insert(bid, control);
    }
    pub(super) fn finish_run(&mut self, bid: BranchId, generation: u64) -> bool {
        if let std::collections::hash_map::Entry::Occupied(entry) = self.active.entry(bid)
            && entry.get().run_gen == generation
        {
            entry.remove();
            return true;
        }
        false
    }
    pub(crate) fn active_branches(&self) -> impl ExactSizeIterator<Item = BranchId> + '_ {
        self.active.keys().copied()
    }
    fn force_stop_runs(&self) {
        for control in self.active.values() {
            control.hard.cancel();
        }
    }
    pub(super) fn wake_retry(&mut self, bid: BranchId, ticket: HistoryId) -> Option<bool> {
        self.pending_wakes
            .get_mut(&bid)
            .filter(|wake| wake.ticket == ticket)
            .map(|wake| std::mem::take(&mut wake.again))
    }
    pub(super) fn clear_wake(&mut self, bid: BranchId, ticket: Option<HistoryId>) {
        if let std::collections::hash_map::Entry::Occupied(entry) = self.pending_wakes.entry(bid)
            && ticket.is_none_or(|id| entry.get().ticket == id)
        {
            entry.remove();
        }
    }
    pub(super) fn has_wake(&self, bid: BranchId) -> bool {
        self.pending_wakes.contains_key(&bid)
    }
}

impl Db {
    pub(crate) async fn enqueue_event(
        &self,
        bid: BranchId,
        input: ExternalEventInput,
        principal: String,
        wake: bool,
        dispatch: WakeDispatch,
    ) -> Result<(bool, InboxId)> {
        self.write(
            move |tx| super::insert_external_event_as(tx, bid, input, &principal),
            move |s, saved| {
                let id = match saved {
                    Enqueued::Created(id) => id,
                    Enqueued::Existing(id) => return Ok((false, id)),
                };
                let ticket = HistoryId::Inbox(id);
                s.item_saved(bid, ticket)?;
                if wake {
                    s.wake_waiters(bid);
                    s.register_wake(&dispatch, bid, ticket, WakeSource::Inbox);
                }
                Ok((true, id))
            },
        )
        .await
    }
    pub(crate) async fn active_run(&self, bid: BranchId) -> Result<Option<Branch>> {
        self.call(move |s| {
            if s.runtime.run(bid).is_some() {
                let current = branch(&s.conn, bid)?;
                if current.status == BranchStatus::Pausing {
                    return Err(Error::conflict("branch is pausing"));
                }
                return Ok(Some(s.branch_view(current)));
            }
            Ok(None)
        })
        .await
    }
    pub(crate) async fn shutdown_runs(&self) -> Result<()> {
        self.call(|s| {
            s.runtime.closing = true;
            tasks::shutdown_tasks(s, false)?;
            for bid in s.runtime.active_branches().collect::<Vec<_>>() {
                request_pause(s, bid, false, "daemon shutting down")?;
            }
            Ok(())
        })
        .await
    }
    pub(crate) async fn force_stop_runs(&self) -> Result<()> {
        self.call(|s| {
            let result = tasks::shutdown_tasks(s, true);
            s.runtime.force_stop_runs();
            result
        })
        .await
    }
    pub(crate) async fn pause_local(&self, bid: BranchId, hard: bool) -> Result<Branch> {
        self.call(move |s| {
            let current = branch(&s.conn, bid)?;
            if current.status != BranchStatus::Paused {
                request_pause(s, bid, hard, "paused by user")?;
            } else if hard {
                s.stop_branch_tasks(bid);
                s.refresh_local_presence(bid);
            }
            Ok(s.branch_view(branch(&s.conn, bid)?))
        })
        .await
    }
}
fn request_pause(s: &mut Store, bid: BranchId, hard: bool, reason: &str) -> Result<()> {
    s.runtime.clear_wake(bid, None);
    if let Some(control) = s.runtime.run(bid).cloned() {
        if !control.soft.is_cancelled() {
            s.status(bid, "pausing", reason)?;
            control.soft.cancel();
        }
        if hard {
            control.hard.cancel();
            s.stop_branch_tasks(bid);
        }
    } else {
        s.status(bid, "paused", reason)?;
        if hard {
            s.stop_branch_tasks(bid);
        }
    }
    s.wake_waiters(bid);
    Ok(())
}

impl Store {
    pub(crate) fn forget_branch_run(&mut self, bid: BranchId) {
        self.runtime.wake_sequences.remove(&bid);
        self.bump_run_gen(bid);
        self.bump_reset_gen(bid);
    }
    pub(crate) fn reset_branch_run(&mut self, bid: BranchId) {
        self.stop_branch_tasks(bid);
        let view = self.bump_view_rev(bid);
        self.bump_reset_gen(bid);
        self.streams
            .publish_branch(bid, "branch.reset", serde_json::json!({"view":view}));
    }
}
