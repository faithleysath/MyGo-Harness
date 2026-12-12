use super::{BranchId, HistoryId, MessageId, PendingWake};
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
    pub tasks: HashMap<MessageId, crate::codemode::Task>,
    pub task_counts: HashMap<BranchId, usize>,
    pub mcp: crate::mcp::Connections,
    pub wake_sequences: BTreeMap<BranchId, watch::Sender<u64>>,
    pub(super) wake_cleanup_after: Option<BranchId>,
    pub branch_run_gen: HashMap<BranchId, u64>,
    pub branch_reset_gen: HashMap<BranchId, u64>,
    pub closing: bool,
}
impl RuntimeState {
    pub(crate) fn run(&self, bid: BranchId) -> Option<&Control> {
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
    pub(crate) fn force_stop_runs(&self) {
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
    pub(crate) fn clear_wake(&mut self, bid: BranchId, ticket: Option<HistoryId>) {
        if let std::collections::hash_map::Entry::Occupied(entry) = self.pending_wakes.entry(bid)
            && ticket.is_none_or(|id| entry.get().ticket == id)
        {
            entry.remove();
        }
    }
    pub(crate) fn has_wake(&self, bid: BranchId) -> bool {
        self.pending_wakes.contains_key(&bid)
    }
}
