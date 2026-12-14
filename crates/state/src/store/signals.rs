#[derive(Default)]
pub(crate) struct CommitSignals {
    pub gov: bool,
    pub catalog: bool,
    pub graph: bool,
    pub peers_changed: bool,
    pub attachment_presence_changed: bool,
    pub plan_staged: bool,
    pub retired: bool,
}

impl CommitSignals {
    pub(crate) fn stage_gov(&mut self) {
        self.gov = true;
    }

    pub(crate) fn stage_catalog(&mut self) {
        self.catalog = true;
    }

    pub(crate) fn stage_graph(&mut self) {
        self.graph = true;
    }

    pub(crate) fn stage_peers_changed(&mut self) {
        self.peers_changed = true;
    }

    pub(crate) fn merge(&mut self, other: Self) {
        self.gov |= other.gov;
        self.catalog |= other.catalog;
        self.graph |= other.graph;
        self.peers_changed |= other.peers_changed;
        self.attachment_presence_changed |= other.attachment_presence_changed;
        self.plan_staged |= other.plan_staged;
        self.retired |= other.retired;
    }

    pub(crate) fn take(&mut self) -> Self {
        std::mem::take(self)
    }

    pub(crate) fn clear(&mut self) {
        self.gov = false;
        self.catalog = false;
        self.graph = false;
        self.peers_changed = false;
        self.attachment_presence_changed = false;
        self.plan_staged = false;
        self.retired = false;
    }
}
