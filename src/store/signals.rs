#[derive(Default)]
pub struct CommitSignals {
    pub gov: bool,
    pub catalog: bool,
    pub graph: bool,
    pub peers_changed: bool,
    pub attachment_presence_changed: bool,
}

impl CommitSignals {
    pub fn stage_gov(&mut self) {
        self.gov = true;
    }

    pub fn stage_catalog(&mut self) {
        self.catalog = true;
    }

    pub fn stage_graph(&mut self) {
        self.graph = true;
    }

    pub fn stage_peers_changed(&mut self) {
        self.peers_changed = true;
    }

    pub fn merge(&mut self, other: Self) {
        self.gov |= other.gov;
        self.catalog |= other.catalog;
        self.graph |= other.graph;
        self.peers_changed |= other.peers_changed;
        self.attachment_presence_changed |= other.attachment_presence_changed;
    }

    pub fn take(&mut self) -> Self {
        std::mem::take(self)
    }

    pub fn clear(&mut self) {
        self.gov = false;
        self.catalog = false;
        self.graph = false;
        self.peers_changed = false;
        self.attachment_presence_changed = false;
    }
}
