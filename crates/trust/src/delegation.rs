use crate::{Error, Result};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AccessScope {
    pub origin_node_id: String,
    pub hop: u8,
    pub deadline_ms: Option<i64>,
    #[serde(skip)]
    direct_admin: bool,
    depth: u8,
}
impl AccessScope {
    pub fn direct(node: &str) -> Self {
        Self {
            origin_node_id: node.into(),
            hop: 0,
            deadline_ms: None,
            direct_admin: true,
            depth: 0,
        }
    }
    pub fn remote(caller: &str) -> Self {
        Self {
            hop: 1,
            direct_admin: false,
            ..Self::direct(caller)
        }
    }
    pub fn delegated(&self) -> Result<Self> {
        self.check()?;
        if self.depth >= 4 {
            return Err(Error::forbidden("recursion limit exceeded"));
        }
        Ok(Self {
            depth: self.depth + 1,
            direct_admin: false,
            ..self.clone()
        })
    }
    pub fn forwarded(mut self, caller: &str) -> Result<Self> {
        if self.hop != 0 || self.origin_node_id != caller {
            return Err(Error::forbidden("invalid forwarding origin or hop"));
        }
        self.hop = 1;
        self.direct_admin = false;
        self.check()?;
        Ok(self)
    }
    pub fn is_delegated(&self) -> bool {
        self.depth > 0
    }
    pub fn is_remote(&self) -> bool {
        self.hop != 0
    }
    pub fn require_local_admin(&self) -> Result<()> {
        if !self.direct_admin || self.is_remote() {
            return Err(Error::forbidden("direct local administrator required"));
        }
        self.check()
    }
    pub fn check(&self) -> Result<()> {
        if self.hop > 1
            || self.depth > 4
            || self
                .deadline_ms
                .is_some_and(|d| d <= mygo_base::utc::now_ms())
        {
            return Err(Error::forbidden("expired or invalid access scope"));
        }
        Ok(())
    }
}
