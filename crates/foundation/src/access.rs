use crate::{Error, Result};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AccessScope {
    pub origin_node_id: String,
    pub from_agent: bool,
    #[serde(skip)]
    pub peer_node_id: Option<String>,
    #[serde(skip)]
    direct_admin: bool,
}

impl AccessScope {
    pub fn direct(node: &str) -> Self {
        Self {
            origin_node_id: node.into(),
            from_agent: false,
            peer_node_id: None,
            direct_admin: true,
        }
    }

    pub fn remote(caller: &str) -> Self {
        Self::direct(caller).forwarded(caller)
    }

    pub fn forwarded(mut self, peer: &str) -> Self {
        self.direct_admin = false;
        self.peer_node_id = Some(peer.to_owned());
        self
    }

    pub fn for_agent(&self) -> Self {
        Self {
            from_agent: true,
            direct_admin: false,
            ..self.clone()
        }
    }

    pub fn require_local_admin(&self) -> Result<()> {
        if !self.direct_admin {
            return Err(Error::Forbidden(
                "direct local administrator required".into(),
            ));
        }
        Ok(())
    }
}
