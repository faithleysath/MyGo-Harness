use super::MAX_SELECTOR_NODES;
use crate::native_ops::CapPrimitive;
use crate::{Error, Result, cluster::crypto::is_valid_node_id};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AclPreset {
    Admin,
    Member,
    Worker,
    Observer,
    Custom,
}

impl AclPreset {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::Member => "member",
            Self::Worker => "worker",
            Self::Observer => "observer",
            Self::Custom => "custom",
        }
    }

    pub fn from_str_name(s: &str) -> Self {
        match s {
            "admin" => Self::Admin,
            "member" => Self::Member,
            "worker" => Self::Worker,
            "observer" => Self::Observer,
            _ => Self::Custom,
        }
    }

    pub fn default_acl(self) -> NodeAcl {
        match self {
            Self::Admin | Self::Member => NodeAcl::full_member(),
            Self::Worker => NodeAcl::worker(),
            Self::Observer => NodeAcl::observer(),
            Self::Custom => NodeAcl::worker(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataScopes {
    pub catalog_read: bool,
    pub catalog_write: bool,
    pub secrets_read: bool,
    pub secrets_write: bool,
    pub sessions_read: bool,
    pub sessions_write: bool,
}

impl DataScopes {
    pub fn intersect(&self, other: &Self) -> Self {
        Self {
            catalog_read: self.catalog_read && other.catalog_read,
            catalog_write: self.catalog_write && other.catalog_write,
            secrets_read: self.secrets_read && other.secrets_read,
            secrets_write: self.secrets_write && other.secrets_write,
            sessions_read: self.sessions_read && other.sessions_read,
            sessions_write: self.sessions_write && other.sessions_write,
        }
    }
    pub fn full() -> Self {
        Self {
            catalog_read: true,
            catalog_write: true,
            secrets_read: true,
            secrets_write: true,
            sessions_read: true,
            sessions_write: true,
        }
    }

    pub fn none() -> Self {
        Self::default()
    }

    pub fn observer() -> Self {
        Self {
            catalog_read: true,
            catalog_write: false,
            secrets_read: false,
            secrets_write: false,
            sessions_read: true,
            sessions_write: false,
        }
    }

    pub fn read_mask(&self) -> i64 {
        let mut mask = 0i64;
        if self.catalog_read {
            mask |= 1 << 0;
        }
        if self.secrets_read {
            mask |= 1 << 1;
        }
        if self.sessions_read {
            mask |= 1 << 2;
        }
        mask
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecScopes {
    pub control: bool,
    pub run: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapPrimitives {
    pub fs: bool,
    pub http: bool,
    pub proc: bool,
    pub mcp: bool,
    pub mygo_api: bool,
    pub ext: bool,
}

impl CapPrimitives {
    pub fn all() -> Self {
        Self {
            fs: true,
            http: true,
            proc: true,
            mcp: true,
            mygo_api: true,
            ext: true,
        }
    }

    pub fn worker_default() -> Self {
        Self {
            fs: true,
            http: true,
            proc: true,
            mcp: true,
            mygo_api: false,
            ext: true,
        }
    }

    pub fn none() -> Self {
        Self::default()
    }

    pub fn allows(&self, prim: CapPrimitive) -> bool {
        match prim {
            CapPrimitive::Fs => self.fs,
            CapPrimitive::Http => self.http,
            CapPrimitive::Proc => self.proc,
            CapPrimitive::Mcp => self.mcp,
            CapPrimitive::MygoApi => self.mygo_api,
            CapPrimitive::Ext => self.ext,
        }
    }

    pub fn intersect(&self, other: &Self) -> Self {
        Self {
            fs: self.fs && other.fs,
            http: self.http && other.http,
            proc: self.proc && other.proc,
            mcp: self.mcp && other.mcp,
            mygo_api: self.mygo_api && other.mygo_api,
            ext: self.ext && other.ext,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeSelectorMode {
    None,
    Any,
    Nodes,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeSelector {
    pub mode: NodeSelectorMode,
    #[serde(default)]
    pub nodes: Vec<String>,
}

impl NodeSelector {
    pub fn none() -> Self {
        Self {
            mode: NodeSelectorMode::None,
            nodes: Vec::new(),
        }
    }

    pub fn any() -> Self {
        Self {
            mode: NodeSelectorMode::Any,
            nodes: Vec::new(),
        }
    }

    pub(crate) fn intersect(&self, other: &Self) -> Self {
        match (self.mode, other.mode) {
            (NodeSelectorMode::None, _) | (_, NodeSelectorMode::None) => Self::none(),
            (NodeSelectorMode::Any, _) => other.clone(),
            (_, NodeSelectorMode::Any) => self.clone(),
            (NodeSelectorMode::Nodes, NodeSelectorMode::Nodes) => Self {
                mode: NodeSelectorMode::Nodes,
                nodes: self
                    .nodes
                    .iter()
                    .filter(|n| other.matches(n))
                    .cloned()
                    .collect(),
            },
        }
    }
    pub fn matches(&self, node_id: &str) -> bool {
        match self.mode {
            NodeSelectorMode::None => false,
            NodeSelectorMode::Any => true,
            NodeSelectorMode::Nodes => self.nodes.iter().any(|n| n == node_id),
        }
    }

    pub fn validate(&self) -> Result<()> {
        match self.mode {
            NodeSelectorMode::None | NodeSelectorMode::Any => {
                if !self.nodes.is_empty() {
                    return Err(Error::bad(
                        "node selector 'nodes' list is only valid when mode is 'nodes'",
                    ));
                }
            }
            NodeSelectorMode::Nodes => {
                if self.nodes.len() > MAX_SELECTOR_NODES {
                    return Err(Error::bad("node selector exceeds maximum entries"));
                }
                for id in &self.nodes {
                    if !is_valid_node_id(id) {
                        return Err(Error::bad(format!("invalid node_id in ACL selector: {id}")));
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapScopes {
    pub invoke_targets: NodeSelector,
    pub invoke_primitives: CapPrimitives,
    pub provide_callers: NodeSelector,
    pub provide_primitives: CapPrimitives,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeAcl {
    pub data: DataScopes,
    pub exec: ExecScopes,
    pub cap: CapScopes,
    pub allow_relay: bool,
}

impl NodeAcl {
    pub fn full_member() -> Self {
        Self {
            data: DataScopes::full(),
            exec: ExecScopes {
                control: true,
                run: true,
            },
            cap: CapScopes {
                invoke_targets: NodeSelector::any(),
                invoke_primitives: CapPrimitives::all(),
                provide_callers: NodeSelector::any(),
                provide_primitives: CapPrimitives::all(),
            },
            allow_relay: true,
        }
    }

    pub fn worker() -> Self {
        Self {
            data: DataScopes::none(),
            exec: ExecScopes {
                control: false,
                run: false,
            },
            cap: CapScopes {
                invoke_targets: NodeSelector::none(),
                invoke_primitives: CapPrimitives::none(),
                provide_callers: NodeSelector::any(),
                provide_primitives: CapPrimitives::worker_default(),
            },
            allow_relay: false,
        }
    }

    pub fn observer() -> Self {
        Self {
            data: DataScopes::observer(),
            exec: ExecScopes {
                control: false,
                run: false,
            },
            cap: CapScopes {
                invoke_targets: NodeSelector::none(),
                invoke_primitives: CapPrimitives::none(),
                provide_callers: NodeSelector::none(),
                provide_primitives: CapPrimitives::none(),
            },
            allow_relay: false,
        }
    }

    pub fn validate(&self) -> Result<()> {
        self.cap.invoke_targets.validate()?;
        self.cap.provide_callers.validate()?;
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct LocalCapCeiling {
    pub worker_mode: bool,
    pub allowed_provide: CapPrimitives,
}

impl Default for LocalCapCeiling {
    fn default() -> Self {
        Self {
            worker_mode: false,
            allowed_provide: CapPrimitives::all(),
        }
    }
}

impl LocalCapCeiling {
    pub fn apply_to_self_acl(&self, acl: &NodeAcl) -> NodeAcl {
        let mut out = acl.clone();
        out.cap.provide_primitives = out.cap.provide_primitives.intersect(&self.allowed_provide);
        if self.worker_mode {
            out.data = DataScopes::none();
            out.exec = ExecScopes {
                control: false,
                run: false,
            };
            out.cap.invoke_targets = NodeSelector::none();
            out.cap.invoke_primitives = CapPrimitives::none();
            out.cap.provide_primitives.mygo_api = false;
            out.allow_relay = false;
        }
        out
    }

    pub fn parse_deny_list(spec: &str) -> Result<CapPrimitives> {
        let mut allowed = CapPrimitives::all();
        for raw in spec.split(',') {
            let item = raw.trim().to_ascii_lowercase();
            if item.is_empty() {
                continue;
            }
            match item.as_str() {
                "fs" => allowed.fs = false,
                "http" => allowed.http = false,
                "proc" => allowed.proc = false,
                "mcp" => allowed.mcp = false,
                "mygo_api" | "mygo" => allowed.mygo_api = false,
                "ext" | "extensions" => allowed.ext = false,
                other => {
                    return Err(Error::bad(format!(
                        "unknown capability in --cap-deny: {other} (expected fs,http,proc,mcp,mygo_api,ext)"
                    )));
                }
            }
        }
        Ok(allowed)
    }
}

pub fn effective_remote_capabilities(
    caller_acl: &NodeAcl,
    target_acl: &NodeAcl,
    caller_node_id: &str,
    target_node_id: &str,
    target_ceiling: &LocalCapCeiling,
) -> CapPrimitives {
    let eff_target = target_ceiling.apply_to_self_acl(target_acl);
    if !caller_acl.cap.invoke_targets.matches(target_node_id)
        || !eff_target.cap.provide_callers.matches(caller_node_id)
    {
        return CapPrimitives::none();
    }
    caller_acl
        .cap
        .invoke_primitives
        .intersect(&eff_target.cap.provide_primitives)
}
