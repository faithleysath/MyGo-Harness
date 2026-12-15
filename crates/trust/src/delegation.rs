use crate::{
    Error, Result,
    acl::{CapPrimitives, LocalCapCeiling},
};
use mygo_tools::CapPrimitive;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum OriginPrincipal {
    LocalAdmin,
    RemoteNode { node_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DelegationContext {
    pub origin: OriginPrincipal,
    pub target_node_id: String,
    pub effective_caps: CapPrimitives,
    pub can_exec_run: bool,
    #[serde(skip)]
    direct_admin: bool,
    recursion_depth: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    additional_origins: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    fixed_target: Option<String>,
}

impl DelegationContext {
    pub fn direct(node_id: &str, ceiling: &LocalCapCeiling) -> Self {
        Self {
            origin: OriginPrincipal::LocalAdmin,
            target_node_id: node_id.to_owned(),
            effective_caps: ceiling.allowed_provide.clone(),
            can_exec_run: true,
            direct_admin: true,
            fixed_target: None,
            recursion_depth: 0,
            deadline_ms: None,
            additional_origins: Vec::new(),
        }
    }

    pub fn remote(caller: &str, target: &str, ceiling: &LocalCapCeiling) -> Self {
        Self {
            origin: OriginPrincipal::RemoteNode {
                node_id: caller.to_owned(),
            },
            target_node_id: target.to_owned(),
            effective_caps: ceiling.remote.caps.intersect(&ceiling.allowed_provide),
            can_exec_run: ceiling.remote.run_ai,
            direct_admin: false,
            fixed_target: None,
            recursion_depth: 0,
            deadline_ms: None,
            additional_origins: Vec::new(),
        }
    }
    pub fn narrow(&self, caps: &CapPrimitives, deadline_ms: Option<i64>) -> Result<Self> {
        if self.recursion_depth >= 4 {
            return Err(Error::bad("delegation recursion depth limit exceeded"));
        }
        let mut next = self.clone();
        next.effective_caps = self.effective_caps.intersect(caps);
        next.direct_admin = false;
        next.recursion_depth += 1;
        next.deadline_ms = self.deadline_ms.into_iter().chain(deadline_ms).min();
        Ok(next)
    }
    pub fn intersect(&mut self, other: &Self) -> Result<()> {
        if self.target_node_id != other.target_node_id {
            return Err(Error::forbidden("delegation target mismatch"));
        }
        if let Some(target) = &other.fixed_target {
            self.fix_target(target)?;
        }
        if let OriginPrincipal::RemoteNode { node_id } = &other.origin {
            if !self.is_remote() {
                self.origin = other.origin.clone();
            } else if self.origin != other.origin && !self.additional_origins.contains(node_id) {
                self.additional_origins.push(node_id.clone());
            }
        }
        for node in &other.additional_origins {
            if !self.additional_origins.contains(node) {
                self.additional_origins.push(node.clone());
            }
        }
        if self.additional_origins.len() > 32 {
            return Err(Error::bad("too many delegation contributors"));
        }
        self.effective_caps = self.effective_caps.intersect(&other.effective_caps);
        self.can_exec_run &= other.can_exec_run;
        self.direct_admin &= other.direct_admin;
        self.deadline_ms = self.deadline_ms.into_iter().chain(other.deadline_ms).min();
        self.recursion_depth = self.recursion_depth.max(other.recursion_depth);
        Ok(())
    }
    pub fn fix_target(&mut self, target: &str) -> Result<()> {
        if self.fixed_target.as_deref().is_some_and(|id| id != target) {
            return Err(Error::forbidden("delegation target mismatch"));
        }
        self.fixed_target = Some(target.to_owned());
        Ok(())
    }

    pub fn origins(&self) -> impl Iterator<Item = &str> {
        let origin = match &self.origin {
            OriginPrincipal::LocalAdmin => None,
            OriginPrincipal::RemoteNode { node_id } => Some(node_id),
        };
        origin
            .into_iter()
            .chain(&self.additional_origins)
            .map(String::as_str)
    }

    pub fn validate_chain(&self) -> Result<()> {
        if self.recursion_depth > 4 || self.additional_origins.len() > 32 {
            return Err(Error::forbidden("invalid delegation chain"));
        }
        Ok(())
    }

    pub fn is_remote(&self) -> bool {
        matches!(self.origin, OriginPrincipal::RemoteNode { .. })
    }
    pub fn require_local_admin(&self) -> Result<()> {
        if self.direct_admin && self.origin == OriginPrincipal::LocalAdmin {
            Ok(())
        } else {
            Err(Error::forbidden("direct local administrator required"))
        }
    }
    pub fn require_cap(&self, prim: CapPrimitive) -> Result<()> {
        if self.effective_caps.allows(prim) {
            Ok(())
        } else {
            Err(Error::forbidden(format!(
                "{} capability denied",
                prim.as_str()
            )))
        }
    }
    pub fn require_exec(&self) -> Result<()> {
        if self.can_exec_run {
            Ok(())
        } else {
            Err(Error::forbidden("remote execution disabled"))
        }
    }
    pub fn require_target(&self, node_id: &str) -> Result<()> {
        if self.target_node_id != node_id
            || self.fixed_target.as_deref().is_some_and(|t| t != node_id)
        {
            return Err(Error::forbidden("delegation target mismatch"));
        }
        Ok(())
    }

    pub fn try_local_fast_path(&mut self, ceiling: &LocalCapCeiling) -> bool {
        if !self.is_remote()
            && self.fixed_target.is_none()
            && self.additional_origins.is_empty()
            && self
                .deadline_ms
                .is_none_or(|d| d > mygo_base::utc::now_ms())
        {
            self.effective_caps = self.effective_caps.intersect(&ceiling.allowed_provide);
            return true;
        }
        false
    }
}
