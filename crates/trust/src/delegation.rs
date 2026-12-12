use crate::{
    Error, Result,
    acl::{self, CapPrimitives, DataScopes, LocalCapCeiling, NodeAcl},
};
use mygo_tools::CapPrimitive;
use mygo_types::id::BranchId;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum OriginPrincipal {
    LocalAdmin,
    RemoteNode { node_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum ActorKind {
    Direct,
    Codemode {
        branch_id: Option<BranchId>,
        run_id: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DelegationContext {
    pub origin: OriginPrincipal,
    actor: ActorKind,
    pub target_node_id: String,
    pub effective_caps: CapPrimitives,
    pub data_scopes: DataScopes,
    pub can_exec_control: bool,
    pub can_exec_run: bool,
    direct_admin: bool,
    recursion_depth: u8,
    pub deadline_ms: Option<i64>,
    #[serde(default)]
    additional_origins: Vec<String>,
    #[serde(default)]
    allowed_targets: Option<acl::NodeSelector>,
}

impl DelegationContext {
    pub fn direct(node_id: &str, ceiling: &LocalCapCeiling) -> Self {
        let acl = ceiling.apply_to_self_acl(&NodeAcl::full_member());
        Self {
            origin: OriginPrincipal::LocalAdmin,
            actor: ActorKind::Direct,
            target_node_id: node_id.to_owned(),
            effective_caps: acl.cap.provide_primitives,
            data_scopes: acl.data,
            can_exec_control: acl.exec.control,
            can_exec_run: acl.exec.run,
            direct_admin: true,
            allowed_targets: None,
            recursion_depth: 0,
            deadline_ms: None,
            additional_origins: Vec::new(),
        }
    }

    pub fn remote(
        caller: &str,
        target: &str,
        caller_acl: &NodeAcl,
        target_acl: &NodeAcl,
        ceiling: &LocalCapCeiling,
    ) -> Self {
        Self {
            origin: OriginPrincipal::RemoteNode {
                node_id: caller.to_owned(),
            },
            actor: ActorKind::Direct,
            target_node_id: target.to_owned(),
            effective_caps: acl::effective_remote_capabilities(
                caller_acl, target_acl, caller, target, ceiling,
            ),
            data_scopes: caller_acl.data.intersect(&target_acl.data),
            can_exec_control: caller_acl.exec.control,
            can_exec_run: target_acl.exec.run,
            direct_admin: false,
            allowed_targets: None,
            recursion_depth: 0,
            deadline_ms: None,
            additional_origins: Vec::new(),
        }
    }
    pub fn narrow(
        &self,
        actor: ActorKind,
        caps: &CapPrimitives,
        deadline_ms: Option<i64>,
    ) -> Result<Self> {
        if self.recursion_depth >= 4 {
            return Err(Error::bad("delegation recursion depth limit exceeded"));
        }
        let mut next = self.clone();
        next.actor = actor;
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
        if let Some(targets) = &other.allowed_targets {
            self.restrict_targets(targets)?;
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
        self.data_scopes = self.data_scopes.intersect(&other.data_scopes);
        self.can_exec_control &= other.can_exec_control;
        self.can_exec_run &= other.can_exec_run;
        self.direct_admin &= other.direct_admin;
        self.deadline_ms = self.deadline_ms.into_iter().chain(other.deadline_ms).min();
        self.recursion_depth = self.recursion_depth.max(other.recursion_depth);
        Ok(())
    }
    pub fn restrict_targets(&mut self, targets: &acl::NodeSelector) -> Result<()> {
        targets.validate()?;
        self.allowed_targets = Some(match self.allowed_targets.take() {
            None => targets.clone(),
            Some(current) => current.intersect(targets),
        });
        Ok(())
    }

    pub fn allowed_targets(&self) -> Option<&acl::NodeSelector> {
        self.allowed_targets.as_ref()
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
            return Err(Error::forbidden("invalid signed delegation chain"));
        }
        Ok(())
    }

    pub fn is_remote(&self) -> bool {
        matches!(self.origin, OriginPrincipal::RemoteNode { .. })
    }
    pub fn require_local_admin(&self) -> Result<()> {
        if self.direct_admin
            && self.origin == OriginPrincipal::LocalAdmin
            && self.actor == ActorKind::Direct
        {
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
        if self.can_exec_control && self.can_exec_run {
            Ok(())
        } else {
            Err(Error::forbidden("execution denied by node ACL"))
        }
    }
    pub fn require_target(&self, node_id: &str) -> Result<()> {
        if self.target_node_id != node_id
            || self
                .allowed_targets
                .as_ref()
                .is_some_and(|s| !s.matches(&self.target_node_id))
        {
            return Err(Error::forbidden("delegation target mismatch"));
        }
        Ok(())
    }

    pub fn try_local_fast_path(&mut self, ceiling: &LocalCapCeiling) -> bool {
        if !self.is_remote()
            && self.allowed_targets.is_none()
            && self.additional_origins.is_empty()
            && self
                .deadline_ms
                .is_none_or(|d| d > mygo_base::utc::now_ms())
            && !ceiling.worker_mode
        {
            self.effective_caps = self.effective_caps.intersect(&ceiling.allowed_provide);
            return true;
        }
        false
    }
}
