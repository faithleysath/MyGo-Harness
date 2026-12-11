mod help;
mod parse;
pub use parse::parse;
mod display;
mod execute;
mod prompt;

use crate::{
    cluster::gov::{AclPreset, CapPrimitives, DataScopes, ExecScopes, NodeAcl, NodeSelector},
    daemon_client::ConnectArgs,
};

pub struct Options {
    connect: ConnectArgs,
    json: bool,
    command: Command,
}

#[derive(Clone, Default)]
struct AclOverrides {
    role: Option<AclPreset>,
    tools: Option<CapPrimitives>,
    data: Option<DataScopes>,
    exec: Option<ExecScopes>,
    invoke: Option<CapPrimitives>,
    relay: Option<bool>,
}

fn selector_for_primitives(p: &CapPrimitives) -> NodeSelector {
    if p.fs || p.http || p.proc || p.mcp || p.mygo_api || p.ext {
        NodeSelector::any()
    } else {
        NodeSelector::none()
    }
}

impl AclOverrides {
    fn has_non_tool_overrides(&self) -> bool {
        self.data.is_some() || self.exec.is_some() || self.invoke.is_some() || self.relay.is_some()
    }

    fn build(&self, base_preset: AclPreset, base_acl: Option<NodeAcl>) -> (AclPreset, NodeAcl) {
        let mut preset = self.role.unwrap_or(base_preset);
        let mut acl = match self.role {
            Some(role) if role != AclPreset::Custom => role.default_acl(),
            _ => base_acl.unwrap_or_else(|| base_preset.default_acl()),
        };
        if let Some(ref tools) = self.tools {
            acl.cap.provide_primitives = tools.clone();
            acl.cap.provide_callers = selector_for_primitives(tools);
        }
        if let Some(ref data) = self.data {
            acl.data = data.clone();
        }
        if let Some(ref exec) = self.exec {
            acl.exec = exec.clone();
        }
        if let Some(ref invoke) = self.invoke {
            acl.cap.invoke_primitives = invoke.clone();
            acl.cap.invoke_targets = selector_for_primitives(invoke);
        }
        if let Some(relay) = self.relay {
            acl.allow_relay = relay;
        }
        if self.has_non_tool_overrides() && preset != AclPreset::Custom {
            preset = AclPreset::Custom;
        }
        (preset, acl)
    }
}

#[derive(Clone)]
enum ExpirySpec {
    Keep,
    Never,
    Secs(i64),
}

enum Command {
    Status,
    SelfMeta {
        name: Option<String>,
        description: Option<String>,
        domain: Option<String>,
        eager_seed: Option<bool>,
    },
    Identity,
    Init {
        label: Option<String>,
        passphrase_stdin: bool,
    },
    Join {
        token: Option<String>,
        force: bool,
        import_existing: bool,
    },
    Leave {
        yes: bool,
    },
    Sync {
        branch_id: Option<String>,
    },
    Ticket {
        acl: AclOverrides,
        node_expires_secs: Option<i64>,
        ticket_ttl_secs: Option<i64>,
        passphrase_stdin: bool,
    },
    Grant {
        target_identity: Option<String>,
        acl: AclOverrides,
        node_expires_secs: Option<i64>,
        passphrase_stdin: bool,
    },
    Acl {
        target: String,
        acl: AclOverrides,
        expires: ExpirySpec,
        passphrase_stdin: bool,
    },
    Revoke {
        target: String,
        reason: String,
        yes: bool,
        passphrase_stdin: bool,
    },
    AdminList,
    AdminPrepare {
        force: bool,
        label: Option<String>,
        cluster_id: Option<String>,
        passphrase_stdin: bool,
    },
    RootGrantAdmin {
        request: Option<String>,
        expires_secs: Option<i64>,
        mnemonic_stdin: bool,
    },
    RootRevokeAdmin {
        target: String,
        valid_through_seq: Option<u64>,
        all: bool,
        keep_node: bool,
        reason: String,
        yes: bool,
        mnemonic_stdin: bool,
    },
    RootOverride {
        target: String,
        revoke: bool,
        acl: AclOverrides,
        expires: ExpirySpec,
        reason: String,
        yes: bool,
        mnemonic_stdin: bool,
    },
}
