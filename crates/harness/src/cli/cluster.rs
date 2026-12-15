mod help;
mod parse;
pub use parse::parse;
mod display;
mod execute;
mod prompt;

use super::daemon_client::ConnectArgs;

pub struct Options {
    connect: ConnectArgs,
    json: bool,
    command: Command,
}

enum Command {
    Status,
    SelfMeta {
        name: Option<String>,
        description: Option<String>,
        eager_seed: Option<bool>,
    },
    Identity,
    Manage {
        operation: String,
        argument: Option<String>,
        password_stdin: bool,
    },
    Resolve {
        password_stdin: bool,
    },
    Join {
        token: Option<String>,
        force: bool,
        destroy_owner_key: bool,
    },
    Leave {
        yes: bool,
        destroy_owner_key: bool,
    },
    Sync {
        branch_id: Option<String>,
    },
    Issue {
        target_identity: Option<String>,
        password_stdin: bool,
        offline: bool,
        ticket_ttl_secs: Option<i64>,
    },
    Revoke {
        target: String,
        yes: bool,
        password_stdin: bool,
    },
}
