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
    Init,
    Resolve {
        owner_key_stdin: bool,
    },
    Join {
        token: Option<String>,
        force: bool,
    },
    Leave {
        yes: bool,
    },
    Sync {
        branch_id: Option<String>,
    },
    Issue {
        target_identity: Option<String>,
        owner_key_stdin: bool,
        offline: bool,
        ticket_ttl_secs: Option<i64>,
    },
    Revoke {
        target: String,
        yes: bool,
        owner_key_stdin: bool,
    },
}
