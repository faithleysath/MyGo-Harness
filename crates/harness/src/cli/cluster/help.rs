use crate::cli::style::Style;

pub(super) fn help() {
    let s = Style::stdout();
    s.usage("mygo cluster <COMMAND> [OPTIONS]");
    println!("Manage the local node's cluster membership and synchronization.");
    s.section("Commands:");
    s.row("status", "Show cluster mode, node info, and devices");
    s.row(
        "self",
        "Update this node's metadata or automatic blob downloads",
    );
    s.row(
        "identity",
        "Print this node's public identity code (mygo-identity-v2:...)",
    );
    s.row(
        "init",
        "Create a new private cluster and display the Owner key once",
    );
    s.row(
        "join [TOKEN|-]",
        "Join a cluster using an invite ticket or offline grant",
    );
    s.row(
        "leave",
        "Leave the current cluster and return to standalone mode",
    );
    s.row("sync", "Trigger an immediate cluster sync");
    s.row(
        "ticket <IDENTITY|->",
        "Issue a single-use online enrollment ticket (Owner)",
    );
    s.row(
        "grant [ID|-]",
        "Issue an offline grant for a node's public identity (Owner)",
    );
    s.row(
        "resolve",
        "Sign the reviewed local member list to resolve a conflict (Owner)",
    );
    s.row("revoke <NODE>", "Remove and disconnect a device (Owner)");
    s.section("Connection Options (accepted anywhere):");
    s.row("--json", "Print raw JSON response to stdout");
    s.row("--url <URL>", "Daemon base URL (or env MYGO_URL)");
    s.row(
        "--token <TOKEN>",
        "Bearer token for --url (or env MYGO_TOKEN)",
    );
    #[cfg(unix)]
    s.row(
        "--unix-socket <PATH>",
        "Connect via local Unix socket (alias: --socket)",
    );
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    s.row(
        "--system",
        "Connect to the system-wide service instead of the user service",
    );
    s.help_option();
    println!(
        "\n{}",
        s.dim("Run 'mygo cluster <command> --help' for subcommand options.")
    );
}

pub(super) fn subcommand_help(cmd: &str) {
    let s = Style::stdout();
    match cmd {
        "status" => {
            s.usage("mygo cluster status [--json]");
            println!("Show current cluster status, this node, peers, and membership version.");
        }
        "self" => {
            s.usage("mygo cluster self [--name <NAME>] [--desc <TEXT>] [--domain <HOST>] [--eager-seed <on|off>]");
            println!("Update this node's metadata or automatic blob downloads.");
            s.section("Options:");
            s.row("--name <NAME>", "Set display name for this device");
            s.row(
                "--desc <TEXT>",
                "Set short description (alias: --description)",
            );
            s.row("--domain <HOST>", "Set DDNS hostname (pass \"\" to clear)");
            s.row(
                "--eager-seed <on|off>",
                "Automatically fetch missing authorized blob contents",
            );
        }
        "identity" => {
            s.usage("mygo cluster identity [--json]");
            println!(
                "Print this device's public mygo-identity-v2:... string for tickets and offline grants."
            );
        }
        "init" => {
            s.usage("mygo cluster init [--json]");
            println!("Save the Owner key offline. It is shown only once.");
        }
        "join" => {
            s.usage("mygo cluster join [TOKEN|-] [--force] [--json]");
            println!("All existing repository data will be shared with the members.");
            println!("Join a cluster with an online ticket (mygo-ticket-v3:...) or offline grant.");
            s.section("Options:");
            s.row(
                "--force",
                "Switch clusters if this node already belongs to another cluster",
            );
        }
        "leave" => {
            s.usage("mygo cluster leave [--yes] [--json]");
            println!("Leave the current cluster and return to standalone mode (keeps local data).");
            s.section("Options:");
            s.row("-y, --yes", "Skip interactive confirmation prompt");
        }
        "sync" => {
            s.usage("mygo cluster sync [--branch <BID>] [--json]");
            println!("Trigger an immediate sync with online peers.");
            s.section("Options:");
            s.row(
                "-b, --branch <BID>",
                "Also ensure attachments for a specific branch ID",
            );
        }
        "ticket" => {
            s.usage("mygo cluster ticket <IDENTITY|-> [OPTIONS]");
            println!(
                "Use the target device's public code from mygo cluster identity. Only that device can redeem the ticket."
            );
            s.row("--ttl <DUR>", "Ticket lifetime (30s..1h; default: 10m)");
            s.row(
                "--owner-key-stdin",
                "Read Owner key from stdin instead of TTY prompt",
            );
        }
        "grant" => {
            s.usage("mygo cluster grant [IDENTITY|-] [OPTIONS]");
            println!("Issue an offline grant for a node's mygo-identity-v2:... string.");
            s.row(
                "--owner-key-stdin",
                "Read Owner key from stdin instead of TTY prompt",
            );
        }
        "resolve" => s.usage("mygo cluster resolve [--owner-key-stdin]"),
        "revoke" => {
            s.usage("mygo cluster revoke <NODE> [--yes] [--owner-key-stdin]");
            println!(
                "Remove a device from the current list and disconnect it. Rejoining requires Owner approval."
            );
            s.section("Options:");
            s.row("-y, --yes", "Skip interactive confirmation prompt");
            s.row(
                "--owner-key-stdin",
                "Read Owner key from stdin instead of TTY prompt",
            );
        }
        _ => help(),
    }
}
