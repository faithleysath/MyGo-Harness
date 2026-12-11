use crate::style::Style;

pub(super) fn help() {
    let s = Style::stdout();
    s.usage("mygo cluster <COMMAND> [OPTIONS]");
    println!("Manage the local node's post-quantum cluster membership, roles, and governance.");
    s.section("Commands:");
    s.row(
        "status",
        "Show cluster mode, node info, devices, and admins",
    );
    s.row(
        "self",
        "Update this node's metadata or automatic blob downloads",
    );
    s.row(
        "identity",
        "Print this node's public identity code (mygo-identity-v1:...)",
    );
    s.row(
        "init",
        "Create a new private cluster and display the 24-word recovery phrase",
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
        "ticket",
        "Issue a single-use online enrollment ticket (Admin)",
    );
    s.row(
        "grant [ID|-]",
        "Issue an offline grant for a node's public identity (Admin)",
    );
    s.row(
        "acl <NODE>",
        "Update a device's role, permissions, or expiry (Admin)",
    );
    s.row(
        "revoke <NODE>",
        "Permanently remove a non-admin device (Admin)",
    );
    s.row(
        "admin <list|prepare>",
        "List admins or prepare an admin key request on this device",
    );
    s.row(
        "root <SUBCMD>",
        "Root recovery operations: grant-admin, revoke-admin, override",
    );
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
            println!("Show current cluster status, this node, peers, and admin count.");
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
            println!("Print this device's public mygo-identity-v1:... string for offline grants.");
        }
        "init" => {
            s.usage("mygo cluster init [--label <LABEL>] [--passphrase-stdin] [--json]");
            println!("Initialize a new post-quantum cluster (prompts for a local admin password).");
            s.section("Options:");
            s.row("--label <LABEL>", "Optional label for this admin device");
            s.row(
                "--passphrase-stdin",
                "Read admin password from stdin instead of TTY prompt",
            );
        }
        "join" => {
            s.usage("mygo cluster join [TOKEN|-] [--force] [--import-existing] [--json]");
            s.row(
                "--import-existing",
                "Publish existing local records in authorized write scopes",
            );
            println!("Join a cluster with an online ticket (mygo-ticket-v1:...) or offline grant.");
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
            s.usage("mygo cluster ticket [OPTIONS]");
            println!(
                "Issue a single-use enrollment ticket (outputs pure ticket string to stdout)."
            );
            print_acl_options(&s);
            s.row(
                "--expires <DUR>",
                "Device expiry (e.g. 1h, 24h, 7d, 30d; default: never)",
            );
            s.row("--ttl <DUR>", "Ticket lifetime (30s..1h; default: 10m)");
            s.row(
                "--passphrase-stdin",
                "Read admin password from stdin instead of TTY prompt",
            );
        }
        "grant" => {
            s.usage("mygo cluster grant [IDENTITY|-] [OPTIONS]");
            println!("Issue an offline grant for a node's mygo-identity-v1:... string.");
            print_acl_options(&s);
            s.row(
                "--expires <DUR>",
                "Device expiry (e.g. 1h, 24h, 7d, 30d; default: never)",
            );
            s.row(
                "--passphrase-stdin",
                "Read admin password from stdin instead of TTY prompt",
            );
        }
        "acl" => {
            s.usage("mygo cluster acl <NODE> [OPTIONS]");
            println!("Update an existing device's role, capabilities, or expiry.");
            println!("NODE may be an exact node_id, unique node_id prefix, or device name.");
            print_acl_options(&s);
            s.row(
                "--expires <DUR|never>",
                "Set new expiry (e.g. 24h, 7d) or 'never' (default: keep current)",
            );
            s.row(
                "--passphrase-stdin",
                "Read admin password from stdin instead of TTY prompt",
            );
        }
        "revoke" => {
            s.usage("mygo cluster revoke <NODE> [--reason <TEXT>] [--yes] [--passphrase-stdin]");
            println!("Permanently revoke a non-admin device across the cluster.");
            s.section("Options:");
            s.row("--reason <TEXT>", "Optional revocation reason");
            s.row("-y, --yes", "Skip interactive confirmation prompt");
            s.row(
                "--passphrase-stdin",
                "Read admin password from stdin instead of TTY prompt",
            );
        }
        "admin" => {
            s.usage("mygo cluster admin <list|prepare> [OPTIONS]");
            println!("Inspect cluster admins or prepare a new admin key on this device.");
            s.section("Subcommands:");
            s.row("list", "List all active and revoked admin keys");
            s.row(
                "prepare [--label <L>] [--cluster-id <ID>] [--force]",
                "Generate a local admin vault (--force replaces the existing key) and output mygo-admin-req-v1:...",
            );
        }
        "root" => {
            s.usage("mygo cluster root <grant-admin|revoke-admin|override> [OPTIONS]");
            println!("Perform Root governance operations using your 24-word recovery phrase.");
            s.section("Subcommands:");
            s.row(
                "grant-admin [REQ|-] [--expires <DUR>]",
                "Approve an admin request code",
            );
            s.row(
                "revoke-admin <ADMIN> [--all] [--keep-node] [--reason <T>]",
                "Disable an admin key",
            );
            s.row(
                "override <NODE> (--revoke | --role <R> ...) [--reason <T>]",
                "Force-revoke or reset any node",
            );
            s.section("Options:");
            s.row(
                "--mnemonic-stdin",
                "Read 24-word recovery phrase from stdin instead of TTY prompt",
            );
            s.row(
                "-y, --yes",
                "Skip confirmation prompt on destructive operations",
            );
        }
        _ => help(),
    }
}

fn print_acl_options(s: &Style) {
    s.section("Role & Permission Options:");
    s.row(
        "--role <ROLE>",
        "worker (default), member, observer, or custom",
    );
    s.row(
        "--tools <LIST>",
        "Tools others can call on target: fs,proc,http,mcp,mygo_api,ext | all | none",
    );
    s.row(
        "--data <LIST>",
        "Data scopes: catalog_r,catalog_w,secrets_r,secrets_w,sessions_r,sessions_w | all | none",
    );
    s.row(
        "--exec <LIST>",
        "Session execution scopes: control,run | all | none",
    );
    s.row(
        "--invoke <LIST>",
        "Tools target may call on other devices: fs,proc,http,mcp,mygo_api,ext | all | none",
    );
    s.row(
        "--relay / --no-relay",
        "Allow or disallow 1-hop encrypted peer relay",
    );
}
