use crate::cli::style::Style;

const COMMANDS: &[(&str, &str)] = &[
    (
        "status",
        "Show membership and connectivity. Use --json for full details.",
    ),
    (
        "self [--name NAME] [--desc TEXT] [--eager-seed on|off]",
        "Update device metadata or automatic downloads.",
    ),
    (
        "owner-export [FILE|-]",
        "Save the signed encrypted vault to a new file or print it without a password.",
    ),
    (
        "owner-import [FILE|TEXT|-]",
        "Import a signed vault from a file, text or stdin without a password.",
    ),
    (
        "owner-password",
        "Change the cluster password. Old copies remain readable with the old password. Supply current and new passwords on separate lines.",
    ),
    (
        "worker-add <ID@IP:PORT>",
        "Register a Worker or update its address.",
    ),
    (
        "worker-remove <ID>",
        "Remove a Worker from the signed roster.",
    ),
    ("identity", "Print the public device identity."),
    (
        "init",
        "Create a cluster and set a 12–128 character password with three ASCII classes among uppercase, lowercase, digits and punctuation.",
    ),
    (
        "join [TOKEN|-] [--force]",
        "Redeem mygo-ticket-v6 or mygo-grant-v6. This shares existing data. --force switches clusters.",
    ),
    (
        "leave [-y|--yes]",
        "Leave and keep local data. --yes skips confirmation.",
    ),
    (
        "sync [-b|--branch BID]",
        "Sync with online peers and optionally fetch branch attachments.",
    ),
    (
        "ticket <IDENTITY|-> [--ttl DUR]",
        "Issue a single-use ticket (30s to 1h, default 10m).",
    ),
    (
        "grant [IDENTITY|-]",
        "Authorize the device now and issue an offline grant.",
    ),
    (
        "revoke <NODE> [-y|--yes]",
        "Remove and disconnect a device. --yes skips confirmation.",
    ),
];
pub(super) fn help() {
    let s = Style::stdout();
    s.usage("mygo cluster <COMMAND> [OPTIONS]");
    for &(usage, summary) in COMMANDS {
        s.row(usage, summary);
    }
    options(None);
}
pub(super) fn subcommand_help(cmd: &str) {
    let Some((usage, summary)) = COMMANDS
        .iter()
        .find(|(usage, _)| usage.split_whitespace().next() == Some(cmd))
    else {
        return help();
    };
    Style::stdout().usage(&format!("mygo cluster {usage} [OPTIONS]"));
    println!("{summary}");
    options(Some(cmd));
}
fn options(cmd: Option<&str>) {
    let s = Style::stdout();
    if !matches!(
        cmd,
        Some(
            "status"
                | "self"
                | "identity"
                | "sync"
                | "join"
                | "leave"
                | "owner-import"
                | "owner-export"
        )
    ) {
        s.row(
            "--password-stdin",
            "Read the Owner password from stdin. Pass any device identity as an argument.",
        );
    }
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
}
