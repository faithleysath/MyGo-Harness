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
    ("identity", "Print the public device identity."),
    (
        "init",
        "Create a cluster. Save the one-time Owner key offline.",
    ),
    (
        "join [TOKEN|-] [--force]",
        "Redeem mygo-ticket-v4 or mygo-grant-v4. This shares existing data. --force switches clusters.",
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
        "Issue a single-use ticket (30s to 1h, default 10m). It can include LAN addresses.",
    ),
    (
        "grant [IDENTITY|-]",
        "Authorize the device now and issue an offline grant.",
    ),
    (
        "resolve",
        "Sign the reviewed local member list to resolve a conflict.",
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
    if matches!(cmd, None | Some("ticket" | "grant" | "resolve" | "revoke")) {
        s.row("--owner-key-stdin","Read the Owner key from stdin for ticket, grant, resolve or revoke. Pass any identity as an argument.");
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
