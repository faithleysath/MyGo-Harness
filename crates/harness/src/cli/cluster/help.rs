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
    ("owner-export", "Export the encrypted Owner vault."),
    (
        "owner-import",
        "Recover ownership from an encrypted vault. With --password-stdin, provide the password then the vault on separate lines.",
    ),
    (
        "owner-password",
        "Change the local password. Provide the current and new passwords on separate lines.",
    ),
    (
        "owner-transfer <ID>",
        "Transfer ownership to an online member.",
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
    ("init", "Create a cluster and set the Owner password."),
    (
        "join [TOKEN|-] [--force [--destroy-owner-key]]",
        "Redeem mygo-ticket-v5 or mygo-grant-v5. This shares existing data. --force switches clusters.",
    ),
    (
        "leave [-y|--yes] [--destroy-owner-key]",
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
    if !matches!(
        cmd,
        Some("status" | "self" | "identity" | "sync" | "join" | "leave")
    ) {
        s.row(
            "--password-stdin",
            "Read the Owner password from stdin. Pass any device identity as an argument.",
        );
    }
    if matches!(cmd, None | Some("join" | "leave")) {
        s.row("--destroy-owner-key","Permanently delete the local Owner vault on leave or forced switch. Transfer ownership or export a backup first. --yes alone never authorizes deletion.");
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
