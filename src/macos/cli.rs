use crate::{
    Cli,
    install::Scope,
    macos::{
        bundle,
        permissions::{ALL_PERMISSION_IDS, CORE_PERMISSION_IDS},
    },
    service, socket,
    style::Style,
};
use serde::Deserialize;
use serde_json::json;
use std::{
    env,
    ffi::OsString,
    fs,
    io::{self, IsTerminal, Write},
    os::unix::process::parent_id,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(150);
const STATUS_TIMEOUT: Duration = Duration::from_secs(15);

pub enum Action {
    Wizard,
    AppRelaunch,
    Status { json: bool },
    Request {
        ids: Vec<String>,
        targets: Vec<String>,
        no_open: bool,
    },
    Sign,
}

/// Detect when macOS LaunchServices launches `MyGo.app` directly (e.g., when the user clicks
/// "Quit & Reopen" in System Settings or double-clicks `MyGo.app` in Finder/Spotlight).
pub fn is_app_relaunch(first_arg: Option<&str>) -> bool {
    if first_arg.is_some_and(|arg| arg.starts_with("-psn_")) {
        return true;
    }
    if first_arg.is_some()
        || io::stdin().is_terminal()
        || io::stdout().is_terminal()
        || parent_id() != 1
    {
        return false;
    }
    env::current_exe()
        .and_then(fs::canonicalize)
        .or_else(|_| env::current_exe())
        .ok()
        .is_some_and(|exe| bundle::app_bundle_from_executable(&exe).is_some())
}

#[derive(Deserialize)]
struct BundleView {
    installed_as_app: bool,
    bundle_path: Option<String>,
    executable_path: String,
}

#[derive(Deserialize)]
struct SigningView {
    mode: String,
    authority: Option<String>,
    persists_across_updates: bool,
}

#[derive(Deserialize)]
struct AutoTargetView {
    bundle_id: String,
    name: String,
    status: String,
}

#[derive(Deserialize)]
struct PermissionView {
    id: String,
    group: String,
    status: String,
    trigger_mode: String,
    needs_restart: bool,
    #[serde(default)]
    targets: Option<Vec<AutoTargetView>>,
}

#[derive(Deserialize)]
struct SnapshotView {
    bundle: BundleView,
    signing: SigningView,
    running_mode: String,
    can_prompt_gui: bool,
    permissions: Vec<PermissionView>,
}

#[derive(Deserialize)]
struct RequestResultView {
    #[serde(default)]
    notes: Vec<String>,
    snapshot: SnapshotView,
}

#[derive(Deserialize)]
struct SetupSigningView {
    restarting: bool,
    message: String,
}

fn help() {
    let s = Style::stdout();
    s.usage("mygo permissions [SUBCOMMAND] [OPTIONS]");
    println!("Check and grant macOS permissions for the unattended MyGo background service.");
    println!("Run with no arguments to launch the one-click interactive setup wizard.");
    s.section("Subcommands:");
    s.row("(none)", "One-click wizard: ensure local signing, trigger prompts and guide settings");
    s.row("status", "Show signing and permission status without prompting");
    s.row("request [ID...]", "Request all core permissions or specific permission IDs");
    s.row("sign", "Set up local self-signing certificate and re-sign MyGo Harness.app");
    s.section("Options:");
    s.row("--json", "Output raw JSON (with 'status')");
    s.row("--target <BUNDLE_ID>", "Extra Automation target app Bundle ID (repeatable, with 'request')");
    s.row("--no-open", "Do not open System Settings automatically (with 'request')");
    s.help_option();
    println!(
        "\n{} {}",
        s.dim("Permission IDs:"),
        ALL_PERMISSION_IDS.join(", ")
    );
}

pub fn parse(args: impl Iterator<Item = OsString>) -> Result<Cli, String> {
    let mut args = crate::CliArgs::new(args);
    let Some(first) = args.next_raw() else {
        return Ok(Cli::Permissions(Action::Wizard));
    };
    let first_str = first
        .into_string()
        .map_err(|_| "unexpected non-UTF-8 argument for permissions")?;
    match first_str.as_str() {
        "-h" | "--help" => {
            help();
            Ok(Cli::Exit(ExitCode::SUCCESS))
        }
        "status" => {
            let mut json_out = false;
            while let Some((flag, inline)) = args.next_flag()? {
                match flag.as_str() {
                    "-h" | "--help" if inline.is_none() => {
                        help();
                        return Ok(Cli::Exit(ExitCode::SUCCESS));
                    }
                    "--json" if inline.is_none() && !json_out => json_out = true,
                    _ => {
                        return Err(format!(
                            "unexpected argument {flag:?} for 'mygo permissions status'"
                        ));
                    }
                }
            }
            Ok(Cli::Permissions(Action::Status { json: json_out }))
        }
        "sign" => {
            if let Some((flag, inline)) = args.next_flag()? {
                if matches!(flag.as_str(), "-h" | "--help") && inline.is_none() {
                    help();
                    return Ok(Cli::Exit(ExitCode::SUCCESS));
                }
                return Err(format!(
                    "unexpected argument {flag:?} for 'mygo permissions sign'"
                ));
            }
            Ok(Cli::Permissions(Action::Sign))
        }
        "request" => {
            let mut ids = Vec::new();
            let mut targets = Vec::new();
            let mut no_open = false;
            while let Some(raw) = args.next_raw() {
                let text = raw
                    .into_string()
                    .map_err(|_| "unexpected non-UTF-8 argument for permissions request")?;
                match text.as_str() {
                    "-h" | "--help" => {
                        help();
                        return Ok(Cli::Exit(ExitCode::SUCCESS));
                    }
                    "--no-open" => no_open = true,
                    "--target" => {
                        let val = args.take_str(None, "--target")?;
                        targets.push(val);
                    }
                    other if other.starts_with("--target=") => {
                        targets.push(other.trim_start_matches("--target=").to_owned());
                    }
                    other if other.starts_with('-') => {
                        return Err(format!(
                            "unexpected option {other:?} for 'mygo permissions request'"
                        ));
                    }
                    id => {
                        if !ALL_PERMISSION_IDS.contains(&id) {
                            return Err(format!(
                                "unknown permission ID {id:?}. Valid IDs: {}",
                                ALL_PERMISSION_IDS.join(", ")
                            ));
                        }
                        ids.push(id.to_owned());
                    }
                }
            }
            Ok(Cli::Permissions(Action::Request {
                ids,
                targets,
                no_open,
            }))
        }
        other => Err(format!(
            "unknown subcommand {other:?} for permissions\nRun 'mygo permissions --help' for usage."
        )),
    }
}

fn label_for(id: &str) -> &'static str {
    match id {
        "full_disk_access" => "Full Disk Access (完全磁盘访问)",
        "accessibility" => "Accessibility (辅助功能)",
        "automation" => "Automation (自动化 / AppleEvents)",
        "local_network" => "Local Network (本地网络)",
        "screen_recording" => "Screen Recording (录屏与系统录音)",
        "developer_tools" => "Developer Tools (开发者工具)",
        "app_management" => "App Management (App 管理)",
        "input_monitoring" => "Input Monitoring (输入监控)",
        _ => "Permission",
    }
}

fn format_status(s: &Style, status: &str) -> String {
    match status {
        "granted" => s.good("granted").to_string(),
        "denied" => s.error("denied").to_string(),
        "partial" => s.warning("partial").to_string(),
        "not_determined" => s.warning("not yet asked").to_string(),
        "not_running" => s.dim("app not running").to_string(),
        "manual" => s.dim("manual check").to_string(),
        _ => s.dim(status).to_string(),
    }
}

fn ensure_running_daemon_socket() -> io::Result<PathBuf> {
    if let Some(sock) = service::active_user_socket()? {
        return Ok(sock);
    }
    if service::is_installed(Scope::User)? {
        println!("Starting MyGo background service...");
        service::run(Scope::User, service::Action::Start)?;
        service::wait_ready(Scope::User)?;
        if let Some(sock) = service::active_user_socket()? {
            return Ok(sock);
        }
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        "MyGo user service is not running. Run 'mygo install && mygo service install && mygo service start' first so macOS attaches permissions to MyGo Harness.app instead of your terminal.",
    ))
}

fn fetch_snapshot(sock: &Path) -> io::Result<SnapshotView> {
    socket::call_json(sock, "GET", "/system/permissions", None, STATUS_TIMEOUT)?
        .ok_or_else(|| io::Error::other("daemon returned empty permissions response"))
}

fn print_snapshot(snap: &SnapshotView) {
    let s = Style::stdout();
    let app_display = snap
        .bundle
        .bundle_path
        .as_deref()
        .unwrap_or(&snap.bundle.executable_path);
    println!("{}", s.heading("MyGo macOS Permissions"));
    println!("  App:     {app_display}");
    let sign_summary = if snap.signing.persists_across_updates {
        let auth = snap
            .signing
            .authority
            .as_deref()
            .unwrap_or("local certificate");
        s.good(&format!("{} ({auth} — persists across updates)", snap.signing.mode))
            .to_string()
    } else {
        s.warning(&format!(
            "{} (permissions will reset after 'mygo update')",
            snap.signing.mode
        ))
        .to_string()
    };
    println!("  Signing: {sign_summary}");
    println!("  Mode:    {}\n", snap.running_mode);

    for p in &snap.permissions {
        let tag = if p.group == "optional" {
            s.dim(" [optional]").to_string()
        } else {
            String::new()
        };
        let restart = if p.needs_restart && p.status != "granted" {
            s.dim(" (restart after toggle)").to_string()
        } else {
            String::new()
        };
        println!(
            "  {:<38} {}{}{}",
            label_for(&p.id),
            format_status(&s, &p.status),
            tag,
            restart
        );
        if let Some(targets) = &p.targets {
            for t in targets {
                println!(
                    "      - {:<24} {} ({})",
                    t.name,
                    format_status(&s, &t.status),
                    s.dim(&t.bundle_id)
                );
            }
        }
    }
}

fn wait_for_enter_or_grant(
    sock: &Path,
    perm_id: &str,
    detectable: bool,
) -> io::Result<bool> {
    if !io::stdin().is_terminal() {
        return Ok(false);
    }
    let done = Arc::new(AtomicBool::new(false));
    let entered = Arc::new(AtomicBool::new(false));

    let entered_bg = entered.clone();
    let done_bg = done.clone();
    thread::spawn(move || {
        let mut line = String::new();
        let _ = io::stdin().read_line(&mut line);
        entered_bg.store(true, Ordering::Release);
        done_bg.store(true, Ordering::Release);
    });

    while !done.load(Ordering::Acquire) {
        if detectable
            && let Ok(snap) = fetch_snapshot(sock)
            && snap
                .permissions
                .iter()
                .any(|p| p.id == perm_id && p.status == "granted")
        {
            return Ok(true);
        }
        thread::sleep(Duration::from_millis(800));
    }
    Ok(false)
}

fn run_setup_signing(sock: &Path) -> io::Result<PathBuf> {
    let s = Style::stdout();
    println!(
        "\n{} Setting up local self-signing certificate so permissions survive future updates...",
        s.heading("[1/3]")
    );
    println!(
        "{}",
        s.dim("macOS may show a Touch ID / login password sheet once to trust 'MyGo Local Signing' and allow codesign.")
    );
    let res: SetupSigningView = socket::call_json(
        sock,
        "POST",
        "/system/permissions/setup-signing",
        None,
        REQUEST_TIMEOUT,
    )?
    .ok_or_else(|| io::Error::other("empty setup-signing response"))?;
    println!("  {} {}", s.good("ok:"), res.message);
    if res.restarting {
        thread::sleep(Duration::from_millis(800));
        service::wait_ready(Scope::User)?;
    }
    ensure_running_daemon_socket()
}

pub fn run(action: Action) -> io::Result<ExitCode> {
    match action {
        Action::AppRelaunch => {
            // Launched via macOS LaunchServices (double-clicking MyGo Harness.app in Finder/Spotlight,
            // or clicking "Quit & Reopen" in System Settings). Ensure the user background service is
            // running and open the local WebUI signed in automatically.
            thread::sleep(Duration::from_millis(250));
            if !service::is_installed(Scope::User)? {
                service::run(Scope::User, service::Action::Install)?;
            }
            if !service::is_running(Scope::User)? {
                service::run(Scope::User, service::Action::Start)?;
            }
            if service::wait_ready(Scope::User).is_err() {
                service::run(Scope::User, service::Action::Start)?;
                service::wait_ready(Scope::User)?;
            }
            let info = service::webui_runtime(Scope::User)?;
            crate::webui_cli::WebLink::new(info.listen, &info.token)?.open()?;
            Ok(ExitCode::SUCCESS)
        }
        Action::Status { json: true } => {
            let sock = ensure_running_daemon_socket()?;
            let raw: serde_json::Value =
                socket::call_json(&sock, "GET", "/system/permissions", None, STATUS_TIMEOUT)?
                    .ok_or_else(|| io::Error::other("empty response"))?;
            println!(
                "{}",
                serde_json::to_string_pretty(&raw)
                    .map_err(|e| io::Error::other(e.to_string()))?
            );
            Ok(ExitCode::SUCCESS)
        }
        Action::Status { json: false } => {
            let sock = ensure_running_daemon_socket()?;
            let snap = fetch_snapshot(&sock)?;
            print_snapshot(&snap);
            Ok(ExitCode::SUCCESS)
        }
        Action::Sign => {
            let sock = ensure_running_daemon_socket()?;
            let sock = run_setup_signing(&sock)?;
            let snap = fetch_snapshot(&sock)?;
            println!();
            print_snapshot(&snap);
            Ok(ExitCode::SUCCESS)
        }
        Action::Request {
            ids,
            targets,
            no_open,
        } => {
            let sock = ensure_running_daemon_socket()?;
            let payload = json!({
                "ids": ids,
                "automation_targets": targets,
                "open_settings": !no_open,
                "reveal_app": !no_open,
            });
            let res: RequestResultView = socket::call_json(
                &sock,
                "POST",
                "/system/permissions/request",
                Some(&payload),
                REQUEST_TIMEOUT,
            )?
            .ok_or_else(|| io::Error::other("empty response"))?;
            print_snapshot(&res.snapshot);
            for note in res.notes {
                println!("\n{} {note}", Style::stdout().dim("note:"));
            }
            Ok(ExitCode::SUCCESS)
        }
        Action::Wizard => run_wizard(),
    }
}

fn run_wizard() -> io::Result<ExitCode> {
    let s = Style::stdout();
    let mut sock = ensure_running_daemon_socket()?;
    let mut snap = fetch_snapshot(&sock)?;

    if !snap.can_prompt_gui {
        return Err(io::Error::other(
            "detected system-scope LaunchDaemon; macOS permission prompts require the user-scope service (install without --system)",
        ));
    }

    if !snap.signing.persists_across_updates || !snap.bundle.installed_as_app {
        sock = run_setup_signing(&sock)?;
    } else {
        let auth = snap
            .signing
            .authority
            .as_deref()
            .unwrap_or("local certificate");
        println!(
            "{} Signing ready ({})",
            s.heading("[1/3]"),
            s.good(auth)
        );
    }

    println!(
        "\n{} Triggering system consent dialogs (Automation, Local Network, Accessibility, Screen Recording)...",
        s.heading("[2/3]")
    );
    println!(
        "{}",
        s.dim("Click 'Allow' on any macOS popup that appears on your desktop.")
    );
    let trigger_payload = json!({
        "ids": ["automation", "local_network", "accessibility", "screen_recording"],
        "open_settings": false,
        "reveal_app": false,
    });
    let res: RequestResultView = socket::call_json(
        &sock,
        "POST",
        "/system/permissions/request",
        Some(&trigger_payload),
        REQUEST_TIMEOUT,
    )?
    .ok_or_else(|| io::Error::other("empty response"))?;
    snap = res.snapshot;

    let interactive = io::stdin().is_terminal();
    println!(
        "\n{} Guided System Settings toggles (MyGo Harness.app will be highlighted in Finder):",
        s.heading("[3/3]")
    );
    println!(
        "  {}",
        s.dim("Tip 1: If MyGo Harness is not listed yet (e.g. Full Disk Access / Developer Tools / App Management), drag MyGo Harness.app from Finder straight into the list (or click '+').")
    );
    println!(
        "  {}",
        s.dim("Tip 2: If macOS asks to \"Quit & Reopen\", click \"Later\" — this wizard restarts the service automatically at the end.")
    );

    let manual_order = [
        "full_disk_access",
        "accessibility",
        "screen_recording",
        "local_network",
        "developer_tools",
        "app_management",
    ];
    let mut touched_restart_perm = false;
    let mut first_reveal = true;

    for id in manual_order {
        if !CORE_PERMISSION_IDS.contains(&id) {
            continue;
        }
        let Some(entry) = snap.permissions.iter().find(|p| p.id == id) else {
            continue;
        };
        if entry.status == "granted" {
            println!("  {} {} — already granted", s.good("✓"), label_for(id));
            continue;
        }
        println!("\n  -> Opening {}...", s.heading(label_for(id)));
        let open_payload = json!({ "id": id, "reveal_app": first_reveal });
        first_reveal = false;
        let _ = socket::call_json::<serde_json::Value>(
            &sock,
            "POST",
            "/system/permissions/open-settings",
            Some(&open_payload),
            STATUS_TIMEOUT,
        );
        if entry.needs_restart {
            touched_restart_perm = true;
        }
        if !interactive {
            println!("     {}", s.dim("Enable MyGo in System Settings."));
            continue;
        }
        let detectable = matches!(id, "accessibility" | "full_disk_access" | "screen_recording");
        let add_hint = if entry.trigger_mode == "settings_only" {
            "Drag MyGo Harness.app from Finder into the list (or click '+') and toggle ON"
        } else {
            "Toggle MyGo Harness ON (if not listed yet, switch pane or drag MyGo Harness.app in)"
        };
        let later_hint = if entry.needs_restart {
            "; click 'Later' if asked to Quit & Reopen"
        } else {
            ""
        };
        if detectable {
            print!(
                "     {add_hint}{later_hint} (auto-detects, or press Enter for next): "
            );
        } else {
            print!(
                "     {add_hint}{later_hint}, then press Enter to continue: "
            );
        }
        let _ = io::stdout().flush();
        if wait_for_enter_or_grant(&sock, id, detectable)? {
            println!("\n     {} {} granted!", s.good("✓"), label_for(id));
        }
    }

    if touched_restart_perm && service::is_installed(Scope::User)? {
        println!(
            "\nRestarting MyGo background service so Full Disk Access / Screen Recording take effect..."
        );
        let _ = service::run(Scope::User, service::Action::Restart);
        let _ = service::wait_ready(Scope::User);
        if let Ok(restarted) = ensure_running_daemon_socket() {
            sock = restarted;
        }
    }

    println!();
    let final_snap = fetch_snapshot(&sock)?;
    print_snapshot(&final_snap);
    Ok(ExitCode::SUCCESS)
}
