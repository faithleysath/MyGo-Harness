use crate::platform::{
    install::Scope,
    macos::{
        bundle,
        permissions::{ALL_PERMISSION_IDS, CORE_PERMISSION_IDS},
    },
    service,
};
use crate::{
    cli::{Cli, style::Style},
    daemon::socket,
};
use serde_json::{Value, json};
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
    Status {
        json: bool,
    },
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

fn call_daemon(
    sock: &Path,
    method: &str,
    path: &str,
    body: Option<&Value>,
    timeout: Duration,
) -> io::Result<Value> {
    socket::call_json(sock, method, path, body, timeout)?
        .ok_or_else(|| io::Error::other(format!("daemon returned empty response for {path}")))
}

fn help() {
    let s = Style::stdout();
    s.usage("mygo permissions [SUBCOMMAND] [OPTIONS]");
    println!("Check and grant macOS permissions for the unattended MyGo background service.");
    println!("Run with no arguments to launch the one-click interactive setup wizard.");
    s.section("Subcommands:");
    s.row(
        "(none)",
        "One-click wizard: ensure local signing, trigger prompts and guide settings",
    );
    s.row(
        "status",
        "Show signing and permission status without prompting",
    );
    s.row(
        "request [ID...]",
        "Request all core permissions or specific permission IDs",
    );
    s.row(
        "sign",
        "Set up local self-signing certificate and re-sign MyGo Harness.app",
    );
    s.section("Options:");
    s.row("--json", "Output raw JSON (with 'status')");
    s.row(
        "--target <BUNDLE_ID>",
        "Extra Automation target app Bundle ID (repeatable, with 'request')",
    );
    s.row(
        "--no-open",
        "Do not open System Settings automatically (with 'request')",
    );
    s.help_option();
    println!(
        "\n{} {}",
        s.dim("Permission IDs:"),
        ALL_PERMISSION_IDS.join(", ")
    );
}

pub fn parse(args: impl Iterator<Item = OsString>) -> Result<Cli, String> {
    let mut args = crate::cli::CliArgs::new(args);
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
        let _ = service::run(Scope::User, service::Action::Start)?;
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

fn fetch_snapshot(sock: &Path) -> io::Result<Value> {
    call_daemon(sock, "GET", "/system/permissions", None, STATUS_TIMEOUT)
}

fn print_snapshot(snap: &Value) {
    let s = Style::stdout();
    let app_display = snap["bundle"]["bundle_path"]
        .as_str()
        .or_else(|| snap["bundle"]["executable_path"].as_str())
        .unwrap_or("-");
    println!("{}", s.heading("MyGo macOS Permissions"));
    println!("  App:     {app_display}");
    let sign_mode = snap["signing"]["mode"].as_str().unwrap_or("unknown");
    let sign_summary = if snap["signing"]["persists_across_updates"]
        .as_bool()
        .unwrap_or(false)
    {
        let auth = snap["signing"]["authority"]
            .as_str()
            .unwrap_or("local certificate");
        s.good(&format!("{sign_mode} ({auth} — persists across updates)"))
            .to_string()
    } else {
        s.warning(&format!(
            "{sign_mode} (permissions will reset after 'mygo update')"
        ))
        .to_string()
    };
    println!("  Signing: {sign_summary}");
    println!(
        "  Mode:    {}\n",
        snap["running_mode"].as_str().unwrap_or("unknown")
    );

    for p in snap["permissions"].as_array().into_iter().flatten() {
        let id = p["id"].as_str().unwrap_or("");
        let status = p["status"].as_str().unwrap_or("unknown");
        let tag = if p["group"].as_str() == Some("optional") {
            s.dim(" [optional]").to_string()
        } else {
            String::new()
        };
        let restart = if p["needs_restart"].as_bool().unwrap_or(false) && status != "granted" {
            s.dim(" (restart after toggle)").to_string()
        } else {
            String::new()
        };
        println!(
            "  {:<38} {}{}{}",
            label_for(id),
            format_status(&s, status),
            tag,
            restart
        );
        for t in p["targets"].as_array().into_iter().flatten() {
            println!(
                "      - {:<24} {} ({})",
                t["name"].as_str().unwrap_or(""),
                format_status(&s, t["status"].as_str().unwrap_or("unknown")),
                s.dim(t["bundle_id"].as_str().unwrap_or(""))
            );
        }
    }
}

fn wait_for_enter_or_grant(sock: &Path, perm_id: &str, detectable: bool) -> io::Result<bool> {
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
            && snap["permissions"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|p| {
                    p["id"].as_str() == Some(perm_id) && p["status"].as_str() == Some("granted")
                })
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
    let res = call_daemon(
        sock,
        "POST",
        "/system/permissions/setup-signing",
        None,
        REQUEST_TIMEOUT,
    )?;
    println!(
        "  {} {}",
        s.good("ok:"),
        res["message"].as_str().unwrap_or("")
    );
    if res["restarting"].as_bool().unwrap_or(false) {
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
                let _ = service::run(Scope::User, service::Action::Install)?;
            }
            if !service::is_running(Scope::User)? {
                let _ = service::run(Scope::User, service::Action::Start)?;
            }
            if service::wait_ready(Scope::User).is_err() {
                let _ = service::run(Scope::User, service::Action::Start)?;
                service::wait_ready(Scope::User)?;
            }
            let info = service::webui_runtime(Scope::User)?;
            crate::cli::webui::WebLink::new(info.listen, &info.token)?.open()?;
            Ok(ExitCode::SUCCESS)
        }
        Action::Status { json } => {
            let sock = ensure_running_daemon_socket()?;
            let snap = fetch_snapshot(&sock)?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&snap)
                        .map_err(|e| io::Error::other(e.to_string()))?
                );
            } else {
                print_snapshot(&snap);
            }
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
            let res = call_daemon(
                &sock,
                "POST",
                "/system/permissions/request",
                Some(&payload),
                REQUEST_TIMEOUT,
            )?;
            print_snapshot(&res["snapshot"]);
            for note in res["notes"].as_array().into_iter().flatten() {
                if let Some(note) = note.as_str() {
                    println!("\n{} {note}", Style::stdout().dim("note:"));
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Action::Wizard => run_wizard(),
    }
}

fn run_wizard() -> io::Result<ExitCode> {
    let s = Style::stdout();
    let mut sock = ensure_running_daemon_socket()?;
    let snap = fetch_snapshot(&sock)?;

    if !snap["can_prompt_gui"].as_bool().unwrap_or(false) {
        return Err(io::Error::other(
            "detected system-scope LaunchDaemon; macOS permission prompts require the user-scope service (install without --system)",
        ));
    }

    if !snap["signing"]["persists_across_updates"]
        .as_bool()
        .unwrap_or(false)
        || !snap["bundle"]["installed_as_app"]
            .as_bool()
            .unwrap_or(false)
    {
        sock = run_setup_signing(&sock)?;
    } else {
        let auth = snap["signing"]["authority"]
            .as_str()
            .unwrap_or("local certificate");
        println!("{} Signing ready ({})", s.heading("[1/3]"), s.good(auth));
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
    let res = call_daemon(
        &sock,
        "POST",
        "/system/permissions/request",
        Some(&trigger_payload),
        REQUEST_TIMEOUT,
    )?;
    let snap = &res["snapshot"];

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
        let Some(entry) = snap["permissions"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|p| p["id"].as_str() == Some(id))
        else {
            continue;
        };
        if entry["status"].as_str() == Some("granted") {
            println!("  {} {} — already granted", s.good("✓"), label_for(id));
            continue;
        }
        println!("\n  -> Opening {}...", s.heading(label_for(id)));
        let open_payload = json!({ "id": id, "reveal_app": first_reveal });
        first_reveal = false;
        let _ = socket::call_json::<Value>(
            &sock,
            "POST",
            "/system/permissions/open-settings",
            Some(&open_payload),
            STATUS_TIMEOUT,
        );
        if entry["needs_restart"].as_bool().unwrap_or(false) {
            touched_restart_perm = true;
        }
        if !interactive {
            println!("     {}", s.dim("Enable MyGo in System Settings."));
            continue;
        }
        let detectable = matches!(
            id,
            "accessibility" | "full_disk_access" | "screen_recording"
        );
        let add_hint = if entry["trigger_mode"].as_str() == Some("settings_only") {
            "Drag MyGo Harness.app from Finder into the list (or click '+') and toggle ON"
        } else {
            "Toggle MyGo Harness ON (if not listed yet, switch pane or drag MyGo Harness.app in)"
        };
        let later_hint = if entry["needs_restart"].as_bool().unwrap_or(false) {
            "; click 'Later' if asked to Quit & Reopen"
        } else {
            ""
        };
        if detectable {
            print!("     {add_hint}{later_hint} (auto-detects, or press Enter for next): ");
        } else {
            print!("     {add_hint}{later_hint}, then press Enter to continue: ");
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
