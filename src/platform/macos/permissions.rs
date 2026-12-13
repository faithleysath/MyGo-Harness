use crate::platform::{
    install::{Scope, home},
    macos::{
        DEFAULT_SIGNING_IDENTITY,
        bundle::{self, BundleInfo},
        signing::{self, SigningInfo},
    },
};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashSet,
    ffi::{CStr, c_char, c_int, c_void},
    fs::{self, File},
    io,
    net::UdpSocket,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    ptr,
    sync::{Mutex, OnceLock, mpsc},
    thread,
    time::Duration,
};

const RTLD_LAZY: c_int = 0x1;
const RTLD_LOCAL: c_int = 0x4;

const TYPE_APPLICATION_BUNDLE_ID: u32 = u32::from_be_bytes(*b"bund");
const TYPE_WILD_CARD: u32 = u32::from_be_bytes(*b"****");

const ERR_AE_EVENT_WOULD_REQUIRE_USER_CONSENT: i32 = -1744;
const ERR_AE_EVENT_NOT_PERMITTED: i32 = -1743;
const PROC_NOT_FOUND: i32 = -600;

/// Carbon `AEDesc` uses `#pragma options align=mac68k` (2-byte packed alignment).
#[repr(C, packed(2))]
struct AEDesc {
    descriptor_type: u32,
    data_handle: *mut c_void,
}

const _: () =
    assert!(std::mem::size_of::<AEDesc>() == 12 && std::mem::offset_of!(AEDesc, data_handle) == 4);

unsafe extern "C" {
    fn dlopen(path: *const c_char, mode: c_int) -> *mut c_void;
    fn dlsym(handle: *mut c_void, symbol: *const c_char) -> *mut c_void;
}

type FnCfDictionaryCreate = unsafe extern "C" fn(
    allocator: *const c_void,
    keys: *const *const c_void,
    values: *const *const c_void,
    num_values: isize,
    key_callbacks: *const c_void,
    value_callbacks: *const c_void,
) -> *const c_void;
type FnCfRelease = unsafe extern "C" fn(cf: *const c_void);
type FnAxIsProcessTrusted = unsafe extern "C" fn() -> u8;
type FnAxIsProcessTrustedWithOptions = unsafe extern "C" fn(options: *const c_void) -> u8;
type FnCgBool = unsafe extern "C" fn() -> bool;
type FnAeCreateDesc = unsafe extern "C" fn(
    type_code: u32,
    data_ptr: *const c_void,
    data_size: isize,
    result: *mut AEDesc,
) -> i32;
type FnAeDisposeDesc = unsafe extern "C" fn(desc: *mut AEDesc) -> i32;
type FnAeDeterminePermission = unsafe extern "C" fn(
    target: *const AEDesc,
    event_class: u32,
    event_id: u32,
    ask_user_if_needed: u8,
) -> i32;

struct Frameworks {
    cf_dictionary_create: Option<FnCfDictionaryCreate>,
    cf_release: Option<FnCfRelease>,
    cf_boolean_true: *const c_void,
    cf_dict_key_cb: *const c_void,
    cf_dict_val_cb: *const c_void,
    ax_is_trusted: Option<FnAxIsProcessTrusted>,
    ax_is_trusted_with_options: Option<FnAxIsProcessTrustedWithOptions>,
    ax_prompt_key: *const c_void,
    cg_preflight_screen: Option<FnCgBool>,
    cg_request_screen: Option<FnCgBool>,
    cg_preflight_listen: Option<FnCgBool>,
    cg_request_listen: Option<FnCgBool>,
    ae_create_desc: Option<FnAeCreateDesc>,
    ae_dispose_desc: Option<FnAeDisposeDesc>,
    ae_determine_permission: Option<FnAeDeterminePermission>,
}

// SAFETY: All fields are immutable process-lifetime pointers to Apple system framework symbols.
unsafe impl Send for Frameworks {}
// SAFETY: All fields are immutable process-lifetime pointers to Apple system framework symbols.
unsafe impl Sync for Frameworks {}

unsafe fn load_sym(handle: *mut c_void, name: &CStr) -> *mut c_void {
    if handle.is_null() {
        ptr::null_mut()
    } else {
        // SAFETY: Caller passes a valid `dlopen` handle and NUL-terminated symbol name.
        unsafe { dlsym(handle, name.as_ptr()) }
    }
}

unsafe fn load_fn<T: Copy>(handle: *mut c_void, name: &CStr) -> Option<T> {
    // SAFETY: Caller guarantees `handle` is valid and `T` matches the symbol's C function pointer ABI.
    let sym = unsafe { load_sym(handle, name) };
    if sym.is_null() {
        None
    } else {
        // SAFETY: `sym` is non-null and caller guarantees `T` is a pointer-sized C function pointer type.
        Some(unsafe { std::mem::transmute_copy(&sym) })
    }
}

unsafe fn load_cf_global(handle: *mut c_void, name: &CStr) -> *const c_void {
    // SAFETY: Caller guarantees `handle` is valid and `name` refers to a `CFTypeRef` global symbol.
    let sym = unsafe { load_sym(handle, name) } as *const *const c_void;
    if sym.is_null() {
        ptr::null()
    } else {
        // SAFETY: CoreFoundation global pointer symbols are initialized constant storage for process lifetime.
        unsafe { *sym }
    }
}

fn frameworks() -> &'static Frameworks {
    static LOADED: OnceLock<Frameworks> = OnceLock::new();
    // SAFETY: Loads fixed macOS system frameworks via `dlopen` (kept open for process lifetime) and
    // binds each symbol to its documented Apple C ABI signature.
    LOADED.get_or_init(|| unsafe {
        let cf = dlopen(
            c"/System/Library/Frameworks/CoreFoundation.framework/CoreFoundation".as_ptr(),
            RTLD_LAZY | RTLD_LOCAL,
        );
        let ax = dlopen(
            c"/System/Library/Frameworks/ApplicationServices.framework/ApplicationServices"
                .as_ptr(),
            RTLD_LAZY | RTLD_LOCAL,
        );
        let cg = dlopen(
            c"/System/Library/Frameworks/CoreGraphics.framework/CoreGraphics".as_ptr(),
            RTLD_LAZY | RTLD_LOCAL,
        );
        let cs = dlopen(
            c"/System/Library/Frameworks/CoreServices.framework/CoreServices".as_ptr(),
            RTLD_LAZY | RTLD_LOCAL,
        );

        Frameworks {
            cf_dictionary_create: load_fn(cf, c"CFDictionaryCreate"),
            cf_release: load_fn(cf, c"CFRelease"),
            cf_boolean_true: load_cf_global(cf, c"kCFBooleanTrue"),
            cf_dict_key_cb: load_sym(cf, c"kCFTypeDictionaryKeyCallBacks"),
            cf_dict_val_cb: load_sym(cf, c"kCFTypeDictionaryValueCallBacks"),
            ax_is_trusted: load_fn(ax, c"AXIsProcessTrusted"),
            ax_is_trusted_with_options: load_fn(ax, c"AXIsProcessTrustedWithOptions"),
            ax_prompt_key: load_cf_global(ax, c"kAXTrustedCheckOptionPrompt"),
            cg_preflight_screen: load_fn(cg, c"CGPreflightScreenCaptureAccess"),
            cg_request_screen: load_fn(cg, c"CGRequestScreenCaptureAccess"),
            cg_preflight_listen: load_fn(cg, c"CGPreflightListenEventAccess"),
            cg_request_listen: load_fn(cg, c"CGRequestListenEventAccess"),
            ae_create_desc: load_fn(cs, c"AECreateDesc"),
            ae_dispose_desc: load_fn(cs, c"AEDisposeDesc"),
            ae_determine_permission: load_fn(cs, c"AEDeterminePermissionToAutomateTarget"),
        }
    })
}

pub const CORE_PERMISSION_IDS: &[&str] = &[
    "full_disk_access",
    "accessibility",
    "automation",
    "local_network",
    "screen_recording",
    "developer_tools",
    "app_management",
];

pub const ALL_PERMISSION_IDS: &[&str] = &[
    "full_disk_access",
    "accessibility",
    "automation",
    "local_network",
    "screen_recording",
    "developer_tools",
    "app_management",
    "input_monitoring",
];

struct DefaultAutoTarget {
    bundle_id: &'static str,
    name: &'static str,
    app_paths: &'static [&'static str],
    always_include: bool,
}

const DEFAULT_AUTOMATION_TARGETS: &[DefaultAutoTarget] = &[
    DefaultAutoTarget {
        bundle_id: "com.apple.systemevents",
        name: "System Events",
        app_paths: &["/System/Library/CoreServices/System Events.app"],
        always_include: true,
    },
    DefaultAutoTarget {
        bundle_id: "com.apple.finder",
        name: "Finder",
        app_paths: &["/System/Library/CoreServices/Finder.app"],
        always_include: true,
    },
    DefaultAutoTarget {
        bundle_id: "com.apple.Terminal",
        name: "Terminal",
        app_paths: &["/System/Applications/Utilities/Terminal.app"],
        always_include: true,
    },
    DefaultAutoTarget {
        bundle_id: "com.apple.Safari",
        name: "Safari",
        app_paths: &[
            "/Applications/Safari.app",
            "/System/Cryptexes/App/System/Applications/Safari.app",
        ],
        always_include: false,
    },
    DefaultAutoTarget {
        bundle_id: "com.google.Chrome",
        name: "Google Chrome",
        app_paths: &["/Applications/Google Chrome.app"],
        always_include: false,
    },
    DefaultAutoTarget {
        bundle_id: "company.thebrowser.Browser",
        name: "Arc",
        app_paths: &["/Applications/Arc.app"],
        always_include: false,
    },
    DefaultAutoTarget {
        bundle_id: "com.googlecode.iterm2",
        name: "iTerm2",
        app_paths: &["/Applications/iTerm.app"],
        always_include: false,
    },
];

#[derive(Clone, Debug, Serialize)]
pub struct AutomationTargetStatus {
    pub bundle_id: String,
    pub name: String,
    pub status: &'static str,
}

#[derive(Clone, Debug, Serialize)]
pub struct PermissionEntry {
    pub id: &'static str,
    pub group: &'static str,
    pub status: &'static str,
    pub trigger_mode: &'static str,
    pub needs_restart: bool,
    pub settings_url: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub targets: Option<Vec<AutomationTargetStatus>>,
}

#[derive(Clone, Debug, Serialize)]
pub struct PermissionsSnapshot {
    pub bundle: BundleInfo,
    pub signing: SigningInfo,
    pub running_mode: &'static str,
    pub can_prompt_gui: bool,
    pub permissions: Vec<PermissionEntry>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestPermissionsInput {
    #[serde(default)]
    pub ids: Vec<String>,
    #[serde(default)]
    pub automation_targets: Vec<String>,
    #[serde(default = "default_true")]
    pub open_settings: bool,
    #[serde(default)]
    pub reveal_app: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenSettingsInput {
    pub id: String,
    #[serde(default)]
    pub reveal_app: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct RequestPermissionsResult {
    pub requested: Vec<String>,
    pub opened_settings: Vec<String>,
    pub revealed_app: bool,
    pub notes: Vec<String>,
    pub snapshot: PermissionsSnapshot,
}

#[derive(Clone, Debug, Serialize)]
pub struct SetupSigningResult {
    pub signing: SigningInfo,
    pub restarting: bool,
    pub message: String,
}

fn default_true() -> bool {
    true
}

pub fn settings_url_for(id: &str) -> Option<&'static str> {
    match id {
        "full_disk_access" => {
            Some("x-apple.systempreferences:com.apple.preference.security?Privacy_AllFiles")
        }
        "accessibility" => {
            Some("x-apple.systempreferences:com.apple.preference.security?Privacy_Accessibility")
        }
        "automation" => {
            Some("x-apple.systempreferences:com.apple.preference.security?Privacy_Automation")
        }
        "local_network" => {
            Some("x-apple.systempreferences:com.apple.preference.security?Privacy_LocalNetwork")
        }
        "screen_recording" => {
            Some("x-apple.systempreferences:com.apple.preference.security?Privacy_ScreenCapture")
        }
        "developer_tools" => {
            Some("x-apple.systempreferences:com.apple.preference.security?Privacy_DevTools")
        }
        "app_management" => {
            Some("x-apple.systempreferences:com.apple.preference.security?Privacy_AppBundles")
        }
        "input_monitoring" => {
            Some("x-apple.systempreferences:com.apple.preference.security?Privacy_ListenEvent")
        }
        "privacy_root" => Some("x-apple.systempreferences:com.apple.preference.security?Privacy"),
        _ => None,
    }
}

pub fn open_settings_pane(id: &str, reveal_app: bool, scope: Option<Scope>) -> io::Result<()> {
    if id == "reveal_app" {
        let target = preferred_reveal_target(scope);
        return bundle::reveal_in_finder(&target);
    }
    let url = settings_url_for(id).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unknown permission id {id:?}"),
        )
    })?;
    let status = Command::new("/usr/bin/open")
        .arg(url)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()?;
    if !status.success() {
        return Err(io::Error::other(format!(
            "open System Settings exited with {status}"
        )));
    }
    if reveal_app {
        let target = preferred_reveal_target(scope);
        let _ = bundle::reveal_in_finder(&target);
    }
    Ok(())
}

pub fn preferred_reveal_target(scope: Option<Scope>) -> PathBuf {
    let info = bundle::current_bundle_info(scope);
    if let Some(path) = info.bundle_path {
        let p = PathBuf::from(path);
        if p.exists() {
            return p;
        }
    }
    if let Ok(app) = bundle::app_bundle_path(scope.unwrap_or(Scope::User))
        && app.exists()
    {
        return app;
    }
    PathBuf::from(info.executable_path)
}

fn check_full_disk_access() -> &'static str {
    let mut candidates: Vec<PathBuf> = Vec::with_capacity(5);
    if let Ok(h) = home() {
        candidates.push(h.join("Library/Application Support/com.apple.TCC/TCC.db"));
        candidates.push(h.join("Library/Safari/Bookmarks.plist"));
        candidates.push(h.join("Library/Messages/chat.db"));
    }
    candidates.push(PathBuf::from(
        "/Library/Application Support/com.apple.TCC/TCC.db",
    ));
    candidates.push(PathBuf::from(
        "/Library/Preferences/com.apple.TimeMachine.plist",
    ));

    let mut saw_denied = false;
    for path in candidates {
        match File::open(&path) {
            Ok(_) => return "granted",
            Err(err) if err.kind() == io::ErrorKind::PermissionDenied => saw_denied = true,
            Err(_) => {}
        }
    }
    if saw_denied { "denied" } else { "unknown" }
}

fn check_accessibility(prompt: bool) -> &'static str {
    let fw = frameworks();
    if prompt
        && let (Some(ax_opts), Some(dict_create), Some(cf_release)) = (
            fw.ax_is_trusted_with_options,
            fw.cf_dictionary_create,
            fw.cf_release,
        )
        && !fw.ax_prompt_key.is_null()
        && !fw.cf_boolean_true.is_null()
    {
        // SAFETY: `keys` and `vals` are valid 1-element arrays of CoreFoundation constants; `dict` is released via `cf_release`.
        unsafe {
            let keys = [fw.ax_prompt_key];
            let vals = [fw.cf_boolean_true];
            let dict = dict_create(
                ptr::null(),
                keys.as_ptr(),
                vals.as_ptr(),
                1,
                fw.cf_dict_key_cb,
                fw.cf_dict_val_cb,
            );
            if !dict.is_null() {
                let trusted = ax_opts(dict) != 0;
                cf_release(dict);
                return if trusted { "granted" } else { "denied" };
            }
        }
    }
    if let Some(ax) = fw.ax_is_trusted {
        // SAFETY: `AXIsProcessTrusted` takes no arguments and returns a `Boolean`.
        return if unsafe { ax() } != 0 {
            "granted"
        } else {
            "denied"
        };
    }
    "unknown"
}

fn check_cg_access(
    preflight: Option<FnCgBool>,
    request: Option<FnCgBool>,
    prompt: bool,
) -> &'static str {
    let f = if prompt { request } else { preflight };
    // SAFETY: `CGPreflight*`/`CGRequest*` take no arguments and return a `bool`.
    match f.map(|f| unsafe { f() }) {
        Some(true) => "granted",
        Some(false) => "denied",
        None => "unknown",
    }
}

fn check_screen_recording(prompt: bool) -> &'static str {
    let fw = frameworks();
    check_cg_access(fw.cg_preflight_screen, fw.cg_request_screen, prompt)
}

fn check_input_monitoring(prompt: bool) -> &'static str {
    let fw = frameworks();
    check_cg_access(fw.cg_preflight_listen, fw.cg_request_listen, prompt)
}

fn ae_inflight() -> &'static Mutex<HashSet<String>> {
    static SET: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    SET.get_or_init(|| Mutex::new(HashSet::new()))
}

fn check_automation_target_raw(bundle_id: &str, ask_user: bool) -> &'static str {
    let fw = frameworks();
    let (Some(create_desc), Some(dispose_desc), Some(determine)) = (
        fw.ae_create_desc,
        fw.ae_dispose_desc,
        fw.ae_determine_permission,
    ) else {
        return "unknown";
    };

    let mut desc = AEDesc {
        descriptor_type: 0,
        data_handle: ptr::null_mut(),
    };
    let bytes = bundle_id.as_bytes();
    // SAFETY: `bytes` is valid for `bytes.len()` bytes and `desc` is a valid mutable `AEDesc` out-parameter.
    let rc = unsafe {
        create_desc(
            TYPE_APPLICATION_BUNDLE_ID,
            bytes.as_ptr().cast(),
            bytes.len() as isize,
            &mut desc,
        )
    };
    if rc != 0 {
        return "unknown";
    }
    // SAFETY: `desc` was successfully initialized by `AECreateDesc` above and remains valid until `AEDisposeDesc`.
    let status = unsafe { determine(&desc, TYPE_WILD_CARD, TYPE_WILD_CARD, u8::from(ask_user)) };
    // SAFETY: `desc` was initialized by `AECreateDesc` and is disposed exactly once here.
    unsafe {
        let _ = dispose_desc(&mut desc);
    }
    match status {
        0 => "granted",
        ERR_AE_EVENT_WOULD_REQUIRE_USER_CONSENT => "not_determined",
        ERR_AE_EVENT_NOT_PERMITTED => "denied",
        PROC_NOT_FOUND => "not_running",
        _ => "unknown",
    }
}

/// Bounded, deduplicated Automation probe.
/// `AEDeterminePermissionToAutomateTarget` can block indefinitely if the target app's
/// AppleEvent port is unresponsive (e.g., modal sheet or App Nap). Bounding each probe
/// and deduplicating by bundle ID ensures `GET /system/permissions` stays fast and never
/// leaks unbounded worker threads.
fn check_automation_target_bounded(
    bundle_id: &str,
    ask_user: bool,
    timeout: Duration,
) -> &'static str {
    let key = format!("{bundle_id}:{}", u8::from(ask_user));
    {
        let mut set = ae_inflight().lock().unwrap_or_else(|e| e.into_inner());
        if !set.insert(key.clone()) {
            return "unknown";
        }
    }
    let (tx, rx) = mpsc::channel();
    let bid = bundle_id.to_owned();
    let spawn_res = thread::Builder::new()
        .name("mygo-ae-probe".into())
        .spawn(move || {
            let result = check_automation_target_raw(&bid, ask_user);
            {
                let mut set = ae_inflight().lock().unwrap_or_else(|e| e.into_inner());
                set.remove(&key);
            }
            let _ = tx.send(result);
        });
    if spawn_res.is_err() {
        let mut set = ae_inflight().lock().unwrap_or_else(|e| e.into_inner());
        set.remove(&format!("{bundle_id}:{}", u8::from(ask_user)));
        return "unknown";
    }
    rx.recv_timeout(timeout).unwrap_or("unknown")
}

fn nudge_app_background(bundle_id: &str) {
    let _ = Command::new("/usr/bin/open")
        .args(["-g", "-j", "-b", bundle_id])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

fn installed_automation_targets(extra: &[String]) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    for item in DEFAULT_AUTOMATION_TARGETS {
        let present = item.always_include
            || item.app_paths.iter().any(|p| Path::new(p).exists())
            || home().ok().is_some_and(|h| {
                item.app_paths
                    .iter()
                    .any(|p| p.strip_prefix("/").is_some_and(|rel| h.join(rel).exists()))
            });
        if present {
            out.push((item.bundle_id.to_owned(), item.name.to_owned()));
        }
    }
    for custom in extra {
        let trimmed = custom.trim();
        if trimmed.is_empty()
            || trimmed.len() > 160
            || !trimmed
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        {
            continue;
        }
        if !out.iter().any(|(id, _)| id == trimmed) {
            let label = trimmed.rsplit('.').next().unwrap_or(trimmed).to_owned();
            out.push((trimmed.to_owned(), label));
        }
    }
    out
}

fn probe_automation(
    extra: &[String],
    ask_user: bool,
) -> (Vec<AutomationTargetStatus>, &'static str) {
    let explicit_only = ask_user && !extra.is_empty();
    let targets = installed_automation_targets(extra);
    let results: Vec<AutomationTargetStatus> = if !ask_user {
        // Probe all targets concurrently so one unresponsive target caps total latency at 600ms.
        let handles: Vec<_> = targets
            .into_iter()
            .map(|(bundle_id, name)| {
                let bid = bundle_id.clone();
                let handle = thread::spawn(move || {
                    check_automation_target_bounded(&bid, false, Duration::from_millis(600))
                });
                (bundle_id, name, handle)
            })
            .collect();
        handles
            .into_iter()
            .map(|(bundle_id, name, handle)| {
                let status = handle.join().unwrap_or("unknown");
                AutomationTargetStatus {
                    bundle_id,
                    name,
                    status,
                }
            })
            .collect()
    } else {
        let mut out = Vec::with_capacity(targets.len());
        for (bundle_id, name) in targets {
            let should_ask = !explicit_only || extra.iter().any(|e| e.trim() == bundle_id);
            let timeout = if should_ask {
                Duration::from_secs(60)
            } else {
                Duration::from_millis(600)
            };
            let mut status = check_automation_target_bounded(&bundle_id, should_ask, timeout);
            // `AEDeterminePermissionToAutomateTarget` requires the target app to be running.
            // On explicit user request, start headless System Events or explicitly requested targets.
            if should_ask
                && status == "not_running"
                && (bundle_id == "com.apple.systemevents"
                    || extra.iter().any(|e| e.trim() == bundle_id))
            {
                nudge_app_background(&bundle_id);
                thread::sleep(Duration::from_millis(350));
                status = check_automation_target_bounded(&bundle_id, true, Duration::from_secs(60));
            }
            out.push(AutomationTargetStatus {
                bundle_id,
                name,
                status,
            });
        }
        out
    };

    let summary = if results.is_empty() {
        "manual"
    } else if results.iter().all(|t| t.status == "granted") {
        "granted"
    } else if results.iter().any(|t| t.status == "denied") {
        "denied"
    } else if results.iter().any(|t| t.status == "granted") {
        "partial"
    } else if results.iter().any(|t| t.status == "not_determined") {
        "not_determined"
    } else {
        "manual"
    };
    (results, summary)
}

/// Trigger a lightweight mDNS service-discovery packet so macOS evaluates Local Network privacy
/// for this daemon process (prompting the user once if undetermined).
fn trigger_local_network_prompt() -> &'static str {
    // Standard read-only DNS-SD query for `_services._dns-sd._udp.local.` PTR.
    const MDNS_QUERY: &[u8] = &[
        0x00, 0x00, // ID = 0
        0x00, 0x00, // Standard query
        0x00, 0x01, // QDCOUNT = 1
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 9, b'_', b's', b'e', b'r', b'v', b'i', b'c', b'e',
        b's', 7, b'_', b'd', b'n', b's', b'-', b's', b'd', 4, b'_', b'u', b'd', b'p', 5, b'l',
        b'o', b'c', b'a', b'l', 0x00, 0x00, 0x0c, // QTYPE = PTR
        0x00, 0x01, // QCLASS = IN
    ];
    let Ok(sock) = UdpSocket::bind("0.0.0.0:0") else {
        return "manual";
    };
    let _ = sock.set_write_timeout(Some(Duration::from_millis(500)));
    match sock.send_to(MDNS_QUERY, "224.0.0.251:5353") {
        Ok(_) => "manual",
        Err(err)
            if err.kind() == io::ErrorKind::PermissionDenied || err.raw_os_error() == Some(65) =>
        {
            "denied"
        }
        Err(_) => "manual",
    }
}

pub fn collect_snapshot(
    scope: Option<Scope>,
    running_mode: &'static str,
    extra_targets: &[String],
) -> PermissionsSnapshot {
    let bundle = bundle::current_bundle_info(scope);
    let sign_target = bundle
        .bundle_path
        .as_deref()
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(&bundle.executable_path));
    let signing = signing::inspect_signing(&sign_target);
    let can_prompt_gui = running_mode != "service_system";
    let (auto_targets, auto_summary) = probe_automation(extra_targets, false);

    let entry = |id, group, status, trigger_mode, needs_restart, targets| PermissionEntry {
        id,
        group,
        status,
        trigger_mode,
        needs_restart,
        settings_url: settings_url_for(id).unwrap(),
        targets,
    };
    let permissions = vec![
        entry(
            "full_disk_access",
            "core",
            check_full_disk_access(),
            "settings_only",
            true,
            None,
        ),
        entry(
            "accessibility",
            "core",
            check_accessibility(false),
            "prompt_and_settings",
            false,
            None,
        ),
        entry(
            "automation",
            "core",
            auto_summary,
            "direct_dialog",
            false,
            Some(auto_targets),
        ),
        entry(
            "local_network",
            "core",
            "manual",
            "prompt_and_settings",
            false,
            None,
        ),
        entry(
            "screen_recording",
            "core",
            check_screen_recording(false),
            "prompt_and_settings",
            true,
            None,
        ),
        entry(
            "developer_tools",
            "core",
            "manual",
            "settings_only",
            false,
            None,
        ),
        entry(
            "app_management",
            "core",
            "manual",
            "settings_only",
            false,
            None,
        ),
        entry(
            "input_monitoring",
            "optional",
            check_input_monitoring(false),
            "prompt_and_settings",
            true,
            None,
        ),
    ];

    PermissionsSnapshot {
        bundle,
        signing,
        running_mode,
        can_prompt_gui,
        permissions,
    }
}

pub fn request_permissions(
    scope: Option<Scope>,
    running_mode: &'static str,
    input: RequestPermissionsInput,
) -> io::Result<RequestPermissionsResult> {
    if running_mode == "service_system" {
        return Err(io::Error::other(
            "macOS permission prompts require the user-scope LaunchAgent (run without --system)",
        ));
    }

    let targets: Vec<String> = if input.ids.is_empty() {
        CORE_PERMISSION_IDS
            .iter()
            .map(|s| (*s).to_owned())
            .collect()
    } else {
        for id in &input.ids {
            if !ALL_PERMISSION_IDS.contains(&id.as_str()) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("unknown permission id {id:?}"),
                ));
            }
        }
        input.ids.clone()
    };

    let mut requested = Vec::new();
    let mut opened_settings = Vec::new();
    let mut notes = Vec::new();

    let prompt_if_needed = |check: fn(bool) -> &'static str| {
        if check(false) != "granted" {
            let _ = check(true);
        }
    };
    for id in &targets {
        requested.push(id.clone());
        match id.as_str() {
            "accessibility" => prompt_if_needed(check_accessibility),
            "screen_recording" => prompt_if_needed(check_screen_recording),
            "input_monitoring" => prompt_if_needed(check_input_monitoring),
            "automation" => {
                let _ = probe_automation(&input.automation_targets, true);
            }
            "local_network" if trigger_local_network_prompt() == "denied" => {
                notes.push(
                    "Local Network packet was rejected by macOS; toggle MyGo Harness on in System Settings -> Privacy & Security -> Local Network.".into(),
                );
            }
            _ => {}
        }
    }

    let snapshot = collect_snapshot(scope, running_mode, &input.automation_targets);

    // Open System Settings for requested items that still need manual toggling.
    // When requesting a single item, always open its pane if open_settings=true.
    // When requesting multiple items, open the first ungranted manual/toggle pane so
    // System Settings doesn't rapidly fight itself across 6 panes at once.
    if input.open_settings {
        let single = targets.len() == 1;
        for id in &targets {
            let entry = snapshot.permissions.iter().find(|p| p.id == id);
            let needs_settings = single
                || entry
                    .is_some_and(|p| p.status != "granted" && p.trigger_mode != "direct_dialog");
            if needs_settings {
                if open_settings_pane(id, false, scope).is_ok() {
                    opened_settings.push(id.clone());
                }
                if !single {
                    break;
                }
            }
        }
    }

    let mut revealed_app = false;
    if input.reveal_app {
        let app = preferred_reveal_target(scope);
        if bundle::reveal_in_finder(&app).is_ok() {
            revealed_app = true;
        }
    }

    if !snapshot.signing.persists_across_updates {
        notes.push(
            "MyGo Harness.app is currently ad-hoc signed; enable local self-signing so granted permissions survive future updates.".into(),
        );
    }

    Ok(RequestPermissionsResult {
        requested,
        opened_settings,
        revealed_app,
        notes,
        snapshot,
    })
}

/// Set up or repair local self-signing (`MyGo Local Signing`) and re-sign `MyGo.app`.
pub fn setup_local_signing(scope: Scope) -> io::Result<SigningInfo> {
    if scope == Scope::System {
        return Err(io::Error::other(
            "local self-signing is only supported for user-scope installs (LaunchAgent)",
        ));
    }
    let current_exe = std::env::current_exe()
        .and_then(fs::canonicalize)
        .or_else(|_| std::env::current_exe())?;
    let outcome = bundle::install_bundle_from_binary(
        Scope::User,
        &current_exe,
        crate::VERSION,
        bundle::BundleSignPolicy::RequireLocalSigning,
    )?;
    if !outcome.signing.persists_across_updates {
        return Err(io::Error::other(format!(
            "re-signed {} with {}, but designated requirement still does not persist across updates",
            outcome.bundle.display(),
            DEFAULT_SIGNING_IDENTITY
        )));
    }
    Ok(outcome.signing)
}
