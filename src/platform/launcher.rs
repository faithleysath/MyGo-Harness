use super::{install, service};
use crate::update;
use mygo_host::proc_cage::RESTART_ENV;
use std::{
    env, io,
    mem::size_of,
    os::windows::process::CommandExt,
    process::{Command, ExitCode, Stdio},
    ptr::{null, null_mut},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    thread,
};
use windows_sys::Win32::{
    Foundation::{
        CloseHandle, ERROR_ALREADY_EXISTS, GetLastError, HANDLE, HWND, LPARAM, LRESULT, POINT,
        WPARAM,
    },
    System::{
        Console::{FreeConsole, GetConsoleWindow},
        LibraryLoader::GetModuleHandleW,
        Threading::{CREATE_NO_WINDOW, CreateMutexW},
    },
    UI::{
        Shell::{
            NIF_ICON, NIF_MESSAGE, NIF_TIP, NIM_ADD, NIM_DELETE, NOTIFYICONDATAW, Shell_NotifyIconW,
        },
        WindowsAndMessaging::{
            AppendMenuW, CreatePopupMenu, CreateWindowExW, DefWindowProcW, DestroyMenu,
            DestroyWindow, DispatchMessageW, FindWindowW, GetCursorPos, GetMessageW, LoadIconW,
            MB_ICONERROR, MB_ICONINFORMATION, MB_OK, MF_GRAYED, MF_SEPARATOR, MF_STRING, MSG,
            MessageBoxW, PostMessageW, PostQuitMessage, RegisterClassW, RegisterWindowMessageW,
            SetForegroundWindow, TPM_NONOTIFY, TPM_RETURNCMD, TPM_RIGHTBUTTON, TrackPopupMenu,
            TranslateMessage, WM_APP, WM_DESTROY, WM_LBUTTONDBLCLK, WM_NULL, WM_RBUTTONUP,
            WNDCLASSW,
        },
    },
};

const CLASS: &str = "MyGOHarness.Launcher.Window";
const MUTEX: &str = "Local\\MyGOHarness.Launcher";
const UPDATE_MESSAGE: &str = "MyGOHarness.Launcher.BinaryUpdated";

const TRAY_MESSAGE: u32 = WM_APP + 1;
const WORK_MESSAGE: u32 = WM_APP + 2;
const OPEN: usize = 1;
const UPDATE: usize = 2;
const START_SERVICE: usize = 3;
const STOP_SERVICE: usize = 4;
const EXIT: usize = 5;
const UNINSTALL: usize = 6;

static UPDATE_MESSAGE_ID: AtomicU32 = AtomicU32::new(0);
static TASKBAR_MESSAGE_ID: AtomicU32 = AtomicU32::new(0);
static RESTART_REQUESTED: AtomicBool = AtomicBool::new(false);
static TASKBAR_RECREATED: AtomicBool = AtomicBool::new(false);
static WORK_READY: AtomicBool = AtomicBool::new(false);
static TRAY_EVENTS: AtomicU32 = AtomicU32::new(0);

type WorkResult = io::Result<Option<&'static str>>;

struct State {
    icon: NOTIFYICONDATAW,
    result: Arc<Mutex<Option<WorkResult>>>,
    work: Option<usize>,
    restart: bool,
    exit_requested: bool,
}

struct Handle(HANDLE);
impl Drop for Handle {
    fn drop(&mut self) {
        // SAFETY: `self.0` is a valid owned Win32 kernel handle created by `CreateMutexW`.
        unsafe { CloseHandle(self.0) };
    }
}

fn wide(text: &str) -> Vec<u16> {
    text.encode_utf16().chain(Some(0)).collect()
}

fn message(text: &str, error: bool) {
    // SAFETY: Temporary UTF-16 buffers live for the duration of the synchronous `MessageBoxW` call.
    unsafe {
        MessageBoxW(
            null_mut(),
            wide(text).as_ptr(),
            wide("MyGo Harness").as_ptr(),
            MB_OK
                | if error {
                    MB_ICONERROR
                } else {
                    MB_ICONINFORMATION
                },
        );
    }
}

fn service_action(action: service::Action) -> io::Result<()> {
    if service::run(install::Scope::User, action)? == ExitCode::SUCCESS {
        Ok(())
    } else {
        Err(io::Error::other(
            "Service operation failed. Check the service logs for details.",
        ))
    }
}

fn open_webui() -> io::Result<()> {
    let info = service::runtime(install::Scope::User)?;
    crate::cli::webui::WebLink::new(info.listen, &info.token)?.open()
}

fn perform(action: usize) -> WorkResult {
    let scope = install::Scope::User;
    match action {
        0 => {
            if service::bootstrap_launcher(scope)? {
                open_webui()?;
            }
            Ok(None)
        }
        OPEN => {
            open_webui()?;
            Ok(None)
        }
        START_SERVICE => {
            service_action(service::Action::Start)?;
            Ok(Some("Service started."))
        }
        STOP_SERVICE => {
            service_action(service::Action::Stop)?;
            Ok(Some("Service stopped."))
        }
        UNINSTALL => {
            service_action(service::Action::Uninstall {
                remove_binary: true,
            })?;
            Ok(None)
        }
        UPDATE => {
            if update::run(scope, None, None)? {
                Ok(Some("Update installed. The tray launcher will restart."))
            } else {
                Ok(Some("MyGo Harness is already up to date."))
            }
        }
        _ => Ok(None),
    }
}

fn start_work(hwnd: HWND, state: &mut State, action: usize) {
    if state.work.is_some() {
        return;
    }
    state.work = Some(action);
    let result = Arc::clone(&state.result);
    let hwnd = hwnd as usize;
    thread::spawn(move || {
        let completed = perform(action);
        *result.lock().unwrap_or_else(|e| e.into_inner()) = Some(completed);
        // SAFETY: `PostMessageW` is thread-safe and safely ignores stale HWNDs if the window closed.
        unsafe { PostMessageW(hwnd as HWND, WORK_MESSAGE, 0, 0) };
    });
}

fn menu_item(
    menu: windows_sys::Win32::UI::WindowsAndMessaging::HMENU,
    id: usize,
    label: &str,
    enabled: bool,
) {
    // SAFETY: `menu` is a live HMENU created in `show_menu` and `wide(label)` stays alive across `AppendMenuW`.
    unsafe {
        AppendMenuW(
            menu,
            MF_STRING | if enabled { 0 } else { MF_GRAYED },
            id,
            wide(label).as_ptr(),
        )
    };
}

fn show_menu(hwnd: HWND, state: &mut State) {
    let scope = install::Scope::User;
    let idle = state.work.is_none();
    let runtime = service::runtime(scope);
    let (running, status) = match &runtime {
        Ok(_) => (Some(true), "Service running"),
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            match service::is_installed(scope) {
                Ok(true) => (Some(false), "Service stopped"),
                Ok(false) => (None, "Service not installed"),
                Err(_) => (None, "Service unavailable"),
            }
        }
        Err(_) => (None, "Service unavailable"),
    };
    let info = runtime.as_ref().ok();
    let address = info.map_or_else(|| "—".to_owned(), |info| info.listen.to_string());
    // Build metadata is available via --version; keep the release labels compact here.
    fn release(version: &str) -> &str {
        version
            .split_once('+')
            .map_or(version, |(release, _)| release)
    }
    let tray = release(crate::VERSION);
    let service = info.map_or("—", |info| info.version.as_deref().map_or("?", release));
    let version = if service == tray {
        format!("Service / Tray  {tray}")
    } else {
        format!("Service {service} · Tray {tray}")
    };
    // SAFETY: Creates, displays, and destroys a Win32 popup menu on the window thread with valid `hwnd` and `POINT`.
    unsafe {
        let menu = CreatePopupMenu();
        if menu.is_null() {
            return;
        }
        menu_item(menu, 0, status, false);
        menu_item(menu, 0, &format!("Listen  {address}"), false);
        menu_item(menu, 0, &version, false);
        AppendMenuW(menu, MF_SEPARATOR, 0, null());
        menu_item(menu, UPDATE, "Check for updates", idle);
        menu_item(menu, OPEN, "Open WebUI", idle && running == Some(true));
        if running == Some(true) {
            menu_item(menu, STOP_SERVICE, "Stop service", idle);
        } else {
            menu_item(
                menu,
                START_SERVICE,
                "Start service",
                idle && running == Some(false),
            );
        }
        menu_item(menu, UNINSTALL, "Uninstall MyGo Harness", idle);
        AppendMenuW(menu, MF_SEPARATOR, 0, null());
        menu_item(menu, EXIT, "Exit tray", true);
        let mut point = POINT::default();
        GetCursorPos(&mut point);
        SetForegroundWindow(hwnd);
        let command = TrackPopupMenu(
            menu,
            TPM_RETURNCMD | TPM_NONOTIFY | TPM_RIGHTBUTTON,
            point.x,
            point.y,
            0,
            hwnd,
            null(),
        ) as usize;
        DestroyMenu(menu);
        PostMessageW(hwnd, WM_NULL, 0, 0);
        if command == EXIT {
            state.exit_requested = true;
        } else if command != 0 {
            start_work(hwnd, state, command);
        }
    }
}

// Modal Windows UI can dispatch messages recursively. Record events here and handle
// them in the outer loop, where no mutable state is borrowed across a modal call.
unsafe extern "system" fn window_proc(
    hwnd: HWND,
    msg: u32,
    wparam: WPARAM,
    lparam: LPARAM,
) -> LRESULT {
    if msg != 0 && msg == UPDATE_MESSAGE_ID.load(Ordering::Relaxed) {
        RESTART_REQUESTED.store(true, Ordering::Release);
        return 0;
    }
    if msg != 0 && msg == TASKBAR_MESSAGE_ID.load(Ordering::Relaxed) {
        TASKBAR_RECREATED.store(true, Ordering::Release);
        return 0;
    }
    match msg {
        TRAY_MESSAGE if lparam as u32 == WM_RBUTTONUP => {
            TRAY_EVENTS.fetch_or(1, Ordering::Release);
        }
        TRAY_MESSAGE if lparam as u32 == WM_LBUTTONDBLCLK => {
            TRAY_EVENTS.fetch_or(2, Ordering::Release);
        }
        WORK_MESSAGE => {
            WORK_READY.store(true, Ordering::Release);
            return 0;
        }
        WM_DESTROY => {
            // SAFETY: Posting WM_QUIT on the window thread terminates the message loop cleanly.
            unsafe { PostQuitMessage(0) };
            return 0;
        }
        // SAFETY: Forwards unhandled messages to Win32's default window procedure with untouched parameters.
        _ => return unsafe { DefWindowProcW(hwnd, msg, wparam, lparam) },
    }
    // GetMessageW can dispatch a sent tray callback and keep waiting. A posted
    // message makes it return so the outer loop can handle the pending click.
    // SAFETY: `hwnd` is the active window handle passed into `window_proc`.
    unsafe { PostMessageW(hwnd, WM_NULL, 0, 0) };
    0
}

/// Notify an existing user-session launcher after the installed executable is published.
pub fn notify_updated() {
    // SAFETY: Passes NUL-terminated UTF-16 strings to `FindWindowW`/`RegisterWindowMessageW` and posts to a non-null HWND.
    unsafe {
        let hwnd = FindWindowW(wide(CLASS).as_ptr(), null());
        let msg = RegisterWindowMessageW(wide(UPDATE_MESSAGE).as_ptr());
        if !hwnd.is_null() && msg != 0 {
            PostMessageW(hwnd, msg, 0, 0);
        }
    }
}

pub fn run() -> io::Result<()> {
    let result = run_inner();
    if let Err(err) = &result {
        message(&err.to_string(), true);
    }
    result
}

fn run_inner() -> io::Result<()> {
    // SAFETY: Runs Win32 tray window lifecycle on the main thread; all UTF-16 buffers, handles, and icon structs
    // outlive their FFI calls and are destroyed before returning.
    unsafe {
        if !GetConsoleWindow().is_null() {
            // Windows Terminal owns the visible tab. Let the console process exit
            // and show tray dialogs from a process with no console attached.
            FreeConsole();
            Command::new(std::env::current_exe()?)
                .creation_flags(CREATE_NO_WINDOW)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()?;
            return Ok(());
        }
        install::cleanup_old();
        let mutex = CreateMutexW(null(), 0, wide(MUTEX).as_ptr());
        if mutex.is_null() {
            return Err(io::Error::last_os_error());
        }
        let exists = GetLastError() == ERROR_ALREADY_EXISTS;
        let guard = Handle(mutex);
        if exists {
            message("MyGo Harness is already running in the system tray.", false);
            return Ok(());
        }
        let instance = GetModuleHandleW(null());
        if instance.is_null() {
            return Err(io::Error::last_os_error());
        }
        let icon = LoadIconW(instance, 1usize as _);
        if icon.is_null() {
            return Err(io::Error::last_os_error());
        }
        let update_message = RegisterWindowMessageW(wide(UPDATE_MESSAGE).as_ptr());
        let taskbar_created = RegisterWindowMessageW(wide("TaskbarCreated").as_ptr());
        if update_message == 0 || taskbar_created == 0 {
            return Err(io::Error::last_os_error());
        }
        UPDATE_MESSAGE_ID.store(update_message, Ordering::Relaxed);
        TASKBAR_MESSAGE_ID.store(taskbar_created, Ordering::Relaxed);
        let class_name = wide(CLASS);
        let class = WNDCLASSW {
            lpfnWndProc: Some(window_proc),
            hInstance: instance,
            hIcon: icon,
            lpszClassName: class_name.as_ptr(),
            ..Default::default()
        };
        if RegisterClassW(&class) == 0 {
            return Err(io::Error::last_os_error());
        }
        let hwnd = CreateWindowExW(
            0,
            class_name.as_ptr(),
            wide("MyGo Harness").as_ptr(),
            0,
            0,
            0,
            0,
            0,
            null_mut(),
            null_mut(),
            instance,
            null(),
        );
        if hwnd.is_null() {
            return Err(io::Error::last_os_error());
        }
        let mut icon_data = NOTIFYICONDATAW {
            cbSize: size_of::<NOTIFYICONDATAW>() as u32,
            hWnd: hwnd,
            uID: 1,
            uFlags: NIF_MESSAGE | NIF_ICON | NIF_TIP,
            uCallbackMessage: TRAY_MESSAGE,
            hIcon: icon,
            ..Default::default()
        };
        let tip = wide("MyGo Harness");
        icon_data.szTip[..tip.len()].copy_from_slice(&tip);
        let mut state = State {
            icon: icon_data,
            result: Arc::new(Mutex::new(None)),
            work: None,
            restart: false,
            exit_requested: false,
        };
        if Shell_NotifyIconW(NIM_ADD, &state.icon) == 0 {
            DestroyWindow(hwnd);
            return Err(io::Error::other("Could not add the system tray icon."));
        }
        if env::var_os(RESTART_ENV).is_none() {
            message(
                "MyGo Harness is running in the system tray. Right-click its icon to manage it.",
                false,
            );
        }
        start_work(hwnd, &mut state, 0);
        let mut event = MSG::default();
        let loop_result = loop {
            if RESTART_REQUESTED.swap(false, Ordering::Acquire) {
                state.restart = true;
            }
            if TASKBAR_RECREATED.swap(false, Ordering::Acquire) {
                Shell_NotifyIconW(NIM_ADD, &state.icon);
            }
            if WORK_READY.swap(false, Ordering::Acquire) {
                let completed = state
                    .result
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take();
                if let Some(completed) = completed {
                    let action = state.work.take();
                    match completed {
                        Ok(_) if action == Some(UNINSTALL) => state.exit_requested = true,
                        Ok(Some(text)) if !state.exit_requested => message(text, false),
                        Ok(_) => {}
                        Err(err) => message(&err.to_string(), true),
                    }
                }
            }
            if (state.restart || state.exit_requested) && state.work.is_none() {
                break Ok(());
            }
            let tray = TRAY_EVENTS.swap(0, Ordering::Acquire);
            if tray & 1 != 0 {
                show_menu(hwnd, &mut state);
            }
            if tray & 2 != 0 {
                start_work(hwnd, &mut state, OPEN);
            }
            // A modal menu or message box may have dispatched another event.
            if RESTART_REQUESTED.load(Ordering::Acquire)
                || WORK_READY.load(Ordering::Acquire)
                || TASKBAR_RECREATED.load(Ordering::Acquire)
                || TRAY_EVENTS.load(Ordering::Acquire) != 0
            {
                continue;
            }
            match GetMessageW(&mut event, null_mut(), 0, 0) {
                -1 => break Err(io::Error::last_os_error()),
                0 => break Ok(()),
                _ => {
                    TranslateMessage(&event);
                    DispatchMessageW(&event);
                }
            }
        };
        Shell_NotifyIconW(NIM_DELETE, &state.icon);
        DestroyWindow(hwnd);
        let restart = state.restart && !state.exit_requested;
        drop(state);
        drop(guard);
        loop_result?;
        if restart {
            Command::new(install::Scope::User.binary()?)
                .env(RESTART_ENV, "1")
                .creation_flags(CREATE_NO_WINDOW)
                .spawn()?;
        }
        Ok(())
    }
}
