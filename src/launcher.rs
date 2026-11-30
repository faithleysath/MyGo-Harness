use crate::{install, service, update};
use std::{
    io,
    mem::size_of,
    os::windows::process::CommandExt,
    process::{Command, ExitCode},
    ptr::{null, null_mut},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use windows_sys::Win32::{
    Foundation::{
        CloseHandle, ERROR_ALREADY_EXISTS, GetLastError, HANDLE, HWND, LPARAM, LRESULT, POINT,
        WPARAM,
    },
    System::{
        Console::GetConsoleWindow,
        LibraryLoader::GetModuleHandleW,
        Threading::{CREATE_NO_WINDOW, CreateMutexW},
    },
    UI::{
        Shell::{
            NIF_ICON, NIF_MESSAGE, NIF_TIP, NIM_ADD, NIM_DELETE, NOTIFYICONDATAW,
            Shell_NotifyIconW, ShellExecuteW,
        },
        WindowsAndMessaging::{
            AppendMenuW, CreatePopupMenu, CreateWindowExW, DefWindowProcW, DestroyMenu,
            DestroyWindow, DispatchMessageW, FindWindowW, GetCursorPos, GetMessageW, LoadIconW,
            MB_ICONERROR, MB_ICONINFORMATION, MB_OK, MF_GRAYED, MF_SEPARATOR, MF_STRING, MSG,
            MessageBoxW, PostMessageW, PostQuitMessage, RegisterClassW, RegisterWindowMessageW,
            SW_HIDE, SW_SHOWNORMAL, SetForegroundWindow, ShowWindow, TPM_NONOTIFY, TPM_RETURNCMD,
            TPM_RIGHTBUTTON, TrackPopupMenu, TranslateMessage, WM_APP, WM_DESTROY,
            WM_LBUTTONDBLCLK, WM_NULL, WM_RBUTTONUP, WNDCLASSW,
        },
    },
};

const CLASS: &str = "MyGOHarness.Launcher.Window";
const MUTEX: &str = "Local\\MyGOHarness.Launcher";
const UPDATE_MESSAGE: &str = "MyGOHarness.Launcher.BinaryUpdated";
const TRAY_MESSAGE: u32 = WM_APP + 1;
const WORK_MESSAGE: u32 = WM_APP + 2;
const OPEN: usize = 1;
const INSTALL_SERVICE: usize = 2;
const REMOVE_SERVICE: usize = 3;
const START_SERVICE: usize = 4;
const STOP_SERVICE: usize = 5;
const INSTALL_LAUNCHER: usize = 6;
const REMOVE_LAUNCHER: usize = 7;
const UPDATE: usize = 8;
const EXIT: usize = 9;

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
    busy: bool,
    restart: bool,
    exit_requested: bool,
}

struct Handle(HANDLE);
impl Drop for Handle {
    fn drop(&mut self) {
        unsafe { CloseHandle(self.0) };
    }
}

fn wide(text: &str) -> Vec<u16> {
    text.encode_utf16().chain(Some(0)).collect()
}

fn message(text: &str, error: bool) {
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
    let (address, token) = service::runtime(install::Scope::User)?;
    if !address.ip().is_loopback() || token.is_empty() {
        return Err(io::Error::other(
            "The service did not provide a valid local address and token.",
        ));
    }
    let token: String = form_urlencoded::byte_serialize(token.as_bytes()).collect();
    let url = wide(&format!("http://{address}/#token={token}"));
    let result = unsafe {
        ShellExecuteW(
            null_mut(),
            wide("open").as_ptr(),
            url.as_ptr(),
            null(),
            null(),
            SW_SHOWNORMAL,
        )
    } as isize;
    if result <= 32 {
        return Err(io::Error::other(format!(
            "Could not open the browser (Windows error {result})."
        )));
    }
    Ok(())
}

fn wait_and_open() -> io::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match service::runtime(install::Scope::User) {
            Ok(_) => return open_webui(),
            Err(err) if Instant::now() >= deadline => return Err(err),
            Err(_) => thread::sleep(Duration::from_millis(250)),
        }
    }
}

fn bootstrap() -> WorkResult {
    let scope = install::Scope::User;
    if install::launcher_installed()? || service::is_running(scope)? {
        return Ok(None);
    }
    install::install(scope)?;
    if !service::is_installed(scope)? {
        service_action(service::Action::Install)?;
    }
    if !service::is_running(scope)? {
        service_action(service::Action::Start)?;
    }
    wait_and_open()?;
    Ok(None)
}

fn perform(action: usize) -> WorkResult {
    let scope = install::Scope::User;
    match action {
        0 => bootstrap(),
        OPEN => {
            open_webui()?;
            Ok(None)
        }
        INSTALL_SERVICE => {
            service_action(service::Action::Install)?;
            Ok(Some("Service installed."))
        }
        REMOVE_SERVICE => {
            service_action(service::Action::Uninstall {
                remove_binary: false,
            })?;
            Ok(Some("Service removed."))
        }
        START_SERVICE => {
            service_action(service::Action::Start)?;
            Ok(Some("Service started."))
        }
        STOP_SERVICE => {
            service_action(service::Action::Stop)?;
            Ok(Some("Service stopped."))
        }
        INSTALL_LAUNCHER => {
            install::install(scope)?;
            Ok(Some("Launcher installed."))
        }
        REMOVE_LAUNCHER => {
            install::remove_launcher(scope)?;
            Ok(Some("Launcher removed."))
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
    if state.busy {
        return;
    }
    state.busy = true;
    let result = Arc::clone(&state.result);
    let hwnd = hwnd as usize;
    thread::spawn(move || {
        let completed = perform(action);
        *result.lock().unwrap_or_else(|e| e.into_inner()) = Some(completed);
        unsafe { PostMessageW(hwnd as HWND, WORK_MESSAGE, 0, 0) };
    });
}

fn menu_item(
    menu: windows_sys::Win32::UI::WindowsAndMessaging::HMENU,
    id: usize,
    label: &str,
    enabled: bool,
) {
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
    let installed = service::is_installed(scope).ok();
    let (running, status) = if state.busy {
        (None, "Working…".to_owned())
    } else {
        match service::runtime(scope) {
            Ok((addr, _)) => (Some(true), format!("Service running — {addr}")),
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                ) =>
            {
                let status = match installed {
                    Some(true) => "Service stopped",
                    Some(false) => "Service not installed",
                    None => "Service status unavailable",
                };
                (Some(false), status.to_owned())
            }
            Err(_) => (None, "Service status unavailable".to_owned()),
        }
    };
    let launcher_installed = install::launcher_installed().ok();
    unsafe {
        let menu = CreatePopupMenu();
        if menu.is_null() {
            return;
        }
        menu_item(menu, 0, &status, false);
        AppendMenuW(menu, MF_SEPARATOR, 0, null());
        menu_item(menu, OPEN, "Open WebUI", running == Some(true));
        menu_item(
            menu,
            INSTALL_SERVICE,
            "Install service",
            installed == Some(false) && !state.busy,
        );
        menu_item(
            menu,
            REMOVE_SERVICE,
            "Uninstall service",
            installed == Some(true) && !state.busy,
        );
        menu_item(
            menu,
            START_SERVICE,
            "Start service",
            installed == Some(true) && running == Some(false),
        );
        menu_item(menu, STOP_SERVICE, "Stop service", running == Some(true));
        AppendMenuW(menu, MF_SEPARATOR, 0, null());
        menu_item(
            menu,
            INSTALL_LAUNCHER,
            "Install launcher",
            launcher_installed == Some(false) && !state.busy,
        );
        menu_item(
            menu,
            REMOVE_LAUNCHER,
            "Uninstall launcher",
            launcher_installed == Some(true) && !state.busy,
        );
        menu_item(menu, UPDATE, "Check for updates", !state.busy);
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
            unsafe { PostQuitMessage(0) };
            return 0;
        }
        _ => return unsafe { DefWindowProcW(hwnd, msg, wparam, lparam) },
    }
    // GetMessageW can dispatch a sent tray callback and keep waiting. A posted
    // message makes it return so the outer loop can handle the pending click.
    unsafe { PostMessageW(hwnd, WM_NULL, 0, 0) };
    0
}

/// Notify an existing user-session launcher after the installed executable is published.
pub fn notify_updated() {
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
    unsafe {
        let console = GetConsoleWindow();
        if !console.is_null() {
            ShowWindow(console, SW_HIDE);
        }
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
        let mut state = Box::new(State {
            icon: icon_data,
            result: Arc::new(Mutex::new(None)),
            busy: false,
            restart: false,
            exit_requested: false,
        });
        if Shell_NotifyIconW(NIM_ADD, &state.icon) == 0 {
            DestroyWindow(hwnd);
            return Err(io::Error::other("Could not add the system tray icon."));
        }
        message(
            "MyGo Harness is running in the system tray. Right-click its icon to manage it.",
            false,
        );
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
                    state.busy = false;
                    match completed {
                        Ok(Some(text)) if !state.exit_requested => message(text, false),
                        Ok(_) => {}
                        Err(err) => message(&err.to_string(), true),
                    }
                }
            }
            if (state.restart || state.exit_requested) && !state.busy {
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
                .creation_flags(CREATE_NO_WINDOW)
                .spawn()?;
        }
        Ok(())
    }
}
