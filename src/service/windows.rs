use std::{
    env,
    ffi::{OsStr, OsString},
    fs::{self, File},
    io::{self, IsTerminal, Read, Seek, SeekFrom, Write},
    mem::size_of,
    net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream},
    num::NonZeroUsize,
    os::windows::{
        ffi::OsStringExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
        process::CommandExt,
    },
    path::PathBuf,
    process::{Command, ExitCode, Stdio},
    ptr::null_mut,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::windows::named_pipe::{ClientOptions, NamedPipeServer, ServerOptions},
    sync::{Semaphore, oneshot},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use windows_sys::Win32::{
    Foundation::{
        ERROR_INSUFFICIENT_BUFFER, ERROR_PIPE_BUSY, ERROR_SUCCESS, INVALID_HANDLE_VALUE, LocalFree,
        WAIT_OBJECT_0,
    },
    NetworkManagement::IpHelper::{
        GetExtendedTcpTable, MIB_TCP_STATE_LISTEN, MIB_TCPROW_OWNER_PID,
        TCP_TABLE_OWNER_PID_LISTENER,
    },
    Networking::WinSock::AF_INET,
    Security::{
        Authorization::{
            ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
        },
        GetTokenInformation, SECURITY_ATTRIBUTES, TOKEN_QUERY, TOKEN_USER, TokenUser,
    },
    Storage::FileSystem::SYNCHRONIZE,
    System::{
        Diagnostics::ToolHelp::{
            CreateToolhelp32Snapshot, PROCESSENTRY32W, Process32FirstW, Process32NextW,
            TH32CS_SNAPPROCESS,
        },
        Pipes::GetNamedPipeServerProcessId,
        Registry::REG_SZ,
        Threading::{
            GetCurrentProcess, OpenProcess, OpenProcessToken, PROCESS_QUERY_LIMITED_INFORMATION,
            QueryFullProcessImageNameW, WaitForSingleObject,
        },
    },
};

use super::Action;
use crate::install::{self, Key, Scope, wide};

const RUN_KEY: &str = r"Software\Microsoft\Windows\CurrentVersion\Run";
const RUN_VALUE: &str = "MyGo Harness";
const SERVICE_ENV: &str = "MYGO_SERVICE_CHILD";
const LOG: &str = "mygo.log";
const CREATE_NO_WINDOW: u32 = 0x08000000;
const DETACHED_PROCESS: u32 = 0x00000008;
const CREATE_NEW_PROCESS_GROUP: u32 = 0x00000200;
const START_TIMEOUT: Duration = Duration::from_secs(30);
const STOP_TIMEOUT: Duration = Duration::from_secs(20);
const IPC_TIMEOUT: Duration = Duration::from_secs(3);

static RUNNING_AS_SERVICE: AtomicBool = AtomicBool::new(false);

pub(crate) fn detect_running_scope() -> Option<Scope> {
    RUNNING_AS_SERVICE
        .load(Ordering::Acquire)
        .then_some(Scope::User)
}

pub(crate) fn trigger_self_restart(scope: Scope) -> io::Result<()> {
    let binary = scope.binary()?;
    Command::new(binary)
        .args(["service", "restart"])
        .creation_flags(CREATE_NO_WINDOW | DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
pub(crate) struct RuntimeInfo {
    pid: u32,
    pub(crate) listen: SocketAddr,
    pub(crate) token: String,
    pub(crate) version: Option<String>,
    #[serde(default)]
    pub(crate) p2p_port: Option<u16>,
    #[serde(default = "default_p2p_port")]
    pub(crate) p2p_default_port: u16,
}

fn default_p2p_port() -> u16 {
    crate::cluster::DEFAULT_P2P_PORT
}

fn current_user_sid() -> io::Result<String> {
    let mut raw = null_mut();
    // SAFETY: `GetCurrentProcess` returns the current process pseudo-handle and `&mut raw` receives an owned token handle.
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut raw) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `OpenProcessToken` succeeded, transferring sole ownership of `raw` to `OwnedHandle`.
    let token = unsafe { OwnedHandle::from_raw_handle(raw) };
    let mut needed = 0u32;
    // SAFETY: Null buffer query writes the required `TOKEN_USER` byte size into `needed`.
    unsafe {
        GetTokenInformation(token.as_raw_handle(), TokenUser, null_mut(), 0, &mut needed);
    }
    if needed == 0 {
        return Err(io::Error::last_os_error());
    }
    let mut memory = vec![0usize; (needed as usize).div_ceil(size_of::<usize>())];
    // SAFETY: `memory` is `usize`-aligned and at least `needed` bytes long.
    if unsafe {
        GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            memory.as_mut_ptr().cast(),
            needed,
            &mut needed,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `GetTokenInformation(TokenUser)` succeeded and initialized `TOKEN_USER` at the start of `memory`.
    let user = unsafe { &*memory.as_ptr().cast::<TOKEN_USER>() };
    let mut text = null_mut();
    // SAFETY: `user.User.Sid` points into initialized `memory` and `&mut text` receives a `LocalAlloc` UTF-16 string.
    if unsafe { ConvertSidToStringSidW(user.User.Sid, &mut text) } == 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `text` is a NUL-terminated UTF-16 string allocated by `ConvertSidToStringSidW` and freed once with `LocalFree`.
    let sid = unsafe {
        let mut length = 0;
        while *text.add(length) != 0 {
            length += 1;
        }
        let value =
            String::from_utf16(std::slice::from_raw_parts(text, length)).map_err(io::Error::other);
        LocalFree(text.cast());
        value?
    };
    Ok(sid)
}

fn pipe_name() -> io::Result<String> {
    Ok(format!(
        r"\\.\pipe\MyGOHarness.Service.{}",
        current_user_sid()?
    ))
}

fn secure_pipe(name: &str, first: bool) -> io::Result<NamedPipeServer> {
    let sid = current_user_sid()?;
    let sddl = wide(OsStr::new(&format!("D:P(A;;GA;;;{sid})")));
    let mut descriptor = null_mut();
    // SAFETY: `sddl` is NUL-terminated UTF-16 and `&mut descriptor` receives a `LocalAlloc` security descriptor.
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            1,
            &mut descriptor,
            null_mut(),
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    let mut attrs = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor,
        bInheritHandle: 0,
    };
    // SAFETY: `attrs` points to a valid `SECURITY_ATTRIBUTES` with `descriptor` alive across pipe creation.
    let result = unsafe {
        ServerOptions::new()
            .first_pipe_instance(first)
            .reject_remote_clients(true)
            .create_with_security_attributes_raw(
                name,
                (&mut attrs as *mut SECURITY_ATTRIBUTES).cast(),
            )
    };
    // SAFETY: `descriptor` was allocated by `ConvertStringSecurityDescriptorToSecurityDescriptorW` and is freed once here.
    unsafe {
        LocalFree(descriptor);
    }
    result
}

fn direct_parent_pid() -> io::Result<u32> {
    // SAFETY: `CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0)` takes no pointers and returns a snapshot handle or `INVALID_HANDLE_VALUE`.
    let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
    if snapshot == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `snapshot` is a valid non-sentinel Win32 handle exclusively owned here.
    let snapshot = unsafe { OwnedHandle::from_raw_handle(snapshot) };
    let mut entry = PROCESSENTRY32W {
        dwSize: size_of::<PROCESSENTRY32W>() as u32,
        ..Default::default()
    };
    // SAFETY: `snapshot` is a valid ToolHelp snapshot and `entry.dwSize` is initialized to `size_of::<PROCESSENTRY32W>()`.
    let mut present = unsafe { Process32FirstW(snapshot.as_raw_handle(), &mut entry) };
    while present != 0 {
        if entry.th32ProcessID == std::process::id() {
            return Ok(entry.th32ParentProcessID);
        }
        // SAFETY: `snapshot` and `entry` remain valid for enumerating subsequent entries.
        present = unsafe { Process32NextW(snapshot.as_raw_handle(), &mut entry) };
    }
    Err(io::Error::other(
        "could not determine the service process parent",
    ))
}

/// Called only from the running daemon's Tokio runtime after its listener is ready.
pub fn publish_runtime(
    listen: SocketAddr,
    token: Arc<str>,
    net: Arc<crate::cluster::net::ClusterNet>,
    stopping: CancellationToken,
    workers: TaskTracker,
) -> io::Result<Option<oneshot::Receiver<()>>> {
    // Descendants inherit the environment; only the direct daemon launched by
    // `service start` may claim the service pipe.
    let Some(parent) = env::var_os(SERVICE_ENV).and_then(|s| s.to_str()?.parse::<u32>().ok())
    else {
        return Ok(None);
    };
    if parent == 0 || direct_parent_pid()? != parent {
        return Ok(None);
    }
    if listen.ip() != IpAddr::V4(Ipv4Addr::LOCALHOST) || listen.port() == 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Windows user service must listen on 127.0.0.1",
        ));
    }
    let name = pipe_name()?;
    // First-instance creation prevents another process from joining a pre-existing pipe.
    let first = secure_pipe(&name, true)?;
    let (tx, rx) = oneshot::channel();
    let signal = Arc::new(Mutex::new(Some(tx)));
    let limit = Arc::new(Semaphore::new(8));
    let conn_workers = workers.clone();
    workers.spawn(async move {
        let mut waiting = first;
        loop {
            let connected = tokio::select! {
                biased;
                _ = stopping.cancelled() => break,
                res = waiting.connect() => res,
            };
            if let Err(error) = connected {
                tracing::error!(%error, "Windows service IPC failed");
                break;
            }
            let next = match secure_pipe(&name, false) {
                Ok(next) => next,
                Err(error) => {
                    tracing::error!(%error, "Windows service IPC failed");
                    break;
                }
            };
            let connection = std::mem::replace(&mut waiting, next);
            let Ok(permit) = limit.clone().try_acquire_owned() else {
                continue;
            };
            let info = RuntimeInfo {
                pid: std::process::id(),
                listen,
                token: token.to_string(),
                version: Some(crate::VERSION.to_owned()),
                p2p_port: net.bound_p2p_port(),
                p2p_default_port: net.default_p2p_port(),
            };
            let signal = signal.clone();
            conn_workers.spawn(async move {
                let _permit = permit;
                let _ =
                    tokio::time::timeout(IPC_TIMEOUT, serve_connection(connection, info, signal))
                        .await;
            });
        }
    });
    RUNNING_AS_SERVICE.store(true, Ordering::Release);
    Ok(Some(rx))
}

async fn serve_connection(
    mut pipe: NamedPipeServer,
    info: RuntimeInfo,
    signal: Arc<Mutex<Option<oneshot::Sender<()>>>>,
) -> io::Result<()> {
    let mut payload = serde_json::to_vec(&info).map_err(io::Error::other)?;
    payload.push(b'\n');
    pipe.write_all(&payload).await?;
    let mut reader = BufReader::new(&mut pipe);
    let mut command = Vec::new();
    (&mut reader)
        .take(16)
        .read_until(b'\n', &mut command)
        .await?;
    if command == b"stop\n" {
        reader.get_mut().write_all(b"ok\n").await?;
        if let Some(sender) = signal.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = sender.send(());
        }
    }
    Ok(())
}

fn process_identity(pid: u32, binary: &std::path::Path) -> io::Result<OwnedHandle> {
    // SAFETY: `OpenProcess` opens a handle to `pid` or returns null on error.
    let process = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | SYNCHRONIZE, 0, pid) };
    if process.is_null() {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `process` is a valid non-null handle returned by `OpenProcess` with sole ownership here.
    let process = unsafe { OwnedHandle::from_raw_handle(process) };
    let mut buffer = vec![0u16; 32768];
    let mut length = buffer.len() as u32;
    // SAFETY: `buffer` has `length` writable `u16` elements and `process` is an open handle with `PROCESS_QUERY_LIMITED_INFORMATION`.
    if unsafe {
        QueryFullProcessImageNameW(process.as_raw_handle(), 0, buffer.as_mut_ptr(), &mut length)
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    buffer.truncate(length as usize);
    let actual = OsString::from_wide(&buffer);
    let mut old = binary.as_os_str().to_os_string();
    old.push(".old");
    if !install::same_path(&actual, binary.as_os_str()) && !install::same_path(&actual, &old) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "service pipe belongs to a different executable",
        ));
    }
    Ok(process)
}

fn verify_listener(info: &RuntimeInfo) -> io::Result<()> {
    let SocketAddr::V4(addr) = info.listen else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "service address is not IPv4 loopback",
        ));
    };
    if *addr.ip() != Ipv4Addr::LOCALHOST
        || addr.port() == 0
        || info.token.is_empty()
        || info.token.len() > 4096
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid service runtime information",
        ));
    }
    let mut size = 0u32;
    // SAFETY: Passing null with `&mut size` queries the required buffer length for the IPv4 listener table.
    let first = unsafe {
        GetExtendedTcpTable(
            null_mut(),
            &mut size,
            0,
            AF_INET as u32,
            TCP_TABLE_OWNER_PID_LISTENER,
            0,
        )
    };
    if first != ERROR_INSUFFICIENT_BUFFER && first != ERROR_SUCCESS {
        return Err(io::Error::from_raw_os_error(first as i32));
    }
    for _ in 0..4 {
        if !(4..=16 * 1024 * 1024).contains(&size) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid TCP table size",
            ));
        }
        let mut memory = vec![0u32; (size as usize).div_ceil(size_of::<u32>())];
        // SAFETY: `memory` is `u32`-aligned (matching `MIB_TCPROW_OWNER_PID`) and at least `size` bytes long.
        let result = unsafe {
            GetExtendedTcpTable(
                memory.as_mut_ptr().cast(),
                &mut size,
                0,
                AF_INET as u32,
                TCP_TABLE_OWNER_PID_LISTENER,
                0,
            )
        };
        if result == ERROR_INSUFFICIENT_BUFFER {
            continue;
        }
        if result != ERROR_SUCCESS {
            return Err(io::Error::from_raw_os_error(result as i32));
        }
        if size < size_of::<u32>() as u32 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid TCP table",
            ));
        }
        let count = memory[0] as usize;
        let Some(required) = count
            .checked_mul(size_of::<MIB_TCPROW_OWNER_PID>())
            .and_then(|n| n.checked_add(size_of::<u32>()))
        else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid TCP table",
            ));
        };
        if required > size as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid TCP table",
            ));
        }
        // SAFETY: `required <= size` guarantees `count` initialized `MIB_TCPROW_OWNER_PID` entries immediately follow `memory[0]`.
        let rows = unsafe {
            std::slice::from_raw_parts(memory.as_ptr().add(1).cast::<MIB_TCPROW_OWNER_PID>(), count)
        };
        if rows.iter().any(|row| {
            row.dwState == MIB_TCP_STATE_LISTEN as u32
                && row.dwOwningPid == info.pid
                && row.dwLocalAddr == u32::from_ne_bytes(addr.ip().octets())
                && u16::from_be(row.dwLocalPort as u16) == addr.port()
        }) {
            return Ok(());
        }
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "service process does not own the reported TCP listener",
        ));
    }
    Err(io::Error::other("TCP listener table changed repeatedly"))
}

async fn query(stop: bool, binary: PathBuf) -> io::Result<(RuntimeInfo, OwnedHandle)> {
    let name = pipe_name()?;
    let mut pipe = loop {
        match ClientOptions::new().open(&name) {
            Ok(pipe) => break pipe,
            Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                tokio::time::sleep(Duration::from_millis(30)).await
            }
            Err(e) => return Err(e),
        }
    };
    let mut pid = 0u32;
    // SAFETY: `pipe` is a connected named pipe client handle and `&mut pid` is a valid writable `u32`.
    if unsafe { GetNamedPipeServerProcessId(pipe.as_raw_handle(), &mut pid) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let process = process_identity(pid, &binary)?;
    let mut reader = BufReader::new(&mut pipe);
    let mut bytes = Vec::new();
    (&mut reader)
        .take(8192)
        .read_until(b'\n', &mut bytes)
        .await?;
    if bytes.last() != Some(&b'\n') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid service IPC response",
        ));
    }
    let info: RuntimeInfo = serde_json::from_slice(&bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid service runtime information",
        )
    })?;
    if info.pid != pid {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "service pipe process identity changed",
        ));
    }
    verify_listener(&info)?;
    if stop {
        reader.get_mut().write_all(b"stop\n").await?;
        let mut answer = Vec::new();
        (&mut reader)
            .take(16)
            .read_until(b'\n', &mut answer)
            .await?;
        if answer != b"ok\n" {
            return Err(io::Error::other("service did not acknowledge stop request"));
        }
    }
    Ok((info, process))
}

fn request(scope: Scope, stop: bool) -> io::Result<(RuntimeInfo, OwnedHandle)> {
    scope.check()?;
    let binary = scope.binary()?;
    // Callers can already be inside a Tokio runtime. Keep the synchronous CLI/tray API
    // independent of it instead of attempting to nest runtimes on the same thread.
    thread::Builder::new()
        .name("mygo-service-ipc".into())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            runtime.block_on(async {
                tokio::time::timeout(IPC_TIMEOUT, query(stop, binary))
                    .await
                    .map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::TimedOut,
                            "timed out connecting to the service",
                        )
                    })?
            })
        })?
        .join()
        .map_err(|_| io::Error::other("service IPC thread failed"))?
}

pub(crate) fn runtime(scope: Scope) -> io::Result<RuntimeInfo> {
    request(scope, false).map(|(info, _)| info)
}

pub(crate) fn query_release_settings(
    scope: Scope,
) -> io::Result<Option<crate::update::config::ReleaseSettings>> {
    let info = match runtime(scope) {
        Ok(info) => info,
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            return Ok(None);
        }
        Err(e) => return Err(e),
    };
    if info.token.bytes().any(|b| matches!(b, b'\r' | b'\n')) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid service bearer token",
        ));
    }
    let mut stream = TcpStream::connect_timeout(&info.listen, Duration::from_secs(2))?;
    let timeout = Some(Duration::from_secs(2));
    stream.set_read_timeout(timeout)?;
    stream.set_write_timeout(timeout)?;
    write!(
        stream,
        "GET /settings/release HTTP/1.0\r\nHost: localhost\r\nAuthorization: Bearer {}\r\nConnection: close\r\n\r\n",
        info.token
    )?;
    let mut buf = Vec::new();
    (&stream).take(65_536).read_to_end(&mut buf)?;
    let Some(split) = buf.windows(4).position(|w| w == b"\r\n\r\n") else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "malformed HTTP response",
        ));
    };
    let head = std::str::from_utf8(&buf[..split])
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let status = head.lines().next().unwrap_or_default();
    if !(status.starts_with("HTTP/1.0 200") || status.starts_with("HTTP/1.1 200")) {
        return Ok(None);
    }
    let settings = serde_json::from_slice(&buf[split + 4..]).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid daemon release settings response",
        )
    })?;
    Ok(Some(settings))
}

pub fn is_running(scope: Scope) -> io::Result<bool> {
    match request(scope, false) {
        Ok(_) => Ok(true),
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            Ok(false)
        }
        Err(e) => Err(e),
    }
}

pub fn data_dir(scope: Scope) -> io::Result<PathBuf> {
    scope.check()?;
    install::local_data()
}

fn run_command(scope: Scope) -> io::Result<OsString> {
    let binary = scope.binary()?;
    let mut command = OsString::from("\"");
    command.push(binary);
    command.push("\" service start");
    Ok(command)
}

pub fn is_installed(scope: Scope) -> io::Result<bool> {
    scope.check()?;
    let Some(key) = Key::open(RUN_KEY, false, false)? else {
        return Ok(false);
    };
    let Some((_, command)) = key.string(RUN_VALUE)? else {
        return Ok(false);
    };
    if command != run_command(scope)? {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "a different startup entry already uses the MyGo Harness name",
        ));
    }
    Ok(true)
}

fn register(scope: Scope) -> io::Result<()> {
    scope.check()?;
    let already_installed = is_installed(scope)?;
    let binary = scope.binary()?;
    if !binary.try_exists()? {
        install::ensure_binary(scope)?;
    }
    if !fs::metadata(&binary)?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "service executable is not a regular file",
        ));
    }
    fs::create_dir_all(data_dir(scope)?)?;
    if !already_installed {
        Key::open(RUN_KEY, true, true)?.unwrap().set_string(
            RUN_VALUE,
            &run_command(scope)?,
            REG_SZ,
        )?;
    }
    println!("installed user service");
    Ok(())
}

fn start(scope: Scope) -> io::Result<()> {
    scope.check()?;
    if !is_installed(scope)? {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "service is not installed; run `mygo service install`",
        ));
    }
    if is_running(scope)? {
        println!("service is already running");
        return Ok(());
    }
    let dir = data_dir(scope)?;
    fs::create_dir_all(&dir)?;
    let log = crate::daemon::open_log(&dir.join(LOG))?;
    let binary = scope.binary()?;
    let mut child = {
        let _binary_lock = install::binary_lock(&binary)?;
        Command::new(binary)
            .args(["daemon", "--foreground", "--listen", "127.0.0.1:0"])
            .env(SERVICE_ENV, std::process::id().to_string())
            .env(crate::daemon::LOG_ENV, LOG)
            .current_dir(&dir)
            .creation_flags(CREATE_NO_WINDOW)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log))
            .spawn()?
    };
    let deadline = Instant::now() + START_TIMEOUT;
    loop {
        match request(scope, false) {
            Ok((info, _)) if info.pid == child.id() => {
                println!("service started");
                return Ok(());
            }
            Ok(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "another process claimed the service pipe",
                ));
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                ) => {}
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(error);
            }
        }
        if let Some(status) = child.try_wait()? {
            return Err(io::Error::other(format!(
                "service exited with {status}; see {}",
                dir.join(LOG).display()
            )));
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "service did not become ready; see {}",
                    dir.join(LOG).display()
                ),
            ));
        }
        thread::sleep(Duration::from_millis(100));
    }
}

fn stop(scope: Scope) -> io::Result<()> {
    scope.check()?;
    let (_, process) = match request(scope, true) {
        Ok(value) => value,
        Err(e)
            if matches!(
                e.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            println!("service is already stopped");
            return Ok(());
        }
        Err(e) => return Err(e),
    };
    // SAFETY: `process` is a valid owned process handle opened with `SYNCHRONIZE`.
    if unsafe { WaitForSingleObject(process.as_raw_handle(), STOP_TIMEOUT.as_millis() as u32) }
        != WAIT_OBJECT_0
    {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "timed out waiting for the service to stop",
        ));
    }
    println!("service stopped");
    Ok(())
}

fn unregister(scope: Scope) -> io::Result<()> {
    scope.check()?;
    stop(scope)?;
    if is_installed(scope)?
        && let Some(key) = Key::open(RUN_KEY, true, false)?
    {
        key.delete(RUN_VALUE)?;
    }
    println!("uninstalled service");
    Ok(())
}

fn logs(scope: Scope, lines: NonZeroUsize, follow: bool) -> io::Result<ExitCode> {
    let path = data_dir(scope)?.join(LOG);
    let mut file = match File::open(&path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            println!("no log at {} yet", path.display());
            return Ok(ExitCode::SUCCESS);
        }
        Err(e) => return Err(e),
    };
    let end = file.seek(SeekFrom::End(0))?;
    let mut cursor = end;
    let mut remaining = lines.get();
    let mut trailing = true;
    let mut buffer = [0u8; 8192];
    'chunks: while cursor > 0 {
        let take = cursor.min(buffer.len() as u64) as usize;
        cursor -= take as u64;
        file.seek(SeekFrom::Start(cursor))?;
        file.read_exact(&mut buffer[..take])?;
        for i in (0..take).rev() {
            if trailing && buffer[i] == b'\n' {
                trailing = false;
                continue;
            }
            trailing = false;
            if buffer[i] == b'\n' {
                remaining -= 1;
                if remaining == 0 {
                    cursor += i as u64 + 1;
                    break 'chunks;
                }
            }
        }
    }
    file.seek(SeekFrom::Start(cursor))?;
    let stdout = io::stdout();
    let mut output = stdout.lock();
    io::copy(&mut file, &mut output)?;
    output.flush()?;
    if follow {
        loop {
            let pos = file.stream_position()?;
            if file.metadata()?.len() < pos {
                file.seek(SeekFrom::Start(0))?;
            }
            io::copy(&mut file, &mut output)?;
            output.flush()?;
            thread::sleep(Duration::from_millis(250));
        }
    }
    Ok(ExitCode::SUCCESS)
}

/// Repair pre-existing launcher-only and service-only installations on tray startup.
pub(crate) fn bootstrap_launcher(scope: Scope) -> io::Result<bool> {
    let _lock = install::service_lock(scope)?;
    let registered = is_installed(scope)?;
    let launcher = install::launcher_installed()?;
    let binary = scope.binary()?.try_exists()?;
    if launcher && binary && registered {
        return Ok(false);
    }
    if !launcher || !binary {
        install::install_launcher_locked(scope)?;
    }
    register(scope)?;
    start(scope)?;
    Ok(true)
}

pub fn run(scope: Scope, action: Action) -> io::Result<ExitCode> {
    scope.check()?;
    match action {
        Action::InstallBinary => {
            let _lock = install::service_lock(scope)?;
            install::install_launcher_locked(scope)?;
            if !is_installed(scope)? {
                println!("run `mygo service install` to register automatic startup");
            } else {
                println!("run `mygo service restart` to use the new executable");
            }
        }
        Action::Install => {
            let _lock = install::service_lock(scope)?;
            register(scope)?;
        }
        Action::Start => {
            let _lock = install::service_lock(scope)?;
            start(scope)?;
        }
        Action::Stop => {
            let _lock = install::service_lock(scope)?;
            stop(scope)?;
        }
        Action::Restart => {
            let _lock = install::service_lock(scope)?;
            stop(scope)?;
            start(scope)?;
        }
        Action::Status => {
            println!(
                "Executable: {}\nData: {}\nLogs: {}",
                scope.binary()?.display(),
                data_dir(scope)?.display(),
                data_dir(scope)?.join(LOG).display()
            );
            if !is_installed(scope)? {
                crate::Style::stdout().state("not installed");
                return Ok(ExitCode::from(3));
            }
            match request(scope, false) {
                Ok((info, _)) => {
                    crate::Style::stdout().state("running");
                    println!("PID: {}\nListen: http://{}", info.pid, info.listen);
                    if io::stdout().is_terminal() {
                        println!("Token: {}", info.token);
                    }
                    match info.p2p_port {
                        Some(port) => println!("P2P: udp :{port}"),
                        None => println!("P2P: standby (default udp :{})", info.p2p_default_port),
                    }
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
                    ) =>
                {
                    crate::Style::stdout().state("stopped");
                    return Ok(ExitCode::from(3));
                }
                Err(e) => return Err(e),
            }
        }
        Action::Logs { lines, follow } => return logs(scope, lines, follow),
        Action::Uninstall {
            remove_binary: true,
        } => {
            let _lock = install::service_lock(scope)?;
            unregister(scope)?;
            install::remove_launcher_locked(scope)?;
        }
        Action::Uninstall {
            remove_binary: false,
        } => {
            let _lock = install::service_lock(scope)?;
            unregister(scope)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
