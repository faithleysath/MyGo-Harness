use std::{
    cmp::Ordering,
    env,
    ffi::{OsStr, OsString, c_void},
    fs::{File, OpenOptions},
    io::{self, Write},
    mem::{size_of, size_of_val},
    os::windows::{
        ffi::{OsStrExt, OsStringExt},
        fs::OpenOptionsExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::{Path, PathBuf},
    ptr::{null, null_mut},
    sync::Arc,
    time::Duration,
};

use serde_json::Value;
use tokio::{
    net::windows::named_pipe::{NamedPipeServer, ServerOptions},
    sync::Notify,
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use windows_sys::Win32::{
    Foundation::{
        ERROR_INSUFFICIENT_BUFFER, HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE, SetHandleInformation,
    },
    Globalization::{CSTR_EQUAL, CompareStringOrdinal},
    Storage::FileSystem::{
        FILE_FLAG_FIRST_PIPE_INSTANCE, PIPE_ACCESS_OUTBOUND, SECURITY_ANONYMOUS, SearchPathW,
    },
    System::{
        JobObjects::*,
        Pipes::{CreateNamedPipeW, PIPE_NOWAIT, PIPE_REJECT_REMOTE_CLIENTS},
        Threading::*,
    },
};

use super::{
    io::drain,
    live::{CommandPreview, Stream},
};

fn checked(ok: i32) -> io::Result<()> {
    if ok == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

fn wide(value: &OsStr) -> Vec<u16> {
    value.encode_wide().chain(Some(0)).collect()
}

// The first token is parsed as argv[0]. Later tokens use the Windows C runtime
// rules: double backslashes preceding a quote, including the closing quote.
fn command_line(program: &str, argv: &[String]) -> io::Result<Vec<u16>> {
    if program.is_empty() || program.contains(['"', '\0']) || argv.iter().any(|a| a.contains('\0'))
    {
        return Err(io::Error::other("invalid program or argument"));
    }
    let mut line = format!("\"{program}\"");
    for arg in argv {
        line.push(' ');
        if !arg.is_empty() && !arg.contains([' ', '\t', '"']) {
            line.push_str(arg);
            continue;
        }
        line.push('"');
        let mut slashes = 0;
        for ch in arg.chars() {
            if ch == '\\' {
                slashes += 1;
                continue;
            }
            let count = if ch == '"' { 2 * slashes + 1 } else { slashes };
            line.extend(std::iter::repeat_n('\\', count));
            line.push(ch);
            slashes = 0;
        }
        line.extend(std::iter::repeat_n('\\', 2 * slashes));
        line.push('"');
    }
    Ok(wide(line.as_ref()))
}

fn encode_env_block(mut entries: Vec<(Vec<u16>, OsString)>) -> Vec<u16> {
    let compare = |a: &[u16], b: &[u16]| -> Ordering {
        // SAFETY: Both `a` and `b` are NUL-terminated UTF-16 strings as expected by `CompareStringOrdinal(..., -1, ...)`.
        unsafe { CompareStringOrdinal(a.as_ptr(), -1, b.as_ptr(), -1, 1) }.cmp(&CSTR_EQUAL)
    };
    entries.sort_by(|a, b| compare(&a.0, &b.0));
    entries.dedup_by(|a, b| compare(&a.0, &b.0).is_eq());
    let mut block = Vec::new();
    for (key, value) in entries {
        block.extend_from_slice(&key[..key.len() - 1]);
        block.push(b'=' as u16);
        block.extend(value.encode_wide());
        block.push(0);
    }
    block.push(0);
    block
}

fn environment(opts: &Value) -> io::Result<Option<Vec<u16>>> {
    let mut entries = Vec::new();
    // Stable sorting below keeps earlier entries ahead of later keys of any case:
    // explicit opts.env > non-interactive defaults > inherited env (minus internal markers).
    if let Some(overrides) = opts["env"].as_object() {
        for (key, value) in overrides.iter().rev() {
            let value = value
                .as_str()
                .ok_or_else(|| io::Error::other("env values must be strings"))?;
            if key.is_empty() || key.contains(['\0', '=']) || value.contains('\0') {
                return Err(io::Error::other("invalid environment name or value"));
            }
            entries.push((wide(key.as_ref()), OsString::from(value)));
        }
    }
    for &(key, value) in super::DEFAULT_NON_INTERACTIVE_ENV {
        entries.push((wide(key.as_ref()), OsString::from(value)));
    }
    for (key, value) in env::vars_os() {
        let stripped = key.to_str().is_some_and(|k| {
            super::STRIPPED_ENV
                .iter()
                .any(|drop_key| k.eq_ignore_ascii_case(drop_key))
        });
        if !stripped {
            entries.push((wide(&key), value));
        }
    }
    Ok(Some(encode_env_block(entries)))
}

fn executable(program: &str, cwd: &Path, path_override: Option<&OsStr>) -> io::Result<Vec<u16>> {
    let path = Path::new(program);
    let mut search = None;
    let name = if path.file_name() == Some(path.as_os_str()) {
        if let Some(value) = path_override {
            let paths = env::split_paths(value).map(|p| cwd.join(p));
            search = Some(wide(&env::join_paths(paths).map_err(io::Error::other)?));
        }
        wide(path.as_os_str())
    } else {
        wide(cwd.join(path).as_os_str())
    };
    let mut buf = vec![0u16; 260];
    loop {
        // SAFETY: `search` (if any) and `name` are NUL-terminated UTF-16; `buf` holds `buf.len()` writable `u16`s.
        let len = unsafe {
            SearchPathW(
                search.as_ref().map_or(null(), |v| v.as_ptr()),
                name.as_ptr(),
                windows_sys::w!(".exe"),
                buf.len() as u32,
                buf.as_mut_ptr(),
                null_mut(),
            )
        } as usize;
        if len == 0 {
            return Err(io::Error::last_os_error());
        }
        if len < buf.len() {
            buf.truncate(len + 1);
            let path = PathBuf::from(OsString::from_wide(&buf[..len]));
            if path
                .extension()
                .is_some_and(|e| e.eq_ignore_ascii_case("bat") || e.eq_ignore_ascii_case("cmd"))
            {
                return Err(io::Error::other(
                    "batch files require an explicit command interpreter",
                ));
            }
            return Ok(buf);
        }
        buf.resize(len, 0);
    }
}

fn pipe_name() -> io::Result<String> {
    Ok(format!(
        r"\\.\pipe\mygo-{}-{:016x}",
        std::process::id(),
        getrandom::u64().map_err(io::Error::other)?
    ))
}

async fn output_pipe() -> io::Result<(NamedPipeServer, File)> {
    let name = pipe_name()?;
    let server = ServerOptions::new()
        .access_outbound(false)
        .first_pipe_instance(true)
        .max_instances(1)
        .create(&name)?;
    let client = OpenOptions::new()
        .write(true)
        .share_mode(0)
        .security_qos_flags(SECURITY_ANONYMOUS)
        .open(name)?;
    server.connect().await?;
    Ok((server, client))
}

fn input_pipe() -> io::Result<(File, File)> {
    let name = pipe_name()?;
    // Only the parent's end is nonblocking. A full byte-mode pipe accepts a
    // partial write or zero bytes. Dropping this end delivers EOF to the child.
    // SAFETY: `wide(name)` is NUL-terminated UTF-16 for the synchronous `CreateNamedPipeW` call.
    let handle = unsafe {
        CreateNamedPipeW(
            wide(name.as_ref()).as_ptr(),
            PIPE_ACCESS_OUTBOUND | FILE_FLAG_FIRST_PIPE_INSTANCE,
            PIPE_NOWAIT | PIPE_REJECT_REMOTE_CLIENTS,
            1,
            64 * 1024,
            0,
            0,
            null(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `handle` is a valid non-sentinel pipe handle with sole ownership transferred to `File`.
    let server = unsafe { File::from_raw_handle(handle) };
    let client = OpenOptions::new()
        .read(true)
        .share_mode(0)
        .security_qos_flags(SECURITY_ANONYMOUS)
        .open(name)?;
    Ok((server, client))
}

struct Attributes(Vec<usize>);

impl Attributes {
    fn new() -> io::Result<Self> {
        let mut size = 0;
        // SAFETY: Passing null list queries the required byte size for a 2-attribute list into `size`.
        unsafe { InitializeProcThreadAttributeList(null_mut(), 2, 0, &mut size) };
        let error = io::Error::last_os_error();
        if error.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) || size == 0 {
            return Err(error);
        }
        let mut storage = vec![0usize; size.div_ceil(size_of::<usize>())];
        // SAFETY: `storage` is pointer-aligned and at least `size` bytes long for `InitializeProcThreadAttributeList`.
        checked(unsafe {
            InitializeProcThreadAttributeList(storage.as_mut_ptr().cast(), 2, 0, &mut size)
        })?;
        Ok(Self(storage))
    }
}

impl Drop for Attributes {
    fn drop(&mut self) {
        // SAFETY: `self.0` was successfully initialized by `InitializeProcThreadAttributeList` in `Attributes::new`.
        unsafe { DeleteProcThreadAttributeList(self.0.as_mut_ptr().cast()) }
    }
}

struct Job(OwnedHandle);

impl Job {
    fn new() -> io::Result<Self> {
        // SAFETY: Creating an anonymous Win32 job object with default security requires no pointers.
        let handle = unsafe { CreateJobObjectW(null(), null()) };
        if handle.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `handle` is a valid non-null job object handle exclusively owned here.
        let job = Self(unsafe { OwnedHandle::from_raw_handle(handle) });
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        // SAFETY: `handle` is alive in `job` and `limits` matches `JobObjectExtendedLimitInformation` and `size_of_val(&limits)`.
        checked(unsafe {
            SetInformationJobObject(
                handle,
                JobObjectExtendedLimitInformation,
                (&raw const limits).cast(),
                size_of_val(&limits) as u32,
            )
        })?;
        Ok(job)
    }

    async fn terminate(&self) -> io::Result<()> {
        // SAFETY: `self.0` is a valid owned job object handle.
        checked(unsafe { TerminateJobObject(self.0.as_raw_handle(), 1) })?;
        loop {
            let mut status = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
            // SAFETY: `self.0` is valid and `status` matches `JobObjectBasicAccountingInformation` and `size_of_val(&status)`.
            checked(unsafe {
                QueryInformationJobObject(
                    self.0.as_raw_handle(),
                    JobObjectBasicAccountingInformation,
                    (&raw mut status).cast(),
                    size_of_val(&status) as u32,
                    null_mut(),
                )
            })?;
            if status.ActiveProcesses == 0 {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

struct Process {
    handle: OwnedHandle,
    wait: PTP_WAIT,
    exited: Arc<Notify>,
}

impl Process {
    fn new(handle: OwnedHandle) -> io::Result<Self> {
        unsafe extern "system" fn notify(
            _: PTP_CALLBACK_INSTANCE,
            context: *mut c_void,
            _: PTP_WAIT,
            _: u32,
        ) {
            // SAFETY: `context` is the `Arc::as_ptr` of `Process::exited`; `Drop` disarms and joins this callback before freeing it.
            unsafe { &*context.cast::<Notify>() }.notify_one();
        }
        let exited = Arc::new(Notify::new());
        let context = Arc::as_ptr(&exited).cast_mut().cast();
        // SAFETY: `notify` matches the threadpool wait callback ABI and `context` stays valid until `Drop` closes `wait`.
        let wait = unsafe { CreateThreadpoolWait(Some(notify), context, null()) };
        if wait == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `wait` and `handle` are valid Win32 handles; `Drop` disarms `wait` before `handle` drops.
        unsafe { SetThreadpoolWait(wait, handle.as_raw_handle(), null()) };
        Ok(Self {
            handle,
            wait,
            exited,
        })
    }

    async fn exit_code(&self) -> io::Result<u32> {
        self.exited.notified().await;
        let mut code = 0;
        // SAFETY: `self.handle` is a valid process handle and `&mut code` is a valid writable `u32`.
        checked(unsafe { GetExitCodeProcess(self.handle.as_raw_handle(), &mut code) })?;
        Ok(code)
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        // SAFETY: `self.wait` was created by `CreateThreadpoolWait`; disarming and waiting ensures no callback accesses `self.exited` after drop.
        unsafe {
            SetThreadpoolWait(self.wait, null_mut(), null());
            WaitForThreadpoolWaitCallbacks(self.wait, 1);
            CloseThreadpoolWait(self.wait);
        }
    }
}

async fn async_input_pipe() -> io::Result<(NamedPipeServer, File)> {
    let name = pipe_name()?;
    let server = ServerOptions::new()
        .access_inbound(false)
        .first_pipe_instance(true)
        .max_instances(1)
        .create(&name)?;
    let client = OpenOptions::new()
        .read(true)
        .share_mode(0)
        .security_qos_flags(SECURITY_ANONYMOUS)
        .open(name)?;
    server.connect().await?;
    Ok((server, client))
}

pub(crate) struct JobProcess {
    job: Job,
    process: Process,
}

impl JobProcess {
    pub(crate) async fn wait_exit(&self) -> io::Result<()> {
        let _ = self.process.exit_code().await?;
        Ok(())
    }

    pub(crate) async fn terminate(&self) -> io::Result<()> {
        self.job.terminate().await
    }
}

fn spawn_in_job(
    path: &[u16],
    cmd: &mut [u16],
    cwd: &[u16],
    environment: Option<&[u16]>,
    stdio: [File; 3],
    cancel: Option<&CancellationToken>,
    deadline: Option<Instant>,
) -> io::Result<Option<(Job, Process)>> {
    let job = Job::new()?;
    let jobs = [job.0.as_raw_handle()];
    let handles = stdio.each_ref().map(|f| f.as_raw_handle());
    for handle in handles {
        // SAFETY: Each `handle` belongs to a live `File` in `stdio` and is marked inheritable for `CreateProcessW`.
        checked(unsafe { SetHandleInformation(handle, HANDLE_FLAG_INHERIT, HANDLE_FLAG_INHERIT) })?;
    }
    let mut attrs = Attributes::new()?;
    let list = attrs.0.as_mut_ptr().cast();
    for (attr, values) in [
        (PROC_THREAD_ATTRIBUTE_JOB_LIST, jobs.as_slice()),
        (PROC_THREAD_ATTRIBUTE_HANDLE_LIST, handles.as_slice()),
    ] {
        // SAFETY: `list` is initialized for 2 attributes and both `jobs` and `handles` outlive `CreateProcessW`.
        checked(unsafe {
            UpdateProcThreadAttribute(
                list,
                0,
                attr as usize,
                values.as_ptr().cast(),
                size_of_val(values),
                null_mut(),
                null(),
            )
        })?;
    }
    let mut startup = STARTUPINFOEXW::default();
    startup.StartupInfo.cb = size_of_val(&startup) as u32;
    startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    [
        startup.StartupInfo.hStdInput,
        startup.StartupInfo.hStdOutput,
        startup.StartupInfo.hStdError,
    ] = handles;
    startup.lpAttributeList = list;
    let mut info = PROCESS_INFORMATION::default();
    if cancel.is_some_and(CancellationToken::is_cancelled) {
        return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
    }
    if deadline.is_some_and(|at| Instant::now() >= at) {
        return Ok(None);
    }
    // SAFETY: All UTF-16 buffers, attribute arrays, and stdio/job handles remain valid until `CreateProcessW` returns.
    checked(unsafe {
        CreateProcessW(
            path.as_ptr(),
            cmd.as_mut_ptr(),
            null(),
            null(),
            1,
            EXTENDED_STARTUPINFO_PRESENT | CREATE_UNICODE_ENVIRONMENT | CREATE_NO_WINDOW,
            environment.map_or(null(), |v| v.as_ptr().cast()),
            cwd.as_ptr(),
            &startup.StartupInfo,
            &mut info,
        )
    })?;
    // SAFETY: `CreateProcessW` succeeded and returned an owned thread handle in `info.hThread`.
    drop(unsafe { OwnedHandle::from_raw_handle(info.hThread) });
    // SAFETY: `CreateProcessW` succeeded and returned an owned process handle in `info.hProcess`.
    let process = Process::new(unsafe { OwnedHandle::from_raw_handle(info.hProcess) })?;
    Ok(Some((job, process)))
}

pub(crate) fn spawn_stdio_in_job(
    program: &str,
    argv: &[String],
    cwd: &Path,
    env_entries: Vec<(OsString, OsString)>,
) -> io::Result<(
    JobProcess,
    NamedPipeServer,
    NamedPipeServer,
    NamedPipeServer,
)> {
    let mut cmd = command_line(program, argv)?;
    let cwd = std::path::absolute(cwd)?;
    if !cwd.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("invalid cwd {}", cwd.display()),
        ));
    }
    let path_override = env_entries
        .iter()
        .find(|(k, _)| k.to_str().is_some_and(|s| s.eq_ignore_ascii_case("PATH")))
        .map(|(_, v)| v.as_os_str());
    let path = executable(program, &cwd, path_override)?;
    let env_block = encode_env_block(
        env_entries
            .into_iter()
            .map(|(k, v)| (wide(&k), v))
            .collect(),
    );
    let cwd = wide(cwd.as_os_str());
    let ((stdout, child_out), (stdin, child_in), (stderr, child_err)) =
        tokio::runtime::Handle::current().block_on(async {
            tokio::try_join!(output_pipe(), async_input_pipe(), output_pipe())
        })?;
    let (job, process) = spawn_in_job(
        &path,
        &mut cmd,
        &cwd,
        Some(&env_block),
        [child_in, child_out, child_err],
        None,
        None,
    )?
    .expect("no deadline");
    Ok((JobProcess { job, process }, stdout, stdin, stderr))
}

enum LaunchOutcome {
    Started(Job, Process),
    TimedOut,
}

fn launch(
    program: &str,
    argv: &[String],
    cwd: &Path,
    opts: &Value,
    stdio: [File; 3],
    cancel: &CancellationToken,
    deadline: Option<Instant>,
) -> Result<LaunchOutcome, String> {
    let failed = |e: io::Error| format!("spawn_failed: {program}: {e}");
    let mut cmd = command_line(program, argv).map_err(failed)?;
    let cwd = std::path::absolute(cwd).map_err(failed)?;
    if !cwd.is_dir() {
        return Err(format!("spawn_failed: invalid cwd {}", cwd.display()));
    }
    let environment = environment(opts).map_err(failed)?;
    let path_override = opts["env"].as_object().and_then(|env| {
        env.iter()
            .rev()
            .find(|(k, _)| k.eq_ignore_ascii_case("PATH"))
            .and_then(|(_, v)| v.as_str())
            .map(OsStr::new)
    });
    let path = executable(program, &cwd, path_override).map_err(|e| {
        if e.kind() == io::ErrorKind::NotFound {
            super::io::program_not_found_error(program, &e)
        } else {
            failed(e)
        }
    })?;
    let cwd = wide(cwd.as_os_str());
    match spawn_in_job(
        &path,
        &mut cmd,
        &cwd,
        environment.as_deref(),
        stdio,
        Some(cancel),
        deadline,
    ) {
        Ok(Some((job, process))) => Ok(LaunchOutcome::Started(job, process)),
        Ok(None) => Ok(LaunchOutcome::TimedOut),
        Err(e) if e.kind() == io::ErrorKind::Interrupted && cancel.is_cancelled() => {
            Err("cancelled".into())
        }
        Err(e) => Err(failed(e)),
    }
}

async fn feed(mut pipe: File, bytes: Vec<u8>, finished: &CancellationToken) -> io::Result<()> {
    let mut remaining = bytes.as_slice();
    while !remaining.is_empty() && !finished.is_cancelled() {
        let chunk = &remaining[..remaining.len().min(64 * 1024)];
        match pipe.write(chunk) {
            Ok(0) => tokio::select! {
                _ = finished.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_millis(5)) => (),
            },
            Ok(n) => remaining = &remaining[n..],
            Err(e) if e.kind() == io::ErrorKind::BrokenPipe => break,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

pub async fn execute(
    program: &str,
    argv: &[String],
    cwd: &Path,
    opts: &Value,
    stdin: Option<Vec<u8>>,
    cancel: CancellationToken,
    command_preview: &CommandPreview<'_>,
) -> Result<Value, String> {
    let deadline = super::io::timeout(opts)?.map(|d| Instant::now() + d);
    if cancel.is_cancelled() {
        return Err("cancelled".into());
    }
    let pipe_error = |e: io::Error| format!("pipe_failed: {e}");
    let (input, child_input) = match stdin {
        Some(bytes) => {
            let (server, child) = input_pipe().map_err(pipe_error)?;
            (Some((server, bytes)), child)
        }
        None => (None, File::open(r"\\.\NUL").map_err(pipe_error)?),
    };
    let ((stdout, child_out), (stderr, child_err)) =
        tokio::try_join!(output_pipe(), output_pipe()).map_err(pipe_error)?;
    let program = program.to_owned();
    let argv = argv.to_owned();
    let cwd = cwd.to_owned();
    let opts = opts.clone();
    let launch_cancel = cancel.child_token();
    let _cancel_on_drop = launch_cancel.clone().drop_guard();
    let LaunchOutcome::Started(job, process) = tokio::task::spawn_blocking(move || {
        launch(
            &program,
            &argv,
            &cwd,
            &opts,
            [child_input, child_out, child_err],
            &launch_cancel,
            deadline,
        )
    })
    .await
    .map_err(|e| format!("spawn_failed: {e}"))??
    else {
        return Ok(super::io::command_output(
            None,
            None,
            true,
            String::new(),
            String::new(),
            false,
        ));
    };
    let finished = CancellationToken::new();
    let monitor = async {
        let timeout = async {
            match deadline {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        let status = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err("cancelled".to_owned()),
            _ = timeout => Ok((None, true)),
            result = process.exit_code() => result
                .map(|code| (Some(code), false))
                .map_err(|e| format!("wait_failed: {e}")),
        };
        finished.cancel();
        job.terminate()
            .await
            .map_err(|e| format!("group_cleanup_failed: {e}"))?;
        status
    };
    let writer = async {
        if let Some((pipe, bytes)) = input {
            feed(pipe, bytes, &finished).await?;
        }
        Ok(())
    };
    let (status, written, out, err) = tokio::join!(
        monitor,
        writer,
        drain(stdout, &finished, Some((command_preview, Stream::Stdout))),
        drain(stderr, &finished, Some((command_preview, Stream::Stderr)))
    );
    let (exit_code, timed_out) = status?;
    written.map_err(pipe_error)?;
    let (out, out_truncated) = out.map_err(pipe_error)?;
    let (err, err_truncated) = err.map_err(pipe_error)?;
    Ok(super::io::command_output(
        exit_code.map(i64::from),
        None,
        timed_out,
        out,
        err,
        out_truncated || err_truncated,
    ))
}
