use serde::{Deserialize, Serialize};
use std::{
    env,
    fs::{File, OpenOptions},
    io::{self, BufRead, BufReader, IsTerminal, Write},
    net::SocketAddr,
    process::{self, Command, Stdio},
};

const CHILD_ENV: &str = "MYGO_DAEMON_CHILD";
const LOG: &str = "mygo.log";
pub(crate) const LOG_ENV: &str = "MYGO_DAEMON_LOG";
const LOG_LIMIT: u64 = 16 * 1024 * 1024;

pub(crate) enum LogMessage {
    Line(String),
    Stop,
}
pub(crate) type LogSender = std::sync::mpsc::SyncSender<LogMessage>;

pub(crate) fn start_log(
    path: &std::path::Path,
) -> io::Result<(LogSender, std::thread::JoinHandle<()>)> {
    use std::io::{Read, Seek};
    if path.file_name() != Some(LOG.as_ref()) {
        return Err(io::Error::other("invalid daemon log name"));
    }
    let mut file = open_log(path)?;
    let mut control = log_options().read(true).write(true).open(path)?;
    validate_log(&control)?;
    let backup = path.with_extension("log.1");
    let (tx, rx) = std::sync::mpsc::sync_channel(256);
    let worker = std::thread::Builder::new()
        .name("daemon-log".into())
        .spawn(move || {
            let write = |file: &mut File, control: &mut File, line: &[u8]| -> io::Result<()> {
                let size = control.metadata()?.len();
                if size.saturating_add(line.len() as u64) > LOG_LIMIT {
                    // Keep the inode held by inherited stderr, launchd and service log followers.
                    // Create a fresh backup without following a pre-existing link.
                    match std::fs::remove_file(&backup) {
                        Ok(()) => (),
                        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                        Err(e) => return Err(e),
                    }
                    let mut history = log_options().write(true).create_new(true).open(&backup)?;
                    control.seek(io::SeekFrom::Start(size.saturating_sub(LOG_LIMIT)))?;
                    io::copy(&mut control.take(LOG_LIMIT), &mut history)?;
                    control.set_len(0)?;
                }
                file.write_all(line)
            };
            loop {
                match rx.recv_timeout(std::time::Duration::from_secs(1)) {
                    Ok(LogMessage::Line(line)) => {
                        let _ = write(&mut file, &mut control, line.as_bytes());
                    }
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                        let _ = write(&mut file, &mut control, &[]);
                    }
                    _ => break,
                }
            }
        })?;
    Ok((tx, worker))
}

#[derive(Serialize, Deserialize)]
pub struct Ready {
    pub listen: SocketAddr,
    #[cfg(unix)]
    pub socket: Option<String>,
    pub token: Option<String>,
}

impl Ready {
    fn log(&self, pid: u32) {
        #[cfg(unix)]
        if let Some(path) = &self.socket {
            tracing::info!(%path, "Unix socket ready");
        }
        tracing::info!(pid, listen = %self.listen, "TCP ready");
    }

    fn print_token_to_terminal(&self) {
        if let Some(token) = &self.token
            && io::stderr().is_terminal()
        {
            let _ = writeln!(io::stderr(), "TCP Bearer token: {token}");
        }
    }

    pub fn announce(mut self, parent: &mut Option<io::Stdout>) -> io::Result<()> {
        if let Some(out) = parent.take() {
            reply(out, Ok(&self))?;
            self.token = None;
        }
        self.print_token_to_terminal();
        self.log(process::id());
        Ok(())
    }
}

fn reply(out: io::Stdout, result: Result<&Ready, String>) -> io::Result<()> {
    let mut out = out.lock();
    serde_json::to_writer(&mut out, &result)?;
    writeln!(out)?;
    out.flush()
}

pub fn start(options: super::DaemonOptions) -> Result<(), Box<dyn std::error::Error>> {
    if options.foreground {
        return super::run(options, &mut None);
    }
    if env::var_os(CHILD_ENV).is_none() {
        return Ok(launch()?);
    }
    let mut parent = Some(io::stdout());
    #[cfg(unix)]
    let result = rustix::process::setsid()
        .map_err(Into::into)
        .and_then(|_| super::run(options, &mut parent));
    #[cfg(not(unix))]
    let result = super::run(options, &mut parent);
    if let (Err(error), Some(out)) = (&result, parent) {
        reply(out, Err(error.to_string()))?;
    }
    result
}

fn log_options() -> OpenOptions {
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    {
        use rustix::fs::OFlags;
        use std::os::unix::fs::OpenOptionsExt;
        options
            .mode(0o600)
            .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits() as i32);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    options
}

pub(crate) fn open_log(path: &std::path::Path) -> io::Result<File> {
    let file = log_options().create(true).append(true).open(path)?;
    validate_log(&file)?;
    Ok(file)
}

fn validate_log(file: &File) -> io::Result<()> {
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(io::Error::other("expected a regular log file"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        if metadata.nlink() != 1 {
            return Err(io::Error::other("expected a private log file"));
        }
        if metadata.permissions().mode() & 0o7777 != 0o600 {
            file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{
            BY_HANDLE_FILE_INFORMATION, FILE_ATTRIBUTE_REPARSE_POINT, GetFileInformationByHandle,
        };
        let mut info = BY_HANDLE_FILE_INFORMATION::default();
        // The file owns the handle and the OS fills the fixed-size output synchronously.
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
            return Err(io::Error::last_os_error());
        }
        if info.nNumberOfLinks != 1 || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::Error::other("expected a private log file"));
        }
    }
    Ok(())
}

fn launch() -> io::Result<()> {
    let log =
        open_log(LOG.as_ref()).map_err(|e| io::Error::new(e.kind(), format!("open {LOG}: {e}")))?;
    let mut command = Command::new(env::current_exe()?);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x00000008;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x00000200;
        command.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
    }
    let mut child = command
        .args(env::args_os().skip(1))
        .env(CHILD_ENV, "1")
        .env(LOG_ENV, LOG)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(log)
        .spawn()?;
    let mut line = String::new();
    // Consume one frame. Waiting for EOF would keep the launcher alive with the daemon.
    let result = BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .and_then(|_| {
            serde_json::from_str::<Result<Ready, String>>(&line).map_err(io::Error::other)
        });
    match result {
        Ok(Ok(ready)) => {
            ready.print_token_to_terminal();
            ready.log(child.id());
            Ok(())
        }
        Ok(Err(message)) => {
            child.wait()?;
            Err(io::Error::other(message))
        }
        Err(error) => {
            let _ = child.kill();
            child.wait()?;
            Err(io::Error::other(format!(
                "daemon startup interrupted: {error}; see {LOG}"
            )))
        }
    }
}
