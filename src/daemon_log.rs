use std::{
    fs::{File, OpenOptions},
    io,
};
pub(crate) const LOG: &str = "mygo.log";
const LOG_LIMIT: u64 = 16 * 1024 * 1024;

pub(crate) enum LogMessage {
    Line(String),
    Stop,
}
pub(crate) type LogSender = std::sync::mpsc::SyncSender<LogMessage>;

pub(crate) fn start_log(
    path: &std::path::Path,
) -> io::Result<(LogSender, std::thread::JoinHandle<()>)> {
    use std::io::{Read, Seek, Write};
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
        // SAFETY: The file owns the handle and the OS fills the fixed-size output synchronously.
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), &mut info) } == 0 {
            return Err(io::Error::last_os_error());
        }
        if info.nNumberOfLinks != 1 || info.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(io::Error::other("expected a private log file"));
        }
    }
    Ok(())
}
