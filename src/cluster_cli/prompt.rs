use std::io::{self};
use std::io::{BufRead, IsTerminal, Read, Write};
use zeroize::Zeroizing;

// --- Terminal secret & confirmation helpers (zero new crates) ---

#[cfg(unix)]
fn read_hidden_tty_line(prompt: &str) -> Result<Zeroizing<String>, String> {
    use rustix::termios::{LocalModes, OptionalActions, tcgetattr, tcsetattr};

    struct EchoGuard<'a> {
        stdin: &'a io::Stdin,
        orig: rustix::termios::Termios,
    }
    impl Drop for EchoGuard<'_> {
        fn drop(&mut self) {
            let _ = tcsetattr(self.stdin, OptionalActions::Now, &self.orig);
        }
    }

    let stdin = io::stdin();
    if !stdin.is_terminal() {
        return Err(
            "stdin is not a TTY; pass --passphrase-stdin / --mnemonic-stdin to read from stdin"
                .into(),
        );
    }
    let orig = tcgetattr(&stdin).map_err(|e| format!("failed to read terminal attributes: {e}"))?;
    let mut noecho = orig.clone();
    noecho.local_modes.remove(LocalModes::ECHO);

    let mut stderr = io::stderr();
    write!(stderr, "{prompt}").map_err(|e| e.to_string())?;
    stderr.flush().map_err(|e| e.to_string())?;

    tcsetattr(&stdin, OptionalActions::Now, &noecho)
        .map_err(|e| format!("failed to disable terminal echo: {e}"))?;
    let _guard = EchoGuard {
        stdin: &stdin,
        orig,
    };

    let mut line = Zeroizing::new(String::new());
    let read_res = stdin.lock().read_line(&mut line);
    let _ = writeln!(stderr);
    let _ = stderr.flush();
    read_res.map_err(|e| format!("failed to read input: {e}"))?;

    while line.ends_with(['\r', '\n']) {
        line.pop();
    }
    Ok(line)
}

#[cfg(windows)]
fn read_hidden_tty_line(prompt: &str) -> Result<Zeroizing<String>, String> {
    use windows_sys::Win32::Foundation::{HANDLE, INVALID_HANDLE_VALUE};
    use windows_sys::Win32::System::Console::{
        ENABLE_ECHO_INPUT, GetConsoleMode, GetStdHandle, STD_INPUT_HANDLE, SetConsoleMode,
    };

    struct EchoGuard {
        handle: HANDLE,
        orig: u32,
    }
    impl Drop for EchoGuard {
        fn drop(&mut self) {
            // SAFETY: `self.handle` is the valid console input handle obtained from `GetStdHandle` before constructing `EchoGuard`.
            unsafe {
                let _ = SetConsoleMode(self.handle, self.orig);
            }
        }
    }

    let stdin = io::stdin();
    if !stdin.is_terminal() {
        return Err(
            "stdin is not a TTY; pass --passphrase-stdin / --mnemonic-stdin to read from stdin"
                .into(),
        );
    }
    // SAFETY: `GetStdHandle(STD_INPUT_HANDLE)` returns the process's standard input handle without allocating.
    let handle = unsafe { GetStdHandle(STD_INPUT_HANDLE) };
    if handle.is_null() || handle == INVALID_HANDLE_VALUE {
        return Err("failed to obtain Windows console input handle".into());
    }
    let mut orig: u32 = 0;
    // SAFETY: `handle` is checked valid and `&mut orig` is a valid writable `u32`.
    if unsafe { GetConsoleMode(handle, &mut orig) } == 0 {
        return Err("failed to read Windows console mode".into());
    }
    let mut stderr = io::stderr();
    write!(stderr, "{prompt}").map_err(|e| e.to_string())?;
    stderr.flush().map_err(|e| e.to_string())?;

    // SAFETY: `handle` is the validated console input handle and `orig` was returned by `GetConsoleMode`.
    if unsafe { SetConsoleMode(handle, orig & !ENABLE_ECHO_INPUT) } == 0 {
        return Err("failed to disable console echo".into());
    }
    let _guard = EchoGuard { handle, orig };

    let mut line = Zeroizing::new(String::new());
    let read_res = stdin.lock().read_line(&mut line);
    let _ = writeln!(stderr);
    let _ = stderr.flush();
    read_res.map_err(|e| format!("failed to read input: {e}"))?;

    while line.ends_with(['\r', '\n']) {
        line.pop();
    }
    Ok(line)
}

fn read_secret_from_stdin() -> Result<Zeroizing<String>, String> {
    let mut raw = Zeroizing::new(String::new());
    io::stdin()
        .read_to_string(&mut raw)
        .map_err(|e| format!("failed to read from stdin: {e}"))?;
    let trimmed = raw.trim().to_owned();
    if trimmed.is_empty() {
        return Err("received empty input from stdin".into());
    }
    Ok(Zeroizing::new(trimmed))
}

pub(super) fn obtain_passphrase(
    prompt: &str,
    confirm: bool,
    from_stdin: bool,
) -> Result<Zeroizing<String>, String> {
    if from_stdin {
        let p = read_secret_from_stdin()?;
        if confirm && p.len() < 8 {
            return Err("admin password must be at least 8 characters".into());
        }
        return Ok(p);
    }
    let p1 = read_hidden_tty_line(prompt)?;
    if p1.is_empty() {
        return Err("admin password cannot be empty".into());
    }
    if confirm {
        if p1.len() < 8 {
            return Err("admin password must be at least 8 characters".into());
        }
        let p2 = read_hidden_tty_line("Confirm admin password: ")?;
        if *p1 != *p2 {
            return Err("passwords do not match".into());
        }
    }
    Ok(p1)
}

pub(super) fn obtain_mnemonic(from_stdin: bool) -> Result<Zeroizing<String>, String> {
    if from_stdin {
        return read_secret_from_stdin();
    }
    let m = read_hidden_tty_line("24-word recovery phrase: ")?;
    let trimmed = m.trim().to_owned();
    if trimmed.is_empty() {
        return Err("recovery phrase cannot be empty".into());
    }
    Ok(Zeroizing::new(trimmed))
}

fn read_token_from_stdin() -> Result<String, String> {
    let mut buf = String::new();
    io::stdin()
        .read_to_string(&mut buf)
        .map_err(|e| format!("failed to read token from stdin: {e}"))?;
    let trimmed = buf.trim().to_owned();
    if trimmed.is_empty() {
        return Err("empty token from stdin".into());
    }
    Ok(trimmed)
}

pub(super) fn obtain_public_token(arg: Option<String>, prompt: &str) -> Result<String, String> {
    if let Some(val) = arg {
        if val == "-" {
            return read_token_from_stdin();
        }
        let trimmed = val.trim().to_owned();
        if trimmed.is_empty() {
            return Err("token cannot be empty".into());
        }
        return Ok(trimmed);
    }
    let stdin = io::stdin();
    if !stdin.is_terminal() {
        return read_token_from_stdin();
    }
    let mut stderr = io::stderr();
    write!(stderr, "{prompt}").map_err(|e| e.to_string())?;
    stderr.flush().map_err(|e| e.to_string())?;
    let mut line = String::new();
    stdin
        .lock()
        .read_line(&mut line)
        .map_err(|e| format!("failed to read input: {e}"))?;
    let trimmed = line.trim().to_owned();
    if trimmed.is_empty() {
        return Err("aborted: empty input".into());
    }
    Ok(trimmed)
}

pub(super) fn confirm_action(prompt: &str, yes: bool) -> Result<(), String> {
    if yes {
        return Ok(());
    }
    let stdin = io::stdin();
    if !stdin.is_terminal() {
        return Err("pass --yes to confirm in non-interactive mode".into());
    }
    let mut stderr = io::stderr();
    write!(stderr, "{prompt} [y/N]: ").map_err(|e| e.to_string())?;
    stderr.flush().map_err(|e| e.to_string())?;
    let mut line = String::new();
    stdin
        .lock()
        .read_line(&mut line)
        .map_err(|e| format!("failed to read confirmation: {e}"))?;
    if matches!(line.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
        Ok(())
    } else {
        Err("cancelled".into())
    }
}

// --- Thin HTTP & Value Helpers (shared with exec_cli::ApiClient) ---
