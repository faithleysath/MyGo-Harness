use super::{Cli, daemon_client, style::Style};
use crate::platform::install::Scope;
use std::{
    ffi::OsString,
    io::{self, IsTerminal},
    net::SocketAddr,
    process::ExitCode,
};
#[cfg(unix)]
use std::{
    path::PathBuf,
    process::{Command, Stdio},
};

pub struct Options {
    scope: Scope,
    no_open: bool,
    #[cfg(unix)]
    socket: Option<PathBuf>,
}

fn help() {
    let s = Style::stdout();
    s.usage("mygo webui [OPTIONS]");
    println!("Open the local WebUI in your default browser and sign in automatically.");
    #[cfg(unix)]
    println!("Looks for the user service first, then a standalone daemon.");
    s.section("Options:");
    s.scope_option();
    #[cfg(unix)]
    s.row(
        "--unix-socket <PATH>",
        "Connect to this daemon socket (exclusive with --system)",
    );
    s.row("--no-open", "Show the sign-in link on this terminal");
    s.help_option();
}

pub fn parse(args: impl Iterator<Item = OsString>) -> Result<Cli, String> {
    let mut args = crate::cli::CliArgs::new(args);
    let mut options = Options {
        scope: Scope::User,
        no_open: false,
        #[cfg(unix)]
        socket: None,
    };
    while let Some((flag, inline)) = args.next_flag()? {
        match flag.as_str() {
            "-h" | "--help" if inline.is_none() => {
                help();
                return Ok(Cli::Exit(ExitCode::SUCCESS));
            }
            #[cfg(unix)]
            "--system" if inline.is_none() && options.scope == Scope::User => {
                options.scope = Scope::System
            }
            "--no-open" if inline.is_none() && !options.no_open => options.no_open = true,
            #[cfg(unix)]
            "--unix-socket" if options.socket.is_none() => {
                let path = args.take_os(inline, "--unix-socket")?;
                if path.is_empty() {
                    return Err("--unix-socket requires a path".into());
                }
                options.socket = Some(path.into());
            }
            _ => return Err(format!("unexpected or duplicate option {flag:?} for webui")),
        }
    }
    #[cfg(unix)]
    if options.scope == Scope::System && options.socket.is_some() {
        return Err("--system and --unix-socket cannot be used together".into());
    }
    Ok(Cli::Webui(options))
}

impl Options {
    pub fn run(self) -> io::Result<()> {
        #[cfg(unix)]
        if self.scope == Scope::System
            && !self.no_open
            && rustix::process::geteuid().is_root()
            && std::env::var_os("SUDO_USER").is_some()
        {
            return Err(io::Error::other(
                "run 'sudo mygo webui --system --no-open' and open the link in your own browser",
            ));
        }
        let info = daemon_client::local_runtime(
            self.scope,
            #[cfg(unix)]
            self.socket.as_deref(),
        ).map_err(|err| {
            #[cfg(unix)]
            if self.scope == Scope::System && err.kind() == io::ErrorKind::PermissionDenied {
                return io::Error::new(err.kind(), format!("{err}; try sudo mygo webui --system --no-open"));
            }
            #[cfg(windows)]
            if matches!(err.kind(), io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused) {
                return io::Error::new(err.kind(), "service is not running. Run 'mygo service start' or double-click mygo.exe to start the tray launcher");
            }
            err
        })?;
        let link = WebLink::new(info.listen, &info.token)?;
        if self.no_open {
            if !io::stdout().is_terminal() {
                return Err(io::Error::other(
                    "run 'mygo webui --no-open' in an interactive terminal to display the sign-in link",
                ));
            }
            println!(
                "{}\n{}",
                link.url,
                Style::stdout()
                    .dim("The WebUI clears the token from the address bar after opening.")
            );
        } else {
            println!("Opening WebUI: http://{}", link.address);
            link.open()?;
        }
        Ok(())
    }
}

pub(crate) struct WebLink {
    address: SocketAddr,
    url: String,
}

impl WebLink {
    pub(crate) fn new(address: SocketAddr, token: &str) -> io::Result<Self> {
        if address.port() == 0 || token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid WebUI address or token",
            ));
        }
        let address = daemon_client::normalize_local_addr(address);
        let encoded: String = form_urlencoded::byte_serialize(token.as_bytes()).collect();
        Ok(Self {
            address,
            url: format!("http://{address}/#token={encoded}"),
        })
    }

    #[cfg(unix)]
    pub(crate) fn open(&self) -> io::Result<()> {
        #[cfg(target_os = "macos")]
        let opener = "/usr/bin/open";
        #[cfg(target_os = "linux")]
        let opener = {
            use std::env::var_os;
            if ["DISPLAY", "WAYLAND_DISPLAY"]
                .iter()
                .any(|k| var_os(k).is_some_and(|v| !v.is_empty()))
            {
                "xdg-open"
            } else if var_os("WSL_INTEROP").is_some()
                || std::fs::read_to_string("/proc/sys/kernel/osrelease")
                    .is_ok_and(|v| v.to_ascii_lowercase().contains("microsoft"))
            {
                "wslview"
            } else {
                return Err(io::Error::other(
                    "no graphical session. Use SSH port forwarding or run 'mygo webui --no-open' in a terminal",
                ));
            }
        };
        let status = Command::new(opener)
            .arg(&self.url)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map_err(|e| {
                io::Error::new(
                    e.kind(),
                    format!("could not launch {opener}: {e}. Try --no-open"),
                )
            })?;
        if !status.success() {
            return Err(io::Error::other(format!(
                "{opener} exited with {status}. Try --no-open"
            )));
        }
        Ok(())
    }

    #[cfg(windows)]
    pub(crate) fn open(&self) -> io::Result<()> {
        use std::{
            ffi::OsStr,
            ptr::{null, null_mut},
        };
        use windows_sys::Win32::UI::{Shell::ShellExecuteW, WindowsAndMessaging::SW_SHOWNORMAL};
        let url = crate::platform::install::wide(OsStr::new(&self.url));
        // SAFETY: `url` and `"open"` are valid NUL-terminated UTF-16 strings for the duration of `ShellExecuteW`.
        let result = unsafe {
            ShellExecuteW(
                null_mut(),
                windows_sys::w!("open"),
                url.as_ptr(),
                null(),
                null(),
                SW_SHOWNORMAL,
            )
        } as isize;
        if result <= 32 {
            return Err(io::Error::other(format!(
                "could not open the browser (Windows error {result})"
            )));
        }
        Ok(())
    }
}
