use crate::{Cli, install::Scope, service, style::Style};
use std::{
    ffi::OsString,
    io::{self, IsTerminal},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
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

pub fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Cli, String> {
    let mut options = Options {
        scope: Scope::User,
        no_open: false,
        #[cfg(unix)]
        socket: None,
    };
    while let Some(arg) = args.next() {
        let option = crate::split_long_eq(&arg)
            .map_or((arg.to_str(), None), |(flag, v)| (Some(flag), Some(v)));
        match option {
            (Some("-h" | "--help"), None) => {
                help();
                return Ok(Cli::Exit(ExitCode::SUCCESS));
            }
            (Some("--system"), None) if options.scope == Scope::User => {
                options.scope = Scope::System
            }
            (Some("--no-open"), None) if !options.no_open => options.no_open = true,
            #[cfg(unix)]
            (Some("--unix-socket"), inline) if options.socket.is_none() => {
                let path = crate::take_os_value(inline, &mut args, "--unix-socket")?;
                if path.is_empty() {
                    return Err("--unix-socket requires a path".into());
                }
                options.socket = Some(path.into());
            }
            _ => return Err(format!("unexpected or duplicate option {arg:?} for webui")),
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
        #[cfg(unix)]
        let info = if let Some(path) = self.socket {
            crate::socket::query_runtime(&path)
                .and_then(|info| {
                    info.ok_or_else(|| {
                        io::Error::other("daemon did not provide runtime information")
                    })
                })
                .map_err(|e| io::Error::new(e.kind(), format!("query {}: {e}", path.display())))?
        } else {
            service::webui_runtime(self.scope).map_err(|e| {
                if self.scope == Scope::System && e.kind() == io::ErrorKind::PermissionDenied {
                    io::Error::new(
                        e.kind(),
                        format!(
                            "{e}; try this query with sudo: sudo mygo webui --system --no-open"
                        ),
                    )
                } else {
                    e
                }
            })?
        };
        #[cfg(windows)]
        let info = service::runtime(self.scope).map_err(|e| match e.kind() {
            io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused => io::Error::new(e.kind(), "service is not running. Run 'mygo service start' or double-click mygo.exe to start the tray launcher"),
            _ => e,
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
    pub(crate) fn new(mut address: SocketAddr, token: &str) -> io::Result<Self> {
        if address.port() == 0 || token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid WebUI address or token",
            ));
        }
        if address.ip().is_unspecified() {
            address = SocketAddr::new(
                match address.ip() {
                    IpAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
                    IpAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
                },
                address.port(),
            );
        }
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
        let url = crate::install::wide(OsStr::new(&self.url));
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
