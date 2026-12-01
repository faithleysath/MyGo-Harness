use std::{env, fmt, io::IsTerminal};

#[derive(Clone, Copy)]
pub struct Style(bool);

impl Style {
    pub fn stdout() -> Self {
        Self::for_stream(std::io::stdout().is_terminal(), false)
    }

    #[cfg(target_os = "linux")]
    pub fn enabled(self) -> bool {
        self.0
    }

    pub fn stderr() -> Self {
        Self::for_stream(std::io::stderr().is_terminal(), true)
    }

    fn for_stream(terminal: bool, _stderr: bool) -> Self {
        if !terminal {
            return Self(false);
        }
        let force = env::var_os("CLICOLOR_FORCE").is_some_and(|v| !v.is_empty() && v != "0");
        if !force
            && (env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty())
                || env::var_os("CLICOLOR").as_deref() == Some("0".as_ref())
                || env::var_os("TERM").as_deref() == Some("dumb".as_ref()))
        {
            return Self(false);
        }
        #[cfg(windows)]
        {
            use windows_sys::Win32::System::Console::*;
            let mut mode = 0;
            unsafe {
                let handle = GetStdHandle(if _stderr {
                    STD_ERROR_HANDLE
                } else {
                    STD_OUTPUT_HANDLE
                });
                return Self(
                    GetConsoleMode(handle, &mut mode) != 0
                        && SetConsoleMode(handle, mode | ENABLE_VIRTUAL_TERMINAL_PROCESSING) != 0,
                );
            }
        }
        #[cfg(not(windows))]
        Self(true)
    }

    fn paint(self, code: &'static str, value: &str) -> impl fmt::Display {
        let (start, end) = if self.0 && !value.is_empty() {
            (code, "\x1b[0m")
        } else {
            ("", "")
        };
        fmt::from_fn(move |f| write!(f, "{start}{value}{end}"))
    }

    pub fn heading(self, value: &str) -> impl fmt::Display {
        self.paint("\x1b[1;36m", value)
    }
    pub fn dim(self, value: &str) -> impl fmt::Display {
        self.paint("\x1b[2m", value)
    }
    pub fn good(self, value: &str) -> impl fmt::Display {
        self.paint("\x1b[32m", value)
    }
    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    pub fn warning(self, value: &str) -> impl fmt::Display {
        self.paint("\x1b[33m", value)
    }
    pub fn error(self, value: &str) -> impl fmt::Display {
        self.paint("\x1b[1;31m", value)
    }

    #[cfg(any(target_os = "macos", windows))]
    pub fn state(self, value: &str) {
        let label = self.heading("State:");
        if value == "running" {
            println!("{label} {}", self.good(value));
        } else {
            println!("{label} {}", self.warning(value));
        }
    }

    pub fn usage(self, command: &str) {
        println!("{} {command}", self.heading("Usage:"));
    }

    pub fn section(self, title: &str) {
        println!("\n{}", self.heading(title));
    }

    pub fn row(self, label: &str, description: &str) {
        let (name, arg) = label.split_at(label.find(" <").unwrap_or(label.len()));
        let padding = 24usize.saturating_sub(label.len());
        println!(
            "  {}{}{:<padding$}  {description}",
            self.good(name),
            self.dim(arg),
            ""
        );
    }

    pub fn help_option(self) {
        self.row("-h, --help", "Show this help");
    }

    #[cfg(any(target_os = "macos", target_os = "linux", windows))]
    pub fn scope_option(self) {
        #[cfg(unix)]
        self.row(
            "--system",
            "Use the system installation (default: current user)",
        );
        #[cfg(windows)]
        self.row(
            "--system",
            "System scope is currently unavailable on Windows",
        );
    }
}
