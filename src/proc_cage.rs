#[cfg(unix)]
mod lifeline;
#[cfg(unix)]
mod unix;
#[cfg(windows)]
pub(crate) mod windows;
#[cfg(unix)]
pub(crate) use lifeline::{Watcher, try_watcher};
#[cfg(unix)]
pub(crate) use unix::{observe_exit, reap_group};
#[cfg(windows)]
pub(crate) use windows::{JobProcess, spawn_stdio_in_job};
pub(crate) const DAEMON_CHILD_ENV: &str = "MYGO_DAEMON_CHILD";
pub(crate) const DAEMON_LOG_ENV: &str = "MYGO_DAEMON_LOG";
pub(crate) const SERVICE_ENV: &str = "MYGO_SERVICE_CHILD";
pub(crate) const RESTART_ENV: &str = "MYGO_LAUNCHER_RESTART";
pub(crate) const STRIPPED_ENV: &[&str] =
    &[DAEMON_CHILD_ENV, DAEMON_LOG_ENV, SERVICE_ENV, RESTART_ENV];
/// Non-interactive defaults for `proc.exec` (overridable via explicit `opts.env`).
pub(crate) const DEFAULT_NON_INTERACTIVE_ENV: &[(&str, &str)] = &[
    ("GIT_TERMINAL_PROMPT", "0"),
    ("GCM_INTERACTIVE", "Never"),
    ("SSH_ASKPASS_REQUIRE", "never"),
];

pub(crate) fn program_not_found_error(program: &str, error: &std::io::Error) -> String {
    let hint = if program.bytes().any(|b| {
        b.is_ascii_whitespace() || matches!(b, b'|' | b'&' | b';' | b'>' | b'<' | b'$' | b'`')
    }) {
        " (proc.exec does not invoke a shell; pass arguments as an array or run sh/bash/cmd.exe explicitly)"
    } else {
        ""
    };
    format!("program_not_found: {program}: {error}{hint}")
}
