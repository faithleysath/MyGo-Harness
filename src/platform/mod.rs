#[cfg_attr(windows, path = "install/windows.rs")]
pub(crate) mod install;
#[cfg(windows)]
pub(crate) mod launcher;
#[cfg(target_os = "macos")]
pub(crate) mod macos;
pub(crate) mod service;
