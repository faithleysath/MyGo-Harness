#[cfg(target_os = "macos")]
pub mod install;
pub mod service;
#[cfg(target_os = "macos")]
mod signing;
#[cfg(target_os = "macos")]
const BUNDLE_ID: &str = "io.mygo.daemon";
#[cfg(target_os = "macos")]
fn home() -> std::io::Result<std::path::PathBuf> {
    std::env::home_dir().ok_or_else(|| std::io::Error::other("no home"))
}
#[cfg(target_os = "macos")]
struct Temp(std::path::PathBuf);
#[cfg(target_os = "macos")]
impl Temp {
    fn new(parent: &std::path::Path) -> std::io::Result<Self> {
        use std::os::unix::fs::DirBuilderExt;
        let path = parent.join(format!(
            ".mygo-{}",
            mygo_foundation::id::JobId::new().map_err(|_| std::io::Error::other("random id"))?
        ));
        std::fs::DirBuilder::new().mode(0o700).create(&path)?;
        Ok(Self(path))
    }
}
#[cfg(target_os = "macos")]
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
