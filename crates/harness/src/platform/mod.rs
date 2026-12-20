pub mod install;
mod signing;
const BUNDLE_ID: &str = "io.mygo.daemon";
fn home() -> std::io::Result<std::path::PathBuf> {
    std::env::home_dir().ok_or_else(|| std::io::Error::other("no home"))
}
struct Temp(std::path::PathBuf);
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
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
