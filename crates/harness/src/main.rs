#[cfg(unix)]
mod cluster;
#[cfg(unix)]
mod local;
#[cfg(unix)]
mod mcp;
#[cfg(unix)]
mod routes;
#[cfg(unix)]
#[tokio::main(flavor = "current_thread")]
async fn main() -> std::process::ExitCode {
    match local::run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("mygo: {e}");
            std::process::ExitCode::FAILURE
        }
    }
}
#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("mygo: owner-only IPC unsupported on this platform");
    std::process::ExitCode::FAILURE
}
