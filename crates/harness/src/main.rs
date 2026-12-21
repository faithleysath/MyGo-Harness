mod cluster;
mod local;
mod mcp;
mod platform;
mod routes;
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
