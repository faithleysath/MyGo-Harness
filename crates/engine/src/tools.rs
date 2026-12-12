use crate::{Engine, Result, codemode};
use mygo_state::store::tasks::Call;
use mygo_tools::Action;
use serde_json::json;
use tokio_util::sync::CancellationToken;

pub async fn execute(
    engine: std::sync::Arc<Engine>,
    call: Call,
    name: &str,
    arguments: &str,
    hard: CancellationToken,
) -> Result<()> {
    if hard.is_cancelled() {
        return Ok(());
    }
    let ctx = engine.capabilities().checked(&call.delegation).await?;
    crate::delegation::scope(std::sync::Arc::new(ctx), async {
        match Action::parse(name, arguments) {
            Ok(Action::Run(script)) => codemode::run(engine, call, script, hard).await,
            Ok(Action::Wait(code)) => codemode::wait(engine, call, code, hard).await,
            Err(e) => {
                let error = e.to_string();
                engine
                    .db()
                    .reply_tool(call, hard, json!({"status":"error","error":error}))
                    .await
            }
        }
    })
    .await
}
