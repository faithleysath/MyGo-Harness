use crate::{
    App, Result,
    codemode::{self, Call},
};
use mygo_tools::Action;
use serde_json::json;
use tokio_util::sync::CancellationToken;

pub async fn execute(
    app: App,
    call: Call,
    name: &str,
    arguments: &str,
    hard: CancellationToken,
) -> Result<()> {
    if hard.is_cancelled() {
        return Ok(());
    }
    let ctx = crate::delegation::checked(&call.delegation, &app).await?;
    crate::delegation::scope(std::sync::Arc::new(ctx), async {
        match Action::parse(name, arguments) {
            Ok(Action::Run(script)) => codemode::run(app, call, script, hard).await,
            Ok(Action::Wait(code)) => codemode::wait(app, call, code, hard).await,
            Err(e) => {
                let error = e.to_string();
                app.db
                    .call(move |s| {
                        if hard.is_cancelled() {
                            return Ok(());
                        }
                        call.reply(s, json!({"status":"error","error":error}))
                    })
                    .await
            }
        }
    })
    .await
}
