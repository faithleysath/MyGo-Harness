use super::{
    io::drain,
    live::{CommandPreview, Stream},
};
use crate::proc_cage::windows::{LaunchOutcome, input_pipe, launch, output_pipe};
use serde_json::Value;
use std::{
    fs::File,
    io::{self, Write},
    path::Path,
    time::Duration,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

async fn feed(mut pipe: File, bytes: Vec<u8>, finished: &CancellationToken) -> io::Result<()> {
    let mut remaining = bytes.as_slice();
    while !remaining.is_empty() && !finished.is_cancelled() {
        let chunk = &remaining[..remaining.len().min(64 * 1024)];
        match pipe.write(chunk) {
            Ok(0) => tokio::select! {
                _ = finished.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_millis(5)) => (),
            },
            Ok(n) => remaining = &remaining[n..],
            Err(e) if e.kind() == io::ErrorKind::BrokenPipe => break,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

pub async fn execute(
    program: &str,
    argv: &[String],
    cwd: &Path,
    opts: &Value,
    stdin: Option<Vec<u8>>,
    cancel: CancellationToken,
    command_preview: &CommandPreview<'_>,
) -> Result<Value, String> {
    let deadline = super::io::timeout(opts)?.map(|d| Instant::now() + d);
    if cancel.is_cancelled() {
        return Err("cancelled".into());
    }
    let pipe_error = |e: io::Error| format!("pipe_failed: {e}");
    let (input, child_input) = match stdin {
        Some(bytes) => {
            let (server, child) = input_pipe().map_err(pipe_error)?;
            (Some((server, bytes)), child)
        }
        None => (None, File::open(r"\\.\NUL").map_err(pipe_error)?),
    };
    let ((stdout, child_out), (stderr, child_err)) =
        tokio::try_join!(output_pipe(), output_pipe()).map_err(pipe_error)?;
    let program = program.to_owned();
    let argv = argv.to_owned();
    let cwd = cwd.to_owned();
    let opts = opts.clone();
    let launch_cancel = cancel.child_token();
    let _cancel_on_drop = launch_cancel.clone().drop_guard();
    let LaunchOutcome::Started(job, process) = tokio::task::spawn_blocking(move || {
        launch(
            &program,
            &argv,
            &cwd,
            &opts,
            [child_input, child_out, child_err],
            &launch_cancel,
            deadline,
        )
    })
    .await
    .map_err(|e| format!("spawn_failed: {e}"))??
    else {
        return Ok(super::io::command_output(
            None,
            None,
            true,
            String::new(),
            String::new(),
            false,
        ));
    };
    let finished = CancellationToken::new();
    let monitor = async {
        let timeout = async {
            match deadline {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        let status = tokio::select! {
            biased;
            _ = cancel.cancelled() => Err("cancelled".to_owned()),
            _ = timeout => Ok((None, true)),
            result = process.exit_code() => result
                .map(|code| (Some(code), false))
                .map_err(|e| format!("wait_failed: {e}")),
        };
        finished.cancel();
        job.terminate()
            .await
            .map_err(|e| format!("group_cleanup_failed: {e}"))?;
        status
    };
    let writer = async {
        if let Some((pipe, bytes)) = input {
            feed(pipe, bytes, &finished).await?;
        }
        Ok(())
    };
    let (status, written, out, err) = tokio::join!(
        monitor,
        writer,
        drain(stdout, &finished, Some((command_preview, Stream::Stdout))),
        drain(stderr, &finished, Some((command_preview, Stream::Stderr)))
    );
    let (exit_code, timed_out) = status?;
    written.map_err(pipe_error)?;
    let (out, out_truncated) = out.map_err(pipe_error)?;
    let (err, err_truncated) = err.map_err(pipe_error)?;
    Ok(super::io::command_output(
        exit_code.map(i64::from),
        None,
        timed_out,
        out,
        err,
        out_truncated || err_truncated,
    ))
}
