use super::live::{
    ByteRing, CommandPreview, Stream, leading_utf8_continuations, trim_trailing_incomplete_utf8,
};
use super::{DRAIN_GRACE, OUTPUT_LIMIT, string, timeout};

use serde_json::{Map, Value, json};
use std::{
    io,
    path::{Path, PathBuf},
};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::sync::CancellationToken;

pub struct Command {
    program: String,
    argv: Vec<String>,
    cwd: PathBuf,
    args: Value,
}
impl Command {
    pub fn validate(home: Option<&Path>, args: Value) -> Result<Self, String> {
        let program = string(&args, "program")?.to_owned();
        let argv = match args.get("args") {
            None => Vec::new(),
            Some(v) => v
                .as_array()
                .ok_or("args must be a string array")?
                .iter()
                .map(|v| {
                    v.as_str()
                        .map(str::to_owned)
                        .ok_or("args must be a string array")
                })
                .collect::<Result<Vec<_>, _>>()?,
        };
        if program.is_empty() || program.contains('\0') || argv.iter().any(|arg| arg.contains('\0'))
        {
            return Err("invalid program or argument".into());
        }
        let cwd_arg = match args.get("cwd") {
            Some(value) => Some(value.as_str().ok_or("cwd must be a valid path")?),
            None => None,
        };
        let cwd = crate::host_paths::resolve_cwd(home, cwd_arg).map_err(|e| {
            if e.to_string() == "cwd must be a valid path" {
                e.to_string()
            } else {
                format!("spawn_failed: {e}")
            }
        })?;
        if let Some(env) = args.get("env") {
            for (k, v) in env.as_object().ok_or("env must be an object")? {
                if k.is_empty()
                    || k.contains(['=', '\0'])
                    || !v.as_str().is_some_and(|s| !s.contains('\0'))
                {
                    return Err("invalid environment name or value".into());
                }
            }
        }
        let _ = timeout(&args)?;
        Ok(Self {
            program,
            argv,
            cwd,
            args,
        })
    }
    pub fn cwd(&self) -> &Path {
        &self.cwd
    }
    pub fn program(&self) -> &str {
        &self.program
    }
    pub fn mount_option(&self) -> Option<&Value> {
        self.args.get("vfsMount")
    }
    pub fn set_mount(&mut self, tmp_dir: &Path) {
        let args = &mut self.args;
        if args
            .get("cwd")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .is_none()
        {
            self.cwd = tmp_dir.to_owned();
        }
        if let Some(obj) = args.as_object_mut() {
            if !obj.get("env").is_some_and(Value::is_object) {
                obj.insert("env".into(), Value::Object(Map::new()));
            }
            if let Some(em) = obj.get_mut("env").and_then(Value::as_object_mut) {
                em.insert("MYGO_VFS_MOUNT".into(), json!(tmp_dir.to_string_lossy()));
            }
        }
    }
    pub async fn execute(
        &self,
        stdin: Option<Vec<u8>>,
        cancel: CancellationToken,
        preview: &CommandPreview<'_>,
    ) -> Result<Value, String> {
        #[cfg(unix)]
        use super::process::execute;
        #[cfg(windows)]
        use super::windows::execute;
        execute(
            &self.program,
            &self.argv,
            &self.cwd,
            &self.args,
            stdin,
            cancel,
            preview,
        )
        .await
    }
}

pub(super) async fn drain(
    mut reader: impl AsyncRead + Unpin,
    finished: &CancellationToken,
    preview: Option<(&CommandPreview<'_>, Stream)>,
) -> io::Result<(String, bool)> {
    const HEAD_LIMIT: usize = 256 * 1024;
    const TAIL_LIMIT: usize = OUTPUT_LIMIT - HEAD_LIMIT;
    let deadline = async {
        finished.cancelled().await;
        tokio::time::sleep(DRAIN_GRACE).await;
    };
    tokio::pin!(deadline);
    let mut head = Vec::new();
    let mut tail = ByteRing::<TAIL_LIMIT>::default();
    let mut timed_out_drain = false;
    let mut chunk = vec![0u8; 8192];
    loop {
        let n = tokio::select! {
            biased;
            _ = &mut deadline => { timed_out_drain = true; break; }
            n = reader.read(&mut chunk) => n?,
        };
        if n == 0 {
            break;
        }
        if let Some((command, stream)) = &preview {
            command.append(stream, &chunk[..n]);
        }
        let mut slice = &chunk[..n];
        if head.len() < HEAD_LIMIT {
            let take = slice.len().min(HEAD_LIMIT - head.len());
            head.extend_from_slice(&slice[..take]);
            slice = &slice[take..];
        }
        if !slice.is_empty() {
            tail.push(slice);
        }
    }
    let mut dropped = tail.dropped();
    if dropped == 0 {
        head.extend(tail.into_vec());
        let text = String::from_utf8(head)
            .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned());
        return Ok((text, timed_out_drain));
    }
    let tail_bytes = tail.make_contiguous();
    let skip_tail = leading_utf8_continuations(tail_bytes);
    dropped = dropped.saturating_add(skip_tail as u64);
    let head_end = trim_trailing_incomplete_utf8(&head);
    dropped = dropped.saturating_add((head.len() - head_end) as u64);
    let out = format!(
        "{}\n... [truncated {dropped} bytes] ...\n{}",
        String::from_utf8_lossy(&head[..head_end]),
        String::from_utf8_lossy(&tail_bytes[skip_tail..])
    );
    Ok((out, true))
}
