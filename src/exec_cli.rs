use crate::{Cli, style::Style};
use crate::{
    CliArgs,
    daemon_client::{ApiClient, ConnectArgs, Endpoint, run_cli_async},
};
use futures_util::{StreamExt, TryStreamExt};
use serde_json::{Map, Value, json};
use std::{
    collections::HashSet,
    ffi::OsString,
    io::{self, IsTerminal, Read, Write},
    process::ExitCode,
    time::Duration,
};
use tokio_util::codec::FramedRead;
use tokio_util::io::StreamReader;

const SSE_LINE_LIMIT: usize = 4 * 1024 * 1024;
const EXIT_TIMEOUT: u8 = 124;
const EXIT_SIGINT: u8 = 130;
#[cfg(unix)]
const EXIT_SIGTERM: u8 = 143;

pub struct Options {
    branch: Option<String>,
    model: Option<String>,
    reasoning: Option<String>,
    cache_ttl: Option<String>,
    title: Option<String>,
    node: Option<String>,
    timeout: Option<Duration>,
    json: bool,
    connect: ConnectArgs,
    prompt_parts: Vec<String>,
}

fn help() {
    let s = Style::stdout();
    s.usage("mygo exec [OPTIONS] [PROMPT...]");
    println!("Run a prompt against a MyGo daemon (new branch or attach to an existing one).");
    println!("Reads the prompt from positional arguments, '-' or piped stdin.");
    s.section("Options:");
    s.row(
        "-b, --branch <ID>",
        "Continue or attach to an existing branch (brn_...)",
    );
    s.row(
        "-m, --model <ID_OR_KEY>",
        "Model ID (mdl_...) or unique model_key",
    );
    s.row(
        "--reasoning <EFFORT>",
        "Reasoning effort (e.g. none, low, medium, high)",
    );
    s.row("--cache-ttl <5m|1h>", "Prompt cache TTL (Anthropic models)");
    s.row("--title <TITLE>", "Branch title");
    s.row(
        "--node <TARGET>",
        "Target cluster node ID or name for this run",
    );
    s.row(
        "--timeout <SECS>",
        "Soft-pause and exit 124 after this many seconds",
    );
    s.row("--json", "Emit line-flushed NDJSON events to stdout");
    s.row("--url <URL>", "Daemon base URL (or env MYGO_URL)");
    s.row(
        "--token <TOKEN>",
        "Bearer token for --url (or env MYGO_TOKEN)",
    );
    #[cfg(unix)]
    s.row(
        "--unix-socket <PATH>",
        "Connect via this local daemon Unix socket (alias: --socket)",
    );
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    s.row(
        "--system",
        "Connect to the system-wide service instead of the user service",
    );
    s.help_option();
}

pub fn parse(args: impl Iterator<Item = OsString>) -> Result<Cli, String> {
    let mut iter = CliArgs::new(args);
    let mut options = Options {
        branch: None,
        model: None,
        reasoning: None,
        cache_ttl: None,
        title: None,
        node: None,
        timeout: None,
        json: false,
        connect: ConnectArgs::default(),
        prompt_parts: Vec::new(),
    };
    let mut positional_only = false;

    while let Some(raw) = iter.next_raw() {
        if positional_only {
            options
                .prompt_parts
                .push(raw.into_string().map_err(|_| "non-UTF-8 prompt argument")?);
            continue;
        }
        if raw == "--" {
            positional_only = true;
            continue;
        }
        if raw == "-" || !raw.as_encoded_bytes().starts_with(b"-") {
            options
                .prompt_parts
                .push(raw.into_string().map_err(|_| "non-UTF-8 prompt argument")?);
            continue;
        }
        let (flag, inline) = iter.flag(raw)?;
        let flag = flag.as_str();
        if options
            .connect
            .try_parse_flag(flag, inline.clone(), &mut iter)?
        {
            continue;
        }
        match flag {
            "-h" | "--help" if inline.is_none() => {
                help();
                return Ok(Cli::Exit(ExitCode::SUCCESS));
            }
            "-b" | "--branch" => {
                let v = iter.take_str(inline, flag)?;
                if v.trim().is_empty() {
                    return Err("--branch requires a non-empty branch ID".into());
                }
                options.branch = Some(v);
            }
            "-m" | "--model" => {
                let v = iter.take_str(inline, flag)?;
                if v.trim().is_empty() {
                    return Err("--model requires a model ID or model_key".into());
                }
                options.model = Some(v);
            }
            "--reasoning" => {
                options.reasoning = Some(iter.take_str(inline, flag)?);
            }
            "--cache-ttl" => {
                let v = iter.take_str(inline, flag)?;
                if !matches!(v.as_str(), "5m" | "1h") {
                    return Err("--cache-ttl must be '5m' or '1h'".into());
                }
                options.cache_ttl = Some(v);
            }
            "--title" => {
                options.title = Some(iter.take_str(inline, flag)?);
            }
            "--node" => {
                let v = iter.take_str(inline, flag)?;
                if v.trim().is_empty() {
                    return Err("--node requires a node ID or name".into());
                }
                options.node = Some(v);
            }
            "--timeout" => {
                let raw_secs = iter.take_str(inline, flag)?;
                let secs: f64 = raw_secs
                    .parse()
                    .map_err(|_| format!("invalid --timeout value {raw_secs:?}"))?;
                if !secs.is_finite() || secs <= 0.0 || secs > 86_400.0 {
                    return Err("--timeout must be a positive number of seconds (<= 86400)".into());
                }
                options.timeout = Some(Duration::from_secs_f64(secs));
            }
            "--json" if inline.is_none() => {
                options.json = true;
            }
            _ => return Err(format!("unexpected or duplicate option {flag:?} for exec")),
        }
    }

    options.connect.validate()?;
    Ok(Cli::Exec(options))
}

fn read_stdin_trimmed_end() -> io::Result<String> {
    let mut buf = String::new();
    io::stdin().read_to_string(&mut buf)?;
    Ok(buf.trim_end_matches(['\r', '\n']).to_owned())
}

impl Options {
    fn resolve_prompt(&self) -> io::Result<Option<String>> {
        if self.prompt_parts.len() == 1 && self.prompt_parts[0] == "-" {
            let trimmed = read_stdin_trimmed_end()?;
            if trimmed.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "empty prompt from stdin",
                ));
            }
            return Ok(Some(trimmed));
        }
        if !self.prompt_parts.is_empty() {
            return Ok(Some(self.prompt_parts.join(" ")));
        }
        if !io::stdin().is_terminal() {
            let trimmed = read_stdin_trimmed_end()?;
            if !trimmed.is_empty() {
                return Ok(Some(trimmed));
            }
        }
        if self.branch.is_some() {
            return Ok(None);
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "prompt required (pass arguments, pipe stdin, or attach with --branch <ID>)",
        ))
    }

    pub fn run(self) -> ExitCode {
        let prompt = match self.resolve_prompt() {
            Ok(p) => p,
            Err(e) => {
                eprintln!("{} {e}", Style::stderr().error("error:"));
                return ExitCode::from(2);
            }
        };
        let endpoint = match self.connect.resolve_endpoint() {
            Ok(ep) => ep,
            Err(e) => {
                eprintln!("{} {e}", Style::stderr().error("error:"));
                return ExitCode::FAILURE;
            }
        };
        match run_cli_async(exec_async(self, endpoint, prompt)) {
            Ok(Ok(code)) => code,
            Ok(Err(e)) | Err(e) => {
                eprintln!("{} {e}", Style::stderr().error("error:"));
                ExitCode::FAILURE
            }
        }
    }
}

async fn resolve_model_id(client: &ApiClient, spec: Option<&str>) -> Result<String, String> {
    if let Some(s) = spec
        && s.starts_with("mdl_")
    {
        return Ok(s.to_owned());
    }
    let val = client.get_value("/models").await?;
    let models: Vec<(&str, &str)> = val
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|m| Some((m["id"].as_str()?, m["model_key"].as_str()?)))
                .collect()
        })
        .unwrap_or_default();
    match spec {
        None => match models.as_slice() {
            [] => Err(
                "no available models configured on the daemon; add a provider/model first or pass --model"
                    .into(),
            ),
            [(id, _)] => Ok((*id).to_owned()),
            many => {
                let list: Vec<String> = many
                    .iter()
                    .take(10)
                    .map(|(id, key)| format!("{key} ({id})"))
                    .collect();
                Err(format!(
                    "multiple models available; pass --model <ID_OR_KEY>: {}",
                    list.join(", ")
                ))
            }
        },
        Some(target) => {
            let exact: Vec<&str> = models
                .iter()
                .filter(|&&(id, key)| id == target || key == target)
                .map(|&(id, _)| id)
                .collect();
            match exact.as_slice() {
                [only] => Ok((*only).to_owned()),
                [] => {
                    let ci: Vec<&str> = models
                        .iter()
                        .filter(|&&(_, key)| key.eq_ignore_ascii_case(target))
                        .map(|&(id, _)| id)
                        .collect();
                    if ci.len() == 1 {
                        return Ok(ci[0].to_owned());
                    }
                    Err(format!(
                        "model {target:?} not found; run against /models or pass a valid model ID/key"
                    ))
                }
                many => Err(format!(
                    "model key {target:?} is ambiguous ({}); pass an explicit mdl_... ID",
                    many.join(", ")
                )),
            }
        }
    }
}

fn default_title(prompt: &str) -> String {
    let mut out = String::with_capacity(prompt.len().min(80));
    let mut space = false;
    for ch in prompt.chars() {
        if out.len() == 80 {
            break;
        }
        if ch.is_whitespace() {
            space = !out.is_empty();
            continue;
        }
        if space {
            out.push(' ');
            space = false;
        }
        if out.len() + ch.len_utf8() > 80 {
            break;
        }
        out.push(ch);
    }
    out
}

fn json_line(out: &mut impl Write, value: &impl serde::Serialize) {
    let _ = serde_json::to_writer(&mut *out, value);
    let _ = out.write_all(b"\n");
    let _ = out.flush();
}

fn emit_json_line(value: &Value) {
    json_line(&mut io::stdout().lock(), value);
}

fn extract_assistant_text(payload: &Value) -> String {
    let mut text = String::new();
    if let Some(parts) = payload.get("content").and_then(Value::as_array) {
        for part in parts {
            let piece = match part.get("type").and_then(Value::as_str) {
                Some("output_text" | "text") => part.get("text").and_then(Value::as_str),
                Some("refusal") => part.get("refusal").and_then(Value::as_str),
                _ => None,
            };
            if let Some(piece) = piece {
                if !text.is_empty() {
                    text.push('\n');
                }
                text.push_str(piece);
            }
        }
    } else if let Some(s) = payload.get("content").and_then(Value::as_str) {
        text.push_str(s);
    }
    text
}

enum RunOutcome {
    Idle,
    Paused(String),
    Timeout,
    Interrupted(u8),
    StreamError(String),
}

struct HumanPrinter {
    out: io::StdoutLock<'static>,
    streamed_text_calls: HashSet<String>,
    wrote_stdout: bool,
    last_stdout_newline: bool,
}

impl HumanPrinter {
    fn new() -> Self {
        Self {
            out: io::stdout().lock(),
            streamed_text_calls: HashSet::new(),
            wrote_stdout: false,
            last_stdout_newline: true,
        }
    }

    fn write_stdout_text(&mut self, text: &str) {
        if text.is_empty() {
            return;
        }
        let _ = self.out.write_all(text.as_bytes());
        let _ = self.out.flush();
        self.wrote_stdout = true;
        self.last_stdout_newline = text.ends_with('\n');
    }

    fn ensure_stdout_newline(&mut self) {
        if self.wrote_stdout && !self.last_stdout_newline {
            let _ = self.out.write_all(b"\n");
            let _ = self.out.flush();
            self.last_stdout_newline = true;
        }
    }

    fn handle_event(&mut self, event: &str, data: &Value) {
        match event {
            "message.delta" => {
                if data["field"].as_str() == Some("text")
                    && let Some(delta) = data["delta"].as_str()
                {
                    if let Some(cid) = data["run_id"].as_str()
                        && !self.streamed_text_calls.contains(cid)
                    {
                        self.streamed_text_calls.insert(cid.to_owned());
                    }
                    self.write_stdout_text(delta);
                }
            }
            "message.started" => {
                if data["kind"].as_str() == Some("function_call") {
                    let name = data["name"].as_str().unwrap_or("tool");
                    self.ensure_stdout_newline();
                    eprintln!("{} {name}", Style::stderr().dim("[tool]"));
                }
            }
            "message.saved" => {
                if data["kind"].as_str() == Some("assistant") {
                    let already = data["run_id"]
                        .as_str()
                        .is_some_and(|cid| self.streamed_text_calls.contains(cid));
                    if !already {
                        let text = extract_assistant_text(&data["payload"]);
                        if !text.is_empty() {
                            self.write_stdout_text(&text);
                        }
                    }
                }
            }
            "attempt.retry" => {
                let attempt = data["attempt"].as_u64().unwrap_or(1);
                let reason = data["reason"].as_str().unwrap_or("transient error");
                let backoff_ms = data["backoff_ms"].as_i64().unwrap_or(0);
                self.ensure_stdout_newline();
                eprintln!(
                    "{} {reason} ({backoff_ms}ms)",
                    Style::stderr().dim(&format!("[retry #{attempt}]"))
                );
            }
            _ => {}
        }
    }
}

fn emit_result(
    json_out: bool,
    bid: &str,
    status: &str,
    err: Option<&str>,
    human: Option<&str>,
    dim: bool,
) {
    if json_out {
        let mut obj = Map::new();
        obj.insert("type".into(), json!("result"));
        obj.insert("branch_id".into(), json!(bid));
        obj.insert("status".into(), json!(status));
        if let Some(e) = err {
            obj.insert("error".into(), json!(e));
        }
        emit_json_line(&Value::Object(obj));
    } else if let Some(msg) = human {
        let se = Style::stderr();
        if dim {
            eprintln!("{} {msg}", se.dim("[mygo]"));
        } else {
            eprintln!("{} {msg}", se.error("error:"));
        }
    }
}

async fn exec_async(
    options: Options,
    endpoint: Endpoint,
    prompt: Option<String>,
) -> Result<ExitCode, String> {
    let client = ApiClient::new(endpoint, None)?;

    // 1. Create or attach/patch branch
    let mut fields = Map::new();
    if let Some(ref effort) = options.reasoning {
        fields.insert("reasoning_effort".into(), json!(effort));
    }
    if let Some(ref ttl) = options.cache_ttl {
        fields.insert("cache_ttl".into(), json!(ttl));
    }
    let (branch, created) = match &options.branch {
        None => {
            let model_id = resolve_model_id(&client, options.model.as_deref()).await?;
            fields.insert("model_id".into(), json!(model_id));
            let title = options
                .title
                .clone()
                .or_else(|| prompt.as_deref().map(default_title))
                .unwrap_or_default();
            if !title.is_empty() {
                fields.insert("title".into(), json!(title));
            }
            let b = client
                .send_value(
                    reqwest::Method::POST,
                    "/branches",
                    Some(&Value::Object(fields)),
                )
                .await
                .map_err(|e| format!("create branch: {e}"))?;
            (b, true)
        }
        Some(bid) => {
            if let Some(ref spec) = options.model {
                fields.insert(
                    "model_id".into(),
                    json!(resolve_model_id(&client, Some(spec)).await?),
                );
            }
            if let Some(ref title) = options.title {
                fields.insert("title".into(), json!(title));
            }
            let path = format!("/branches/{bid}");
            let b = if fields.is_empty() {
                client.get_value(&path).await
            } else {
                client
                    .send_value(reqwest::Method::PATCH, &path, Some(&Value::Object(fields)))
                    .await
            }
            .map_err(|e| format!("branch {bid}: {e}"))?;
            (b, false)
        }
    };

    let bid = branch["id"]
        .as_str()
        .ok_or_else(|| "missing branch id in response".to_owned())?
        .to_owned();
    let model_id = branch["model_id"].as_str().unwrap_or("");
    if options.json {
        emit_json_line(&json!({
            "type": "branch",
            "branch_id": bid,
            "model_id": model_id,
            "created": created,
        }));
    } else {
        eprintln!(
            "{} branch {bid} ({model_id})",
            Style::stderr().dim("[mygo]")
        );
    }

    // 2. Enqueue prompt message (if provided)
    if let Some(text) = prompt {
        let msg_path = format!("/branches/{bid}/inbox");
        let payload = json!({"content": [{"type": "text", "text": text}]});
        client
            .send_value(reqwest::Method::POST, &msg_path, Some(&payload))
            .await
            .map_err(|e| format!("enqueue message: {e}"))?;
    }

    // 3. Subscribe to SSE BEFORE triggering POST /run so fast completions are never missed
    let events_path = format!("/branches/{bid}/events");
    let sse_res = client
        .request(reqwest::Method::GET, &events_path)
        .header("Accept", "text/event-stream")
        .send()
        .await
        .map_err(|e| format!("subscribe events: {e}"))?;
    if !sse_res.status().is_success() {
        return Err(format!(
            "subscribe events: {}",
            ApiClient::read_api_error(sse_res).await
        ));
    }

    // 4. Start (or resume) the branch run
    let run_path = format!("/branches/{bid}/run");
    let run_body = match &options.node {
        Some(node) => json!({"node": node}),
        None => json!({}),
    };
    let started = client
        .send_value(reqwest::Method::POST, &run_path, Some(&run_body))
        .await
        .map_err(|e| format!("start run: {e}"))?;

    match started["status"].as_str() {
        Some("idle") => {
            emit_result(options.json, &bid, "idle", None, None, false);
            return Ok(ExitCode::SUCCESS);
        }
        Some("paused") => {
            let err = started["last_error"].as_str().unwrap_or("");
            emit_result(
                options.json,
                &bid,
                "paused",
                Some(err),
                Some(&format!("branch paused: {err}")),
                false,
            );
            return Ok(ExitCode::FAILURE);
        }
        _ => {}
    }

    // 5. Stream SSE events until session settles, times out, or receives SIGINT/SIGTERM
    let byte_stream = sse_res.bytes_stream().map_err(io::Error::other);
    let mut lines = FramedRead::new(
        StreamReader::new(byte_stream),
        crate::model::SseLines::new(SSE_LINE_LIMIT),
    );
    let mut printer = HumanPrinter::new();
    let deadline = options.timeout.map(|d| tokio::time::Instant::now() + d);

    #[cfg(unix)]
    let mut sigterm =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();

    let mut cur_event = String::new();
    let mut cur_data = String::new();

    let outcome = loop {
        let next_line = tokio::select! {
            biased;
            _ = tokio::signal::ctrl_c() => break RunOutcome::Interrupted(EXIT_SIGINT),
            _ = async {
                #[cfg(unix)]
                if let Some(sig) = sigterm.as_mut() {
                    let _ = sig.recv().await;
                    return;
                }
                std::future::pending::<()>().await
            } => {
                #[cfg(unix)]
                break RunOutcome::Interrupted(EXIT_SIGTERM);
                #[cfg(not(unix))]
                unreachable!()
            }
            _ = async {
                match deadline {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            } => break RunOutcome::Timeout,
            line = lines.next() => line,
        };

        let line = match next_line {
            Some(Ok(l)) => l,
            Some(Err(e)) => break RunOutcome::StreamError(format!("SSE read error: {e}")),
            None => {
                // Stream closed cleanly; verify final branch status once.
                let path = format!("/branches/{bid}");
                match client.get_value(&path).await {
                    Ok(b) => match b["status"].as_str().unwrap_or("") {
                        "idle" => break RunOutcome::Idle,
                        "paused" => {
                            break RunOutcome::Paused(
                                b["last_error"].as_str().unwrap_or("").to_owned(),
                            );
                        }
                        st => {
                            break RunOutcome::StreamError(format!(
                                "event stream closed while branch was {st}"
                            ));
                        }
                    },
                    Err(e) => break RunOutcome::StreamError(e),
                }
            }
        };

        let Ok(line) = std::str::from_utf8(&line) else {
            break RunOutcome::StreamError("SSE read error: Unable to decode input as UTF8".into());
        };
        let line = line.strip_suffix('\r').unwrap_or(line);
        if line.is_empty() {
            if cur_data.is_empty() {
                cur_event.clear();
                continue;
            }
            let event_name = if cur_event.is_empty() {
                "message"
            } else {
                cur_event.as_str()
            };
            if !options.json
                && !matches!(
                    event_name,
                    "branch.status"
                        | "message.delta"
                        | "message.started"
                        | "message.saved"
                        | "attempt.retry"
                )
            {
                cur_event.clear();
                cur_data.clear();
                continue;
            }
            let parsed = serde_json::from_str::<Value>(&cur_data)
                .unwrap_or_else(|_| Value::String(cur_data.clone()));
            if options.json {
                json_line(
                    &mut printer.out,
                    &json!({ "type": "event", "event": event_name, "data": parsed }),
                );
            } else {
                printer.handle_event(event_name, &parsed);
            }

            if event_name == "branch.status" {
                match parsed["status"].as_str() {
                    Some("idle") => break RunOutcome::Idle,
                    Some("paused") => {
                        break RunOutcome::Paused(
                            parsed["reason"].as_str().unwrap_or("").to_owned(),
                        );
                    }
                    _ => {}
                }
            }
            cur_event.clear();
            cur_data.clear();
            continue;
        }
        if line.starts_with(':') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("event:") {
            cur_event.clear();
            cur_event.push_str(rest.strip_prefix(' ').unwrap_or(rest));
        } else if let Some(rest) = line.strip_prefix("data:") {
            if !cur_data.is_empty() {
                cur_data.push('\n');
            }
            cur_data.push_str(rest.strip_prefix(' ').unwrap_or(rest));
        }
    };

    if !options.json {
        printer.ensure_stdout_newline();
    }

    Ok(match outcome {
        RunOutcome::Idle => {
            emit_result(options.json, &bid, "idle", None, None, false);
            ExitCode::SUCCESS
        }
        RunOutcome::Paused(reason) => {
            let human = if reason.is_empty() {
                "branch paused".to_owned()
            } else {
                format!("branch paused: {reason}")
            };
            emit_result(
                options.json,
                &bid,
                "paused",
                Some(&reason),
                Some(&human),
                false,
            );
            ExitCode::FAILURE
        }
        RunOutcome::Timeout => {
            client.soft_pause(&bid).await;
            let human = format!("timed out; soft pause requested for {bid}");
            emit_result(
                options.json,
                &bid,
                "timeout",
                Some("timed out; soft pause requested"),
                Some(&human),
                false,
            );
            ExitCode::from(EXIT_TIMEOUT)
        }
        RunOutcome::Interrupted(code) => {
            client.soft_pause(&bid).await;
            let human = format!("interrupted; soft pause requested for {bid}");
            emit_result(options.json, &bid, "interrupted", None, Some(&human), true);
            ExitCode::from(code)
        }
        RunOutcome::StreamError(msg) => {
            emit_result(options.json, &bid, "error", Some(&msg), Some(&msg), false);
            ExitCode::FAILURE
        }
    })
}
