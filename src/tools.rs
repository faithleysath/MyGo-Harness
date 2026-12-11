use crate::{
    App, Result,
    codemode::{self, Call},
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

fn definition(
    name: &str,
    description: &str,
    properties: Value,
    required: &[&str],
    strict: bool,
) -> Value {
    json!({"type":"function", "name":name, "description":description, "strict":strict,
        "parameters":{"type":"object", "properties":properties, "required":required, "additionalProperties":false}})
}

static CODEMODE_DESCRIPTION: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    use codemode::vm;
    let foreground = codemode::FRONT_WAIT.as_secs();
    let memory = vm::MEMORY_BYTES >> 20;
    let stack = vm::STACK_BYTES >> 10;
    let calls = vm::HOST_CALLS;
    let handles = crate::native_ops::streams::PER_TASK;
    let slots = vm::GLOBAL_IO_SLOTS;
    let body = crate::native_ops::BODY_LIMIT >> 20;
    let text = crate::graph::TOOL_RESULT_TEXT_BYTES >> 10;
    let output = codemode::TASK_BYTES >> 20;
    let media = crate::media::MAX_ATTACHMENT_BYTES >> 20;
    format!(
        concat!(
            "Execute JavaScript as an async function body in a fresh QuickJS runtime (top-level await and return work). ",
            "Runs up to {foreground}s in the foreground and then automatically detaches to the background without losing work.\n\n",
            "Runtime:\n",
            "- {memory} MiB RAM, {stack} KiB stack; no fetch, Buffer or setTimeout; use built-in APIs, URL, URLSearchParams, atob, btoa, TextEncoder, TextDecoder, Date, console and await sleep(ms).\n",
            "- At most {calls} concurrent host calls and {handles} open streams per task ({slots} I/O slots globally); use a node's proc.exec for heavy CPU or memory work.\n",
            "- Shared workspace operations use vfs. Branch and task operations use branch and task. Host capabilities use cluster.node(target).\n\n",
            "Distributed workspace (vfs):\n",
            "- await vfs.readText(path) or vfs.read(path,{{encoding?:'utf8'}}); the default is Uint8Array. Reads and writes allow up to {body} MiB.\n",
            "- await vfs.write(path,textOrUint8Array,{{mimeType?,baseRevision?,parentIds?}}); omit the base for a new file, pass the revision_id from stat for an edit, or pass parentIds to merge heads.\n",
            "- await vfs.list(dir?,{{recursive?}}), vfs.glob(pattern), vfs.stat(path), vfs.mkdir(path), vfs.remove(path,{{recursive?}}), vfs.copy(from,to), vfs.move(from,to). Entries retain their entry_id across renames.\n",
            "- await vfs.render(entryId,revisionId?) returns content and the dependencies it actually used. Read skills on demand at /skills/<name>/SKILL.md. Markdown documents are ordinary .md files.\n",
            "- await vfs.snapshot(path,label?), vfs.snapshots(path?), vfs.restore(snapshotId), vfs.fork(snapshotId,destPath).\n",
            "- Use n.mygo.request for directory canvases (/canvas), placements, revision-anchored comments (/entries/{{id}}/comments), and extension actions (/entries/{{id}}/actions/{{action}}). Consult /openapi.json for request shapes.\n\n",
            "Cluster (cluster — host node handles; no bare global fs/http/proc/mcp/mygo/ext):\n",
            "- await cluster.nodes() returns [{{id,name,description,os,arch,online,role,exec_run,capabilities}}] sorted by (name, id).\n",
            "- const n = cluster.node(target) binds a node by exact id or unique name, exposing n.fs, n.http, n.proc, n.mcp, n.mygo, and n.ext.\n",
            "- Errors set error.code: ENODENOTFOUND, ENODEAMBIGUOUS, EACCES, ENODEUNREACH.\n\n",
            "Host Node Files (n.fs):\n",
            "- Relative and ~/ paths resolve from the target node's service user home; await n.fs.realpath(path) resolves canonical path.\n",
            "- await n.fs.read(path) (bytes), 'utf8'/{{encoding:'utf8'}} (text), {{offset,length}} (up to {body} MiB), or {{stream:true}} (async iterable of Uint8Array).\n",
            "- await n.fs.write(path,textOrBytesOrStream,{{append}}) returns bytes written. Streams work across nodes.\n",
            "- for await (const {{name,type}} of n.fs.readDir(path?)); await n.fs.stat(path,{{followSymlinks}}); n.fs.mkdir(path,{{recursive}}), n.fs.rename(from,to), n.fs.remove(path,{{recursive}}).\n\n",
            "HTTP (n.http):\n",
            "- await n.http.request(urlOrOpts,opts?) accepts (url,opts?) or ({{url,method,headers,body,timeoutMs,stream,followRedirects}}) and returns {{status,ok,headers,body,text(),json()}} ({body} MiB buffered or stream:true).\n",
            "- HTTP 4xx/5xx return normally; network/timeout/redirect/size failures throw Error with error.code.\n\n",
            "Processes (n.proc):\n",
            "- await n.proc.exec(program,args,{{cwd,env,stdin,timeoutMs,vfsMount}}) runs an executable directly on node n (no shell; pass vfsMount: '/skills/...' or {{vfsPath,syncBack?:true}} to check out a directory and write changes against its exported revisions; inspect vfs_sync for skipped files and conflicts; 1 MiB head+tail cap per stream).\n\n",
            "MCP (n.mcp) & Extensions (n.ext):\n",
            "- await n.mcp.servers(), n.mcp.tools(server,queryOrOpts?), n.mcp.call(server,tool,args), n.mcp.resources/resourceTemplates/readResource/prompts/getPrompt.\n",
            "- await n.ext.list(), n.ext.describe(id), n.ext.<id>.<method>(...args) (underscores map to hyphens).\n\n",
            "Branch, Tasks & MyGo (branch, task, n.mygo):\n",
            "- branch.id identifies this branch; branch.directoryId identifies its workspace directory (null for root); await branch.emit(textOrBlocks) queues a separate event in this branch.\n",
            "- task.id identifies this task; await task.detach(value?), task.list(), task.status(id), task.kill(id), task.renew(id, durationSeconds).\n",
            "- await n.mygo.request(pathOrOpts,opts?) calls node n's authenticated MyGo HTTP API (read /openapi.json for routes).\n\n",
            "Output (zero-copy media supported):\n",
            "- Return text, JSON-serializable values, or content blocks ({text} KiB inline text, {output} MiB task output budget). Oversized text keeps a head+tail preview and a codemode-output.txt file containing the full captured text. Console output accompanies the result.\n",
            "- Blocks: {{type:'text',text}}, or zero-copy media/file references: {{type:'image'|'audio'|'video'|'file', vfs_path}} | {{type:'...', entry_id, revision_id?}} | {{type:'...', upload_id}} | {{type:'...', source:{{owner_kind,owner_id,slot}}, blob_hash?, mime_type?, filename?}} (source authorizes the bytes and fixes their MIME) | {{type:'...', mime_type, data:Uint8Array}} (up to {media} MiB; unsupported modalities degrade gracefully)."
        ),
        foreground = foreground,
        memory = memory,
        stack = stack,
        calls = calls,
        handles = handles,
        slots = slots,
        body = body,
        text = text,
        output = output,
        media = media
    )
});

const CODEMODE_WAIT_DESCRIPTION: &str = concat!(
    "Wait in the current step for active codemode tasks, task events, or user messages without polling. ",
    "Call with {} (omit trigger_code) to wait for background task results or events; requires pending input or an active task, and returns on queued events, user messages, branch pause, all tasks finishing, or a 60-minute limit. ",
    "With trigger_code, race a one-shot async JS script (even with no active tasks) against those events; any competing event cancels the script and discards its output."
);

const CODE_PARAM_DESC: &str = "Async JavaScript function body (nonempty, up to 256 KiB).";
const LABEL_PARAM_DESC: &str =
    "Optional short name shown in task lists and lease warnings (up to 256 bytes).";
const TRIGGER_CODE_PARAM_DESC: &str = concat!(
    "Optional one-shot nonempty async JS body up to 256 KiB (omit when simply waiting for task completion/events). ",
    "Read-only host operations: VFS and filesystem reads, cluster.nodes, mcp.servers, task.list/status, and GET or HEAD HTTP/MyGo requests. task.id is null. ",
    "Not a periodic callback: returning any value (including null/undefined) or reaching the end wakes immediately with reason 'trigger', return value, and console output—write your own loop to poll a custom condition. ",
    "Keep side-effect-free (never recovered or replayed if interrupted). ",
    "Example: while (true) { const s = await task.status('cm_01h455vb4pex5vsknk084sn02q'); if (s.running_commands?.some(c => /ERR/.test(c.stderr))) return s; await sleep(500); }"
);

pub fn definitions() -> Value {
    json!([
        definition(
            "codemode",
            &CODEMODE_DESCRIPTION,
            json!({
                "code": {"type":"string", "description": CODE_PARAM_DESC},
                "label": {"type":"string", "description": LABEL_PARAM_DESC}
            }),
            &["code"],
            false
        ),
        definition(
            "codemode_wait",
            CODEMODE_WAIT_DESCRIPTION,
            json!({"trigger_code":{"type":"string", "description": TRIGGER_CODE_PARAM_DESC}}),
            &[],
            false
        )
    ])
}

/// Strict-mode tool schemas for OpenAI Responses API (`strict: true`, all properties required,
/// optional parameters nullable via `anyOf`).
pub fn strict_definitions() -> Value {
    json!([
        definition(
            "codemode",
            &CODEMODE_DESCRIPTION,
            json!({
                "code": {"type":"string", "description": CODE_PARAM_DESC},
                "label": {"anyOf":[{"type":"string"},{"type":"null"}], "description": LABEL_PARAM_DESC}
            }),
            &["code", "label"],
            true
        ),
        definition(
            "codemode_wait",
            CODEMODE_WAIT_DESCRIPTION,
            json!({
                "trigger_code": {"anyOf":[{"type":"string"},{"type":"null"}], "description": TRIGGER_CODE_PARAM_DESC}
            }),
            &["trigger_code"],
            true
        )
    ])
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Wait {
    trigger_code: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawScript {
    code: String,
    #[serde(default)]
    label: Option<String>,
}

pub struct Script {
    pub code: String,
    pub label: String,
}

enum Action {
    Run(Script),
    Wait(Option<String>),
}

fn action(name: &str, arguments: &str) -> std::result::Result<Action, String> {
    fn parse<T: serde::de::DeserializeOwned>(s: &str) -> std::result::Result<T, String> {
        serde_json::from_str(s).map_err(|e| e.to_string())
    }
    match name {
        "codemode" => {
            let raw: RawScript = parse(arguments)?;
            let script = Script {
                code: raw.code,
                label: raw.label.unwrap_or_default(),
            };
            if script.code.trim().is_empty()
                || script.code.len() > 256 * 1024
                || script.label.len() > 256
            {
                return Err(
                    "expected nonempty code up to 256 KiB and label up to 256 bytes".into(),
                );
            }
            Ok(Action::Run(script))
        }
        "codemode_wait" => {
            let code = parse::<Wait>(arguments)?.trigger_code;
            if code
                .as_ref()
                .is_some_and(|code| code.trim().is_empty() || code.len() > 256 * 1024)
            {
                return Err("expected nonempty trigger_code up to 256 KiB".into());
            }
            Ok(Action::Wait(code))
        }
        _ => Err(format!("unknown tool {name}")),
    }
}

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
    let ctx = call.delegation.checked(&app).await?;
    crate::delegation::scope(std::sync::Arc::new(ctx), async {
        match action(name, arguments) {
            Ok(Action::Run(script)) => codemode::run(app, call, script, hard).await,
            Ok(Action::Wait(code)) => codemode::wait(app, call, code, hard).await,
            Err(e) => {
                app.db
                    .call(move |s| {
                        if hard.is_cancelled() {
                            return Ok(());
                        }
                        call.reply(s, json!({"status":"error","error":e}))
                    })
                    .await
            }
        }
    })
    .await
}
