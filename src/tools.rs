use crate::{
    App, Result,
    codemode::{self, Call},
    id::ItemId,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

fn definition(name: &str, description: &str, properties: Value, required: &[&str]) -> Value {
    json!({"type":"function", "name":name, "description":description, "strict":false,
        "parameters":{"type":"object", "properties":properties, "required":required, "additionalProperties":false}})
}

pub fn definitions() -> Value {
    json!([
        definition(
            "codemode",
            concat!(
                "Execute JavaScript as an async function body in a fresh QuickJS runtime. Top-level await and return work.\n\n",
                "Runtime:\n",
                "- 96 MiB RAM, 256 KiB stack; no fetch, Buffer or setTimeout; use built-in APIs, URL, URLSearchParams, atob, btoa, TextEncoder, TextDecoder, Date, console and await sleep(ms).\n",
                "- At most 16 concurrent host calls or open streams per task (32 I/O slots globally); use a node's proc.exec for heavy CPU or memory work.\n",
                "- Native file and HTTP APIs work on nodes without shell utilities.\n\n",
                "Cluster (cluster):\n",
                "- There are no bare global fs, http, proc, mcp, or mygo APIs; every host capability is accessed via a node handle.\n",
                "- await cluster.nodes() returns [{id,name,description,os,arch,online}] sorted by (name, id) (e.g. os: 'macos'|'linux'|'windows', arch: 'aarch64'|'x86_64').\n",
                "- const n = cluster.node(target) creates a handle for a node by exact id or unique name, exposing n.fs, n.http, n.proc, n.mcp, and n.mygo.\n",
                "- Node resolution/transport errors set error.code: ENODENOTFOUND (unknown target), ENODEAMBIGUOUS (duplicate name; pass id), ENODEUNREACH (node offline or disconnected mid-call).\n\n",
                "Files (n.fs):\n",
                "- Relative file paths resolve from the target node's service user home directory; await n.fs.realpath(path) resolves a canonical path.\n",
                "- n.fs.read/write handle regular files only: await n.fs.read(path) for bytes, {encoding:'utf8'} for text, {offset,length} for a buffered byte slice (up to 8 MiB), or {stream:true} for an async iterable of Uint8Array chunks.\n",
                "- await n.fs.write(path,textOrBytesOrStream,{append}) returns bytes written. Streams work across nodes: await b.fs.write(dst,await a.fs.read(src,{stream:true})).\n",
                "- for await (const {name,type} of n.fs.readDir(path)) iterates one directory. await n.fs.stat(path,{followSymlinks}) returns {type,size,mtimeMs}; types are file, directory, symlink or other.\n",
                "- await n.fs.mkdir(path,{recursive}), n.fs.rename(from,to), n.fs.remove(path,{recursive}). File errors have a code such as ENOENT, EACCES or EXDEV.\n\n",
                "HTTP (n.http):\n",
                "- await n.http.request({url,method,headers,body,timeoutMs,stream,followRedirects}) executes from node n (string header values, text/Uint8Array/stream/JSON-object body; followRedirects defaults to false and strips auth/cookie headers across origins) and returns status, headers and body.\n",
                "- A buffered response has byte body and synchronous text()/json(). stream:true returns headers early and a single-use async byte iterable. Buffered reads and bodies are limited to 8 MiB.\n",
                "- Use for await on streams; break closes them, or call await body.return() to discard an unread response.\n",
                "- Use new TextDecoder().decode(chunk,{stream:true}) with the same decoder for each chunk, then decoder.decode() to flush.\n\n",
                "Processes (n.proc):\n",
                "- await n.proc.exec(program,args,{cwd,env,stdin,timeoutMs}) runs an executable directly on node n (cwd defaults to the target node's service user home directory; no shell; text/Uint8Array stdin; on Windows nodes .bat/.cmd require cmd.exe), kills its process group on exit, and returns {exit_code,signal,timed_out,stdout,stderr,truncated} (1 MiB head+tail cap per stream; on timeout, kills the process group and returns timed_out: true with captured output).\n\n",
                "MCP (n.mcp):\n",
                "- await n.mcp.servers() lists enabled MCP servers on node n (both cluster-shared and node-local) as [{id,name,description,shared}]. await n.mcp.tools(server,{query?,cursor?}) returns {tools,nextCursor} with names, descriptions and inputSchema; pass nextCursor as cursor to continue.\n",
                "- await n.mcp.call(server,tool,args) calls by exact server name/id and tool name with an object on node n (session-isolated) and returns {content,structuredContent?,isError}. Check isError for tool failures; mid-call disconnect fails without replaying.\n",
                "- n.mcp.resources(server,{cursor?}), n.mcp.resourceTemplates(server,{cursor?}) and n.mcp.prompts(server,{cursor?}) return one page under resources, resourceTemplates or prompts plus nextCursor.\n",
                "- await n.mcp.readResource(server,uri) returns {contents:[{uri,mimeType?,content}]}. Expand a template's uriTemplate into a concrete URI first.\n",
                "- await n.mcp.getPrompt(server,name,args?) accepts string argument values and returns {description?,messages:[{role,content}]}.\n",
                "- MCP text and image/audio/video blocks are ready to return or emit. Binary data is Uint8Array. Other resource types give {type:'blob',mime_type,data} for script use. Save up to 8 MiB with n.fs.write(path,block.data); larger blobs can stream via await n.fs.write(path,(async function*(){yield block.data})()).\n",
                "- A resource_link has a uri to read explicitly; an embedded resource has resource.content. Return just the blocks or JSON fields you select. Example: return (await n.mcp.getPrompt(server,name)).messages[0].content.\n\n",
                "Session, Tasks & MyGo (session, task, n.mygo):\n",
                "- session.id identifies this session; await session.emit(textOrBlocks) queues a separate event in this session (rate-limited: burst 8, 1/s refill, max 128 queued messages per session; nonempty; max 256 KiB text).\n",
                "- task.id identifies this task; await task.list() returns an array of active tasks in this session; await task.status(id) returns a live snapshot (with console, running_commands, running_mcp_calls; unchanged checks collapse repeat text) or final summary (calls share a 100ms throttle).\n",
                "- await task.kill(id) stops an active task and its managed commands (returns final status if reaped within 3s, else 'stopping'). await task.renew(id, durationSeconds) replaces another live task's remaining lease (1..=86400; initial lease is 2h; cannot renew self).\n",
                "- await n.mygo.request({path,method,headers,body,timeoutMs,stream}) calls node n's internal MyGo HTTP API (no host or token needed; plain objects serialize with application/json; stream:true is required for SSE endpoints such as /sessions/{sid}/events).\n",
                "- Read /openapi.json via n.mygo.request for all routes and schemas (sessions, messages, run/pause, history, context, events, providers, models, cluster, mcp, calls, attachments).\n\n",
                "Output:\n",
                "- Return text, JSON-serializable values, or content blocks (256 KiB text budget: foreground errors if exceeded so filter/slice in JS; background truncates head+tail; 52 MiB media budget). Console output (latest 256 KiB) accompanies the result.\n",
                "- Blocks: {type:'text',text} (nonempty), {type:'image'|'audio'|'video',attachment_id}, or {type:'image'|'audio'|'video',mime_type,data:Uint8Array} (up to 50 MiB, when supported by the session model)."
            ),
            json!({
                "code": {"type":"string", "description":"Async JavaScript function body (nonempty, up to 256 KiB)."},
                "background": {"type":"boolean", "description":"Default false waits up to 90s in the foreground, then automatically detaches to the background without losing work. Never set true if your next step is simply codemode_wait({}); set true only for immediate concurrent work or a persistent listener/service."},
                "label": {"type":"string", "description":"Optional short name shown in task lists and lease warnings (up to 256 bytes)."}
            }),
            &["code"]
        ),
        definition(
            "codemode_wait",
            concat!(
                "Wait in the current step for active codemode tasks, task events, or user messages without polling. ",
                "Call with {} (omit trigger_code) to wait for background task results or events; requires pending input or an active task, and returns on queued events, user messages, session pause, all tasks finishing, or a 60-minute limit. ",
                "With trigger_code, race a one-shot async JS script (even with no active tasks) against those events; any competing event cancels the script and discards its output."
            ),
            json!({"trigger_code":{"type":"string", "description":concat!(
                "Optional one-shot nonempty async JS body up to 256 KiB (omit when simply waiting for task completion/events). ",
                "Same runtime as codemode (cluster.nodes/node, task.list/status, session.id, URL, URLSearchParams, atob, btoa, sleep; no session.emit, task.kill, or task.renew; task.id is null). ",
                "Not a periodic callback: returning any value (including null/undefined) or reaching the end wakes immediately with reason 'trigger', return value, and console output—write your own loop to poll a custom condition. ",
                "Keep side-effect-free (never recovered or replayed if interrupted). ",
                "Example: while (true) { const s = await task.status('cm_01h455vb4pex5vsknk084sn02q'); if (s.running_commands?.some(c => /ERR/.test(c.stderr))) return s; await sleep(500); }"
            )}}),
            &[]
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
pub struct Script {
    pub code: String,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub background: bool,
}

enum Action {
    Run(Script),
    Wait(Option<String>),
}

pub(crate) fn task_id(id: &str) -> std::result::Result<ItemId, String> {
    ItemId::from_task_id(id)
}

fn action(name: &str, arguments: &str) -> std::result::Result<Action, String> {
    fn parse<T: serde::de::DeserializeOwned>(s: &str) -> std::result::Result<T, String> {
        serde_json::from_str(s).map_err(|e| e.to_string())
    }
    match name {
        "codemode" => {
            let script: Script = parse(arguments)?;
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
}
