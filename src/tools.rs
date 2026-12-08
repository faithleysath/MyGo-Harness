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

const CODEMODE_DESCRIPTION: &str = concat!(
    "Execute JavaScript as an async function body in a fresh QuickJS runtime (top-level await and return work). ",
    "Runs up to 90s in the foreground and then automatically detaches to the background without losing work.\n\n",
    "Runtime:\n",
    "- 96 MiB RAM, 256 KiB stack; no fetch, Buffer or setTimeout; use built-in APIs, URL, URLSearchParams, atob, btoa, TextEncoder, TextDecoder, Date, console and await sleep(ms).\n",
    "- At most 16 concurrent host calls or open streams per task (32 I/O slots globally); use a node's proc.exec for heavy CPU or memory work.\n",
    "- Native file and HTTP APIs work on nodes without shell utilities.\n\n",
    "Distributed VFS, Skills & Live Canvas Nodes (global — no node handle needed; cluster-synced in SQLite):\n",
    "- vfs: await vfs.readText(path) / vfs.read(path,{encoding?}) / vfs.write(path,textOrUint8Array,{mimeType?}) / vfs.list(dir?,{recursive?}) / vfs.glob(pattern) / vfs.stat(path) / vfs.mkdir(path) / vfs.remove(path,{recursive?}) / vfs.copy(from,to) / vfs.move(from,to). Paths start with '/' (/skills/<name>/, /artifacts/<node_id>/, /files/).\n",
    "- skills: await skills.list() returns global skills under /skills/; await skills.read(name,file?) reads SKILL.md (or a companion file) and tracks revisions.\n",
    "- nodes: await nodes.kinds(), nodes.list({kind?,query?}), nodes.get(id) (latest node + comments + snapshots + files), nodes.create({kind,title,data?,files?,x?,y?,w?,h?}), nodes.update(id,{title?,data?,x?,y?,w?,h?}), nodes.remove(id), nodes.snapshot(id,label?), nodes.restoreSnapshot(id,snapshotId), nodes.fork(id,{title?,copyComments?}), nodes.comments(id,{status?}), nodes.addComment(id,{body,anchor?}), nodes.resolveComment(commentId,reply?), nodes.refresh(id), nodes.action(id,action,args?).\n\n",
    "Cluster (cluster):\n",
    "- There are no bare global fs, http, proc, mcp, mygo, or ext APIs; every host capability is accessed via a node handle.\n",
    "- await cluster.nodes() returns [{id,name,description,os,arch,online,role,exec_run,capabilities}] sorted by (name, id) (e.g. os: 'macos'|'linux'|'windows', arch: 'aarch64'|'x86_64'; capabilities lists the remote primitives this node may call on that target).\n",
    "- const n = cluster.node(target) creates a handle for a node by exact id or unique name, exposing n.fs, n.http, n.proc, n.mcp, n.mygo, and n.ext.\n",
    "- Node resolution/ACL/transport errors set error.code: ENODENOTFOUND (unknown target), ENODEAMBIGUOUS (duplicate name; pass id), EACCES (denied by cluster ACL or target local ceiling), ENODEUNREACH (node offline or disconnected mid-call).\n\n",
    "Files (n.fs):\n",
    "- Relative and ~/ paths resolve from the target node's service user home directory; await n.fs.realpath(path) resolves a canonical path.\n",
    "- n.fs.read/write handle regular files only: await n.fs.read(path) for bytes, 'utf8' or {encoding:'utf8'} for text, {offset,length} for a buffered byte slice (up to 8 MiB), or {stream:true} for an async iterable of Uint8Array chunks.\n",
    "- await n.fs.write(path,textOrBytesOrStream,{append}) returns bytes written. Streams work across nodes: await b.fs.write(dst,await a.fs.read(src,{stream:true})).\n",
    "- for await (const {name,type} of n.fs.readDir(path?)) iterates a directory (defaults to '.'). await n.fs.stat(path,{followSymlinks}) returns {type,size,mtimeMs}; types are file, directory, symlink or other.\n",
    "- await n.fs.mkdir(path,{recursive}), n.fs.rename(from,to), n.fs.remove(path,{recursive}). File errors have a code such as ENOENT, EACCES or EXDEV.\n\n",
    "HTTP (n.http):\n",
    "- await n.http.request(urlOrOpts,opts?) accepts (url,opts?) or ({url,method,headers,body,timeoutMs,stream,followRedirects}) (url may be string or URL; string header values; text/Uint8Array/stream/JSON-object body; followRedirects defaults to false and strips auth/cookie headers across origins) and returns {status,ok,headers,body,text(),json()}.\n",
    "- Buffered responses (up to 8 MiB) put Uint8Array in res.body and provide synchronous res.text()/res.json(); res.headers is a lowercase object with case-insensitive res.headers.get(name). stream:true returns headers early with a single-use async byte iterable in res.body.\n",
    "- Use for await on streams; break closes them, or call await res.body.return() to discard an unread response.\n",
    "- Use new TextDecoder().decode(chunk,{stream:true}) with the same decoder for each chunk, then decoder.decode() to flush.\n",
    "- HTTP 4xx/5xx responses return normally without throwing; network, timeout, redirect, size, and argument failures throw Error with error.code (EDNS, ETIMEDOUT, ECONNREFUSED, ECONNRESET, ENETUNREACH, ETLS, EREDIRECT, EMSGSIZE, EHTTP, EINVAL) and a stage/cause summary.\n\n",
    "Processes (n.proc):\n",
    "- await n.proc.exec(program,args,{cwd,env,stdin,timeoutMs,vfsMount}) runs an executable directly on node n (cwd defaults to home and expands ~/; pass vfsMount: '/artifacts/...' or {vfsPath,syncBack?:true} to check out a VFS subtree into a temp working dir and sync diffs back automatically; no shell; text/Uint8Array stdin; on Windows nodes .bat/.cmd require cmd.exe), kills its process group on exit, and returns {exit_code,signal,timed_out,stdout,stderr,truncated,vfs_sync?} (1 MiB head+tail cap per stream; on timeout, kills the process group and returns timed_out: true with captured output).\n\n",
    "MCP (n.mcp):\n",
    "- await n.mcp.servers() lists enabled MCP servers on node n (both cluster-shared and node-local) as [{id,name,description,shared}]. await n.mcp.tools(server,queryOrOpts?) returns {tools,nextCursor} with names, descriptions, inputSchema, optional outputSchema, and observedOutput ({source,type} learned from prior calls when outputSchema is omitted); pass a query string or {query,cursor,compact:true} (compact renders input/output as concise TypeScript types).\n",
    "- await n.mcp.call(server,tool,args) calls by exact server name/id and tool name with an object on node n (branch-isolated) and returns {content,structuredContent?,isError}. Check isError for tool failures; mid-call disconnect fails without replaying.\n",
    "- n.mcp.resources(server,{cursor?}), n.mcp.resourceTemplates(server,{cursor?}) and n.mcp.prompts(server,{cursor?}) return one page under resources, resourceTemplates or prompts plus nextCursor.\n",
    "- await n.mcp.readResource(server,uri) returns {contents:[{uri,mimeType?,content}]}. Expand a template's uriTemplate into a concrete URI first.\n",
    "- await n.mcp.getPrompt(server,name,args?) accepts string argument values and returns {description?,messages:[{role,content}]}.\n",
    "- MCP text and image/audio/video blocks are ready to return or emit. Binary data is Uint8Array. Other resource types give {type:'blob',mime_type,data} for script use. Save up to 8 MiB with n.fs.write(path,block.data); larger blobs can stream via await n.fs.write(path,(async function*(){yield block.data})()).\n",
    "- A resource_link has a uri to read explicitly; an embedded resource has resource.content. Return just the blocks or JSON fields you select. Example: return (await n.mcp.getPrompt(server,name)).messages[0].content.\n\n",
    "Extensions (n.ext):\n",
    "- await n.ext.list() lists enabled trusted extensions with codemode tools on node n; await n.ext.describe(id) returns metadata, permissions, exported methods, and config schema.\n",
    "- await n.ext.<id>.<method>(...args) invokes an extension tool on node n (underscores map to hyphens, e.g. n.ext.my_ext.run()). Remote calls respect cluster 'ext' ACL and target node trust/ceiling.\n\n",
    "Branch, Tasks & MyGo (branch, task, n.mygo):\n",
    "- branch.id identifies this branch; await branch.emit(textOrBlocks) queues a separate event in this branch (rate-limited: burst 8, 1/s refill, max 128 queued messages per branch; nonempty; max 256 KiB text).\n",
    "- task.id identifies this task; await task.detach(value?) detaches the current task to the background early and immediately delivers optional value (max 256 KiB text) to this turn while the script keeps running (use for persistent listeners/services once ready, or immediate background work; keep services running in the foreground of the detached script rather than detaching with '&').\n",
    "- await task.list() returns active tasks in this branch; await task.status(id) returns a live snapshot (console, running_commands, running_mcp_calls, js_memory, io_slots_used/limit, host_calls; unchanged checks collapse repeat text) or final summary (100ms throttle).\n",
    "- await task.kill(id) stops an active task and its managed commands (returns final status if reaped within 3s, else 'stopping'). await task.renew(id, durationSeconds) replaces another live task's remaining lease (1..=86400; initial lease is 2h; cannot renew self).\n",
    "- await n.mygo.request(pathOrOpts,opts?) calls node n's full MyGo HTTP API (no host or token needed; same options/response shape as n.http.request; stream:true is required for SSE endpoints). Read /openapi.json via n.mygo.request('/openapi.json') for all routes and schemas.\n\n",
    "Output:\n",
    "- Return text, JSON-serializable values, or content blocks (256 KiB text budget: foreground returns status 'output_too_large' with a 4 KiB head+tail preview even though the script succeeded, so filter/slice in JS; background truncates head+tail; 52 MiB media budget). Console output (latest 256 KiB) accompanies the result.\n",
    "- Blocks: {type:'text',text} (nonempty), {type:'image'|'audio'|'video',attachment_id}, or {type:'image'|'audio'|'video',mime_type,data:Uint8Array} (up to 50 MiB, when supported by the branch model)."
);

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
    "Same runtime as codemode (cluster.nodes/node, task.list/status, branch.id, URL, URLSearchParams, atob, btoa, sleep; no branch.emit, task.detach, task.kill, or task.renew; task.id is null). ",
    "Not a periodic callback: returning any value (including null/undefined) or reaching the end wakes immediately with reason 'trigger', return value, and console output—write your own loop to poll a custom condition. ",
    "Keep side-effect-free (never recovered or replayed if interrupted). ",
    "Example: while (true) { const s = await task.status('cm_01h455vb4pex5vsknk084sn02q'); if (s.running_commands?.some(c => /ERR/.test(c.stderr))) return s; await sleep(500); }"
);

pub fn definitions() -> Value {
    json!([
        definition(
            "codemode",
            CODEMODE_DESCRIPTION,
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
            CODEMODE_DESCRIPTION,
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
