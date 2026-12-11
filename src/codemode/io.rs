use super::{Host, HostError, Reply};
use crate::native_ops::{CapPrimitive, CapabilityContext, live::McpGuard};
use crate::{
    cluster::identity::ResolvedNode,
    native_ops::{self, string},
};
use serde_json::Value;
use std::time::Duration;
pub async fn execute(
    host: &Host,
    op: &str,
    mut args: Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    if !args.is_object() {
        return Err(format!("{op} expects an options object").into());
    }
    if host.trigger {
        let allowed = match op {
            "http.request" | "mygo.request" => native_ops::is_read_method(op, &args)?,
            "vfs.read" | "vfs.stat" | "vfs.list" | "vfs.glob" | "vfs.render" | "vfs.snapshots"
            | "fs.read" | "fs.stat" | "fs.realpath" | "fs.readDir" | "task.list"
            | "task.status" | "mcp.servers" | "cluster.nodes" | "stream.next" | "sleep" => true,
            _ => false,
        };
        if !allowed {
            return Err(HostError::coded(
                "EACCES",
                format!("{op} is unavailable in read-only trigger_code"),
            ));
        }
    }
    match op {
        "cluster.nodes" => {
            if host.cap.cancel.is_cancelled() {
                return Err("cancelled".into());
            }
            let cluster = host.cap.app.cluster.clone();
            let nodes = host
                .cap
                .app
                .db
                .call(move |s| crate::cluster::identity::list_cluster_nodes(&s.conn, &cluster))
                .await
                .map_err(|e| HostError::from(e.to_string()))?;
            return Ok(Reply::value(Value::Array(nodes)));
        }
        "task.list" | "task.status" | "task.kill" | "task.renew" | "upload.open"
        | "stream.next" | "stream.write" | "stream.finish" | "sleep" => {
            return execute_orchestration(host, op, &args, data).await;
        }
        _ if op.starts_with("vfs.") => {
            return super::vfs_ops::execute(host, op, args, data).await;
        }
        _ => {}
    }

    let Some(cap) = native_ops::CapPrimitive::from_method(op) else {
        return Err(format!("unknown host operation {op}").into());
    };
    if host.cap.cancel.is_cancelled() {
        return Err("cancelled".into());
    }

    let target = {
        let obj = args.as_object_mut().unwrap();
        match obj.remove("node").and_then(|v| match v {
            Value::String(s) => Some(s),
            _ => None,
        }) {
            Some(s) if !s.trim().is_empty() && !s.contains('\0') => s,
            _ => {
                return Err(HostError::coded(
                    "EINVAL",
                    format!("{op} requires a nonempty string 'node' target"),
                ));
            }
        }
    };

    let resolved = host
        .cap
        .app
        .db
        .call(move |s| {
            Ok(crate::cluster::identity::resolve_node_target(
                &s.conn, &target,
            ))
        })
        .await
        .map_err(|e| HostError::from(e.to_string()))?
        .map_err(|(code, msg)| HostError::coded(code, msg))?;

    match resolved {
        ResolvedNode::Local { name, .. } => {
            dispatch_local(&host.cap, &name, cap, op, args, data).await
        }
        ResolvedNode::Remote(peer) => {
            let ctx = crate::delegation::current().map_err(|e| HostError::coded("EACCES", e.1))?;
            if ctx.is_remote() {
                return Err(HostError::coded(
                    "EACCES",
                    "multi-hop capability access denied",
                ));
            }
            crate::cluster::cap::execute_remote(&host.cap, peer, op, args, data).await
        }
    }
}

async fn execute_orchestration(
    host: &Host,
    op: &str,
    args: &Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cap.cancel.cancelled() => Err("cancelled".into()),
        result = async {
            match op {
                "task.list" | "task.status" => {
                    let id = match op {
                        "task.status" => Some(crate::id::MessageId::from_task_id(string(args, "id")?)?),
                        _ => None,
                    };
                    let mut last = host.last_task_query.lock().await;
                    if let Some(at) = *last {
                        tokio::time::sleep_until(at + Duration::from_millis(100)).await;
                    }
                    *last = Some(tokio::time::Instant::now());
                    drop(last);
                    match id {
                        Some(id) => super::status_from_host(host, id).await.map(Reply::value),
                        None => {
                            let bid = host.cap.bid;
                            host.cap.app
                                .db
                                .call(move |s| Ok(super::task_list(s, bid)))
                                .await
                                .map(Reply::value)
                                .map_err(|e| HostError::from(e.to_string()))
                        }
                    }
                }
                "task.kill" => {
                    let id = crate::id::MessageId::from_task_id(string(args, "id")?)?;
                    super::kill_from_host(host, id).await.map(Reply::value)
                }
                "task.renew" => {
                    let id = crate::id::MessageId::from_task_id(string(args, "id")?)?;
                    let raw = args
                        .get("durationSeconds")
                        .and_then(Value::as_u64)
                        .ok_or("durationSeconds must be an integer between 1 and 86400")?;
                    let seconds = u32::try_from(raw)
                        .ok()
                        .filter(|s| (1..=86400).contains(s))
                        .ok_or("durationSeconds must be between 1 and 86400")?;
                    super::renew_from_host(host, id, seconds)
                        .await
                        .map(Reply::value)
                }
                "upload.open" | "stream.next" | "stream.write" | "stream.finish" => {
                    host.cap.streams.execute(op, &args["id"], data).await
                }
                "sleep" => {
                    let ms = args["ms"].as_u64().ok_or("ms must be a nonnegative integer")?;
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                    Ok(Reply::value(Value::Null))
                }
                _ => Err(format!("unknown host operation {op}").into()),
            }
        } => result,
    }
}

pub(crate) async fn execute_local_ext_cancellable(
    host: &CapabilityContext,
    op: &str,
    args: &Value,
) -> Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        res = crate::extensions::execute_ext_op(&host.app, Some(host.bid), op, args) => res,
    }
}

pub(crate) async fn execute_local_mcp_cancellable(
    host: &CapabilityContext,
    node_name: &str,
    op: &str,
    args: Value,
) -> Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cancel.cancelled() => Err("cancelled".into()),
        result = async {
            let call = McpGuard::start(&host.live, node_name, op, &args);
            crate::mcp::execute(&host.app, host.bid, host.origin, op, args, |phase| {
                call.set_phase(phase);
            })
            .await
            .map_err(Into::into)
        } => result,
    }
}

async fn dispatch_local(
    host: &CapabilityContext,
    node_name: &str,
    cap: CapPrimitive,
    op: &str,
    args: Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    if cap == CapPrimitive::Proc && !cfg!(any(unix, windows)) {
        return Err(HostError::coded(
            "ENOTSUP",
            format!("native capability {op} is not supported on this platform"),
        ));
    }
    let ctx = crate::delegation::current().map_err(|e| HostError::coded("EACCES", e.1))?;
    ctx.require_cap(cap)
        .map_err(|e| HostError::coded("EACCES", e.1))?;
    if cap == CapPrimitive::Proc {
        crate::delegation::require_proc_spawn(&host.app)
            .await
            .map_err(|e| HostError::coded("EACCES", e.1))?;
    }
    match cap {
        CapPrimitive::Proc => native_ops::execute_local_proc(host, node_name, args, data).await,
        CapPrimitive::Fs => native_ops::execute_local_fs_cancellable(host, op, &args, data).await,
        CapPrimitive::Mcp => execute_local_mcp_cancellable(host, node_name, op, args).await,
        CapPrimitive::Http | CapPrimitive::MygoApi => {
            native_ops::execute_local_request_cancellable(host, op, &args, data).await
        }
        CapPrimitive::Ext => execute_local_ext_cancellable(host, op, &args).await,
    }
}
