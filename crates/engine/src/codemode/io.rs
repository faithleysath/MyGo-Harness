use super::Host;
use crate::native_ops::{self, CapabilityContext};
use mygo_host::{http::is_read_method, live::McpGuard, string};
use mygo_state::cluster::identity::ResolvedNode;
use mygo_tools::{CapPrimitive, HostError, Reply};
use mygo_trust::identity::RemoteTarget;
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
    if host.is_trigger() {
        let allowed = match op {
            "http.request" | "mygo.request" => is_read_method(op, &args)?,
            "fs.read" | "fs.stat" | "fs.realpath" | "fs.readDir" | "task.list" | "task.status"
            | "mcp.servers" | "cluster.nodes" | "stream.next" | "sleep" => true,
            _ => mygo_tools::is_vfs_read(op),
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
            let nodes = host
                .services
                .nodes
                .list_nodes()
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

    let Some(cap) = CapPrimitive::from_method(op) else {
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

    let repository;
    let listed =
        if target != host.services.local.node_id && mygo_trust::crypto::is_valid_node_id(&target) {
            host.services
                .db
                .cluster_workers()
                .await
                .map_err(|e| HostError::from(e.to_string()))?
        } else {
            Some(Vec::new())
        };
    let workers = listed.as_ref().unwrap_or(&host.services.local.workers);
    let peer = if let Some(worker) = workers.iter().find(|w| w.node_id == target) {
        RemoteTarget::Worker(worker)
    } else {
        match host
            .services
            .db
            .resolve_node(target)
            .await
            .map_err(|e| HostError::from(e.to_string()))?
            .map_err(|(code, msg)| HostError::coded(code, msg))?
        {
            ResolvedNode::Local { name, .. } => {
                return dispatch_local(&host.services, &host.cap, &name, cap, op, args, data).await;
            }
            ResolvedNode::Remote(p) => {
                repository = p;
                RemoteTarget::Repository(&repository)
            }
        }
    };
    let ctx = host
        .services
        .checked_current()
        .await
        .map_err(|e| HostError::coded("EACCES", e.1))?;
    if ctx.is_remote() {
        return Err(HostError::coded(
            "EACCES",
            "multi-hop capability access denied",
        ));
    }
    host.services
        .nodes
        .execute_remote(&host.cap, peer, op, args, data)
        .await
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
                        "task.status" => Some(mygo_types::id::MessageId::from_task_id(string(args, "id")?)?),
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
                            host.services.db
                                .list_live_tasks(bid)
                                .await
                                .map(Reply::value)
                                .map_err(|e| HostError::from(e.to_string()))
                        }
                    }
                }
                "task.kill" => {
                    let id = mygo_types::id::MessageId::from_task_id(string(args, "id")?)?;
                    super::kill_from_host(host, id).await.map(Reply::value)
                }
                "task.renew" => {
                    let id = mygo_types::id::MessageId::from_task_id(string(args, "id")?)?;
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

async fn dispatch_local(
    services: &crate::Capabilities,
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
    services
        .checked_current()
        .await
        .map_err(|e| HostError::coded("EACCES", e.1))?;
    if cap == CapPrimitive::Proc {
        services
            .require_proc_spawn()
            .await
            .map_err(|e| HostError::coded("EACCES", e.1))?;
    }
    match cap {
        CapPrimitive::Proc => {
            native_ops::execute_local_proc(services, host, node_name, args, data).await
        }
        CapPrimitive::Fs => {
            native_ops::execute_local_fs_cancellable(services, host, op, &args, data).await
        }
        CapPrimitive::Mcp => {
            let call = McpGuard::start(&host.live, node_name, op, &args);
            services
                .execute_mcp(host.bid, host.origin, op, args, &host.cancel, &|phase| {
                    call.set_phase(phase)
                })
                .await
        }
        CapPrimitive::Http | CapPrimitive::MygoApi => {
            native_ops::execute_local_request_cancellable(services, host, op, &args, data).await
        }
    }
}
