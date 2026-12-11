use super::super::{
    registry::LoadedExtension,
    service::StartServiceSpec,
    storage::{self, PrivateDbManager, ScratchStore},
};
use crate::{
    App, Error, Result,
    id::{BranchId, MessageId},
    store::branch,
};
use axum::{
    body::Body,
    http::{HeaderName, HeaderValue, Method, header},
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

pub(super) struct ExtHostContext {
    pub(super) app: App,
    pub(super) ext: LoadedExtension,
    pub(super) bid: Option<BranchId>,
    pub(super) scratch: Arc<ScratchStore>,
    pub(super) private_db: Arc<PrivateDbManager>,
    pub(super) delegation: crate::delegation::DelegationContext,
}

impl ExtHostContext {
    fn principal(&self) -> String {
        format!("ext:{}", self.ext.id)
    }

    fn require_perm(&self, perm: &str) -> Result<()> {
        if self.ext.has_perm(perm) {
            Ok(())
        } else {
            Err(Error::forbidden(format!(
                "extension {} lacks required permission '{perm}'",
                self.ext.id
            )))
        }
    }

    fn resolve_bid(&self, args: &Value) -> Result<BranchId> {
        if let Some(s) = args.get("branch_id").and_then(Value::as_str) {
            return s.parse().map_err(|_| Error::bad("invalid branch_id"));
        }
        self.bid
            .ok_or_else(|| Error::bad("branch_id is required outside a branch context"))
    }
}

fn req_str<'a>(args: &'a Value, field: &str, op: &str) -> Result<&'a str> {
    args.get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| Error::bad(format!("{op} requires {field}")))
}

fn opt_message_id(args: &Value, field: &str) -> Result<Option<MessageId>> {
    match args.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_str()
            .and_then(|s| s.parse().ok())
            .map(Some)
            .ok_or_else(|| Error::bad(format!("invalid {field}"))),
    }
}

pub(super) async fn dispatch_host_op(ctx: &ExtHostContext, op: &str, args: Value) -> Result<Value> {
    let auth = crate::delegation::current()?;
    let d = &auth.data_scopes;
    let allowed = match op {
        "kv.get" | "kv.list" => d.catalog_read,
        "kv.set" | "kv.delete" => d.catalog_write,
        "branch.readMessages" | "branch.readCustomMessages" | "branch.readHistory" => {
            d.sessions_read
        }
        "branch.writeCheckpoint" | "branch.writeCustom" | "branch.emitEvent" => d.sessions_write,
        _ => true,
    };
    if !allowed {
        return Err(Error::forbidden(
            "extension operation outside delegated data scope",
        ));
    }
    match op {
        "log" => {
            let level = args.get("level").and_then(Value::as_str).unwrap_or("info");
            let msg = args.get("message").and_then(Value::as_str).unwrap_or("");
            match level {
                "error" => tracing::error!(ext_id = %ctx.ext.id, "{msg}"),
                "warn" => tracing::warn!(ext_id = %ctx.ext.id, "{msg}"),
                "debug" => tracing::debug!(ext_id = %ctx.ext.id, "{msg}"),
                _ => tracing::info!(ext_id = %ctx.ext.id, "{msg}"),
            }
            Ok(Value::Null)
        }
        op if op.starts_with("scratch.") || op.starts_with("kv.") || op.starts_with("db.") => {
            dispatch_storage_op(ctx, op, args).await
        }
        op if op.starts_with("branch.") => dispatch_branch_op(ctx, op, args).await,
        "mygo.request" => dispatch_mygo_request(ctx, args).await,
        "http.request" => dispatch_ext_http_request(ctx, args).await,
        op if op.starts_with("service.") => dispatch_service_op(ctx, op, args).await,
        _ => Err(Error::bad(format!("unknown extension host op: {op}"))),
    }
}

#[inline(never)]
async fn dispatch_storage_op(ctx: &ExtHostContext, op: &str, args: Value) -> Result<Value> {
    match op {
        "scratch.get" => {
            let bid = ctx.resolve_bid(&args)?;
            let key = req_str(&args, "key", op)?;
            Ok(ctx
                .scratch
                .get(bid, &ctx.ext.id, key)
                .unwrap_or(Value::Null))
        }
        "scratch.set" => {
            let bid = ctx.resolve_bid(&args)?;
            let key = req_str(&args, "key", op)?.to_owned();
            let val = args.get("value").cloned().unwrap_or(Value::Null);
            ctx.scratch.set(bid, &ctx.ext.id, key, val)?;
            Ok(Value::Bool(true))
        }
        "scratch.delete" => {
            let bid = ctx.resolve_bid(&args)?;
            ctx.scratch
                .delete(bid, &ctx.ext.id, req_str(&args, "key", op)?);
            Ok(Value::Bool(true))
        }
        "kv.get" | "kv.set" | "kv.delete" | "kv.list" => {
            ctx.require_perm("storage.kv")?;
            let ext_id = ctx.ext.id.clone();
            match op {
                "kv.get" => {
                    let key = req_str(&args, "key", op)?.to_owned();
                    Ok(storage::kv_get(&ctx.app.db, ext_id, key)
                        .await?
                        .unwrap_or(Value::Null))
                }
                "kv.set" => {
                    let key = req_str(&args, "key", op)?.to_owned();
                    let val = args.get("value").cloned().unwrap_or(Value::Null);
                    storage::kv_set(&ctx.app.db, ext_id, key, val).await?;
                    Ok(Value::Bool(true))
                }
                "kv.delete" => {
                    let key = req_str(&args, "key", op)?.to_owned();
                    storage::kv_delete(&ctx.app.db, ext_id, key).await?;
                    Ok(Value::Bool(true))
                }
                _ => {
                    let prefix = args
                        .get("prefix")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    let pairs = storage::kv_list(&ctx.app.db, ext_id, prefix).await?;
                    Ok(Value::Array(
                        pairs
                            .into_iter()
                            .map(|(k, v)| json!({ "key": k, "value": v }))
                            .collect(),
                    ))
                }
            }
        }
        "db.exec" | "db.query" => {
            ctx.require_perm("storage.db")?;
            let sql = req_str(&args, "sql", op)?.to_owned();
            let params_json = args
                .get("params")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            if op == "db.exec" {
                ctx.private_db
                    .exec(ctx.ext.id.clone(), sql, params_json)
                    .await
            } else {
                Ok(Value::Array(
                    ctx.private_db
                        .query(ctx.ext.id.clone(), sql, params_json)
                        .await?,
                ))
            }
        }
        _ => Err(Error::bad(format!("unknown extension host op: {op}"))),
    }
}

#[inline(never)]
async fn dispatch_branch_op(ctx: &ExtHostContext, op: &str, args: Value) -> Result<Value> {
    let bid = ctx.resolve_bid(&args)?;
    match op {
        "branch.readMessages" | "branch.readCustomMessages" | "branch.readHistory" => {
            ctx.require_perm("branch.read_raw")?;
            let opts = crate::extensions::history::ReadOptions::parse(args)?;
            let history = op == "branch.readHistory";
            let source = (op == "branch.readCustomMessages").then(|| ctx.principal());
            if opts.latest
                && let Some(source) = source
            {
                return crate::extensions::history::latest_marker(&ctx.app, bid, opts, source)
                    .await;
            }
            ctx.app
                .db
                .call(move |s| {
                    if history {
                        crate::extensions::history::read_history(&s.conn, bid, opts)
                    } else {
                        crate::extensions::history::read_messages(
                            &s.conn,
                            bid,
                            opts,
                            source.as_deref(),
                        )
                    }
                })
                .await
        }
        "branch.writeCheckpoint" => {
            ctx.require_perm("branch.write_checkpoint")?;
            let summary = req_str(&args, "summary", "writeCheckpoint")?.to_owned();
            let parent = opt_message_id(&args, "head_message_id")?;
            let pinned = args.get("head_message_id").is_some();
            let keep = match args.get("keep_recent_turns") {
                None => 1,
                Some(v) => v
                    .as_u64()
                    .and_then(|n| usize::try_from(n).ok())
                    .ok_or_else(|| Error::bad("keep_recent_turns must be a nonnegative integer"))?,
            };
            ctx.app.db.write(move |tx| {
                let head = crate::graph::single_head(tx,bid)?;
                if pinned && parent != head { return Err(Error::conflict("branch head changed")); }
                let change = crate::graph::checkpoint(tx,bid,&summary,keep)?;
                Ok((change,branch(tx,bid)?))
            }, move |s,(change,updated)| {
                let view = s.bump_view_rev(bid);
                s.streams.publish_branch(bid,"branch.reset",json!({"view":view}));
                s.publish_global("graph.changed",json!({"branch_id":bid,"head_message_id":change.head_message_id,"kind":"checkpoint"}));
                s.publish_branch_updated(bid,updated);
                Ok(json!(change))
            }).await
        }
        "branch.writeCustom" => {
            ctx.require_perm("branch.write_custom")?;
            let custom_type = req_str(&args, "custom_type", "writeCustom")?;
            if custom_type.trim().is_empty() || custom_type.len() > 256 {
                return Err(Error::bad("invalid custom_type"));
            }
            let parent = opt_message_id(&args, "head_message_id")?;
            let pinned = args.get("head_message_id").is_some();
            let payload = json!({"source":ctx.principal(),"event_type":"ext_marker","notify":false,"content":[],
                "metadata":{"custom_type":custom_type,"data":args.get("data")}});
            if serde_json::to_vec(&payload)
                .map_err(|e| Error::bad(e.to_string()))?
                .len()
                > 64 * 1024
            {
                return Err(Error::bad("extension marker exceeds 64 KiB"));
            }
            ctx.app
                .db
                .write(
                    move |tx| {
                        let head = crate::graph::single_head(tx, bid)?;
                        if pinned && parent != head {
                            return Err(Error::conflict("branch head changed"));
                        }
                        crate::graph::append_marker(tx, bid, head, &payload)
                    },
                    move |s, id| {
                        s.item_saved(bid, id)?;
                        Ok(json!({"id":id}))
                    },
                )
                .await
        }
        "branch.emitEvent" => {
            ctx.require_perm("branch.emit_event")?;
            let source = args
                .get("source")
                .and_then(Value::as_str)
                .unwrap_or(&ctx.ext.id)
                .to_owned();
            let event_type = args
                .get("event_type")
                .and_then(Value::as_str)
                .unwrap_or("event")
                .to_owned();
            let group_key = args
                .get("group_key")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let metadata = args.get("metadata").cloned().unwrap_or_else(|| json!({}));
            let wake = args.get("wake").and_then(Value::as_bool).unwrap_or(true);
            let idempotency_key = args
                .get("idempotency_key")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let content = match args.get("content") {
                Some(Value::String(s)) => json!([{ "type": "text", "text": s }]),
                Some(Value::Array(arr)) => Value::Array(arr.clone()),
                _ => json!([{ "type": "text", "text": "" }]),
            };
            let input = crate::store::ExternalEventInput {
                source,
                event_type,
                group_key,
                notify: true,
                metadata: Some(metadata),
                content,
                idempotency_key,
            };
            let principal = ctx.principal();
            let app_for_wake = ctx.app.clone();
            let id = ctx
                .app
                .db
                .write(
                    move |tx| crate::store::insert_external_event_as(tx, bid, input, &principal),
                    move |s, outcome| {
                        let id = match outcome {
                            crate::store::Enqueued::Created(id) => {
                                let ticket = crate::id::HistoryId::Inbox(id);
                                s.item_saved(bid, ticket)?;
                                if wake {
                                    s.wake_waiters(bid);
                                    s.register_wake(
                                        &app_for_wake,
                                        bid,
                                        ticket,
                                        crate::store::WakeSource::Inbox,
                                    );
                                }
                                id
                            }
                            crate::store::Enqueued::Existing(id) => id,
                        };
                        Ok(id)
                    },
                )
                .await?;
            Ok(json!({ "id": id }))
        }
        _ => Err(Error::bad(format!("unknown extension host op: {op}"))),
    }
}

#[inline(never)]
async fn dispatch_ext_http_request(ctx: &ExtHostContext, args: Value) -> Result<Value> {
    ctx.require_perm("http.outbound")?;
    let url = req_str(&args, "url", "http.request")?;
    let method_str = args
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or("GET")
        .to_ascii_uppercase();
    let method: reqwest::Method = method_str
        .parse()
        .map_err(|_| Error::bad(format!("invalid HTTP method: {method_str}")))?;
    let timeout_ms = args
        .get("timeout_ms")
        .and_then(Value::as_u64)
        .unwrap_or(15_000)
        .clamp(500, 30_000);

    let mut req =
        crate::outbound::public_request(method, url)?.timeout(Duration::from_millis(timeout_ms));
    if let Some(headers) = args.get("headers").and_then(Value::as_object) {
        for (k, v) in headers {
            if k.eq_ignore_ascii_case("host") {
                return Err(Error::bad("outbound Host header is reserved"));
            }
            if let Some(sv) = v.as_str() {
                req = req.header(k.as_str(), sv);
            }
        }
    }
    if let Some(body) = args.get("body")
        && !body.is_null()
    {
        if let Some(s) = body.as_str() {
            req = req.body(s.to_owned());
        } else {
            let encoded = serde_json::to_string(body)
                .map_err(|e| Error::bad(format!("serialize http body failed: {e}")))?;
            req = req.header("content-type", "application/json").body(encoded);
        }
    }
    crate::delegation::current()?.require_cap(crate::cluster::gov::CapPrimitive::Http)?;
    let mut resp = req
        .send()
        .await
        .map_err(|e| Error::bad(format!("http.request failed: {e}")))?;
    let status = resp.status().as_u16();
    let ok = resp.status().is_success();
    if resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.split(';').next())
        .is_some_and(|t| t.trim().eq_ignore_ascii_case("text/event-stream"))
    {
        return Err(Error::bad(
            "extension requests cannot consume text/event-stream",
        ));
    }
    const LIMIT: usize = 2 * 1024 * 1024;
    if resp.content_length().is_some_and(|len| len > LIMIT as u64) {
        return Err(Error::bad("http.request response exceeds 2 MiB"));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| Error::bad(format!("http.request body read failed: {e}")))?
    {
        if chunk.len() > LIMIT - bytes.len() {
            return Err(Error::bad("http.request response exceeds 2 MiB"));
        }
        bytes.extend_from_slice(&chunk);
    }
    let text = String::from_utf8_lossy(&bytes).into_owned();
    let parsed_json = serde_json::from_str::<Value>(&text).ok();
    Ok(json!({
        "status": status,
        "ok": ok,
        "text": text,
        "json": parsed_json,
    }))
}

#[inline(never)]
async fn dispatch_mygo_request(ctx: &ExtHostContext, args: Value) -> Result<Value> {
    ctx.require_perm("mygo.api")?;
    let path = req_str(&args, "path", "mygo.request")?;
    crate::delegation::current()?.require_cap(crate::cluster::gov::CapPrimitive::MygoApi)?;
    let method_str = args
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or("GET")
        .to_ascii_uppercase();
    let method: Method = method_str
        .parse()
        .map_err(|_| Error::bad(format!("invalid HTTP method: {method_str}")))?;
    let mut builder = crate::native_ops::internal_request(
        path,
        method,
        crate::principal::MediaPrincipal(ctx.principal()),
    )?;
    if let Some(hdrs) = args.get("headers").and_then(Value::as_object) {
        for (k, v) in hdrs {
            if let (Ok(hn), Some(vs)) = (HeaderName::from_bytes(k.as_bytes()), v.as_str())
                && let Ok(hv) = HeaderValue::from_str(vs)
            {
                builder = builder.header(hn, hv);
            }
        }
    }
    let body_bytes = match args.get("body") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::String(s)) => s.as_bytes().to_vec(),
        Some(other) => {
            if !builder
                .headers_ref()
                .is_some_and(|h| h.contains_key(header::CONTENT_TYPE))
            {
                builder = builder.header(header::CONTENT_TYPE, "application/json");
            }
            serde_json::to_vec(other)
                .map_err(|e| Error::bad(format!("serialize request body failed: {e}")))?
        }
    };
    let req = builder
        .body(Body::from(body_bytes))
        .map_err(|e| Error::bad(format!("invalid internal request: {e}")))?;
    let resp = crate::native_ops::dispatch_internal(&ctx.app, req).await?;
    if resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.split(';').next())
        .is_some_and(|t| t.trim().eq_ignore_ascii_case("text/event-stream"))
    {
        return Err(Error::bad(
            "extension requests cannot consume text/event-stream",
        ));
    }
    let status = resp.status().as_u16();
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .map_err(|e| Error::internal(format!("read internal response failed: {e}")))?;
    let text = String::from_utf8_lossy(&bytes).into_owned();
    let body_val = serde_json::from_str::<Value>(&text).unwrap_or(Value::String(text));
    Ok(json!({ "status": status, "ok": (200..300).contains(&status), "body": body_val }))
}

#[inline(never)]
async fn dispatch_service_op(ctx: &ExtHostContext, op: &str, args: Value) -> Result<Value> {
    ctx.require_perm("proc.service")?;
    crate::delegation::current()?.require_cap(crate::cluster::gov::CapPrimitive::Proc)?;
    let services = &ctx.app.extensions.services;
    match op {
        "service.start" => {
            let name = req_str(&args, "name", op)?.to_owned();
            let spec: StartServiceSpec =
                serde_json::from_value(args.get("spec").cloned().unwrap_or_else(|| json!({})))
                    .map_err(|e| Error::bad(format!("invalid service spec: {e}")))?;
            services.start(&ctx.app, &ctx.ext, name, spec).await
        }
        "service.stop" => {
            let stopped = services.stop(&ctx.ext.id, req_str(&args, "name", op)?);
            Ok(json!({ "stopped": stopped }))
        }
        "service.status" => {
            if let Some(name) = args.get("name").and_then(Value::as_str) {
                Ok(serde_json::to_value(services.status(&ctx.ext.id, name)).unwrap_or(Value::Null))
            } else {
                Ok(serde_json::to_value(services.list(Some(&ctx.ext.id)))
                    .unwrap_or_else(|_| json!([])))
            }
        }
        "service.send" => {
            let payload = args.get("payload").cloned().unwrap_or(Value::Null);
            services
                .send(&ctx.ext.id, req_str(&args, "name", op)?, payload)
                .await?;
            Ok(json!({ "sent": true }))
        }
        _ => Err(Error::bad(format!("unknown extension host op: {op}"))),
    }
}
