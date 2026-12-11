use super::super::{Blocks, Reply};
use super::blocks::blocks;
use super::web_api::{encode_into, input_bytes, install_web_apis, own_property, wtf8_to_utf8};
use super::{
    Callback, Completed, IO_BYTES, IO_SLOTS, METADATA_BYTES, Resolvers, Scope,
    exempt_from_io_slots, load_factory,
};
use crate::js_runtime::string_bytes;
use rquickjs::{
    Ctx, Error, Exception, Function, Object, Result as JsResult, String as JsString, TypedArray,
    Value, qjs,
};
use std::{rc::Rc, sync::Arc};

pub(super) fn settle<'js>(ctx: &Ctx<'js>, resolvers: &Resolvers, done: Completed) -> JsResult<()> {
    let (id, (reply, _permit)) = match done {
        Ok(done) => done,
        Err(e) => (e.id(), (Err(format!("host task failed: {e}").into()), None)),
    };
    let (yes, no, text_delivery) = resolvers
        .borrow_mut()
        .remove(&id)
        .ok_or_else(|| Exception::throw_message(ctx, "unknown host completion"))?;
    let value = match reply {
        Ok(reply) => reply_value(ctx, reply, text_delivery),
        Err(e) => {
            let error = Exception::from_message(ctx.clone(), e.message())?;
            if let Some(code) = e.code() {
                error.set("code", code)?;
            }
            Err(ctx.throw(error.into_value()))
        }
    };
    match value {
        Ok(value) => yes.restore(ctx)?.call((value,)),
        Err(Error::Exception) => no.restore(ctx)?.call((ctx.catch(),)),
        Err(e) => no
            .restore(ctx)?
            .call((Exception::from_message(ctx.clone(), &e.to_string())?,)),
    }
}

fn json_value<'js>(ctx: &Ctx<'js>, json: &serde_json::Value, depth: u8) -> JsResult<Value<'js>> {
    use serde_json::Value as Json;
    Ok(match json {
        Json::Null => Value::new_null(ctx.clone()),
        Json::Bool(b) => Value::new_bool(ctx.clone(), *b),
        Json::String(s) => JsString::from_str(ctx.clone(), s)?.into_value(),
        Json::Number(n) if n.is_f64() => Value::new_float(ctx.clone(), n.as_f64().unwrap()),
        Json::Number(n) if let Some(i) = n.as_i64().and_then(|i| i32::try_from(i).ok()) => {
            Value::new_int(ctx.clone(), i)
        }
        Json::Object(map) if depth < 2 && map.len() <= 16 => {
            let obj = Object::new(ctx.clone())?;
            for (key, value) in map {
                own_property(&obj, key, json_value(ctx, value, depth + 1)?)?;
            }
            obj.into_value()
        }
        _ => ctx.json_parse(json.to_string())?,
    })
}

fn reply_value<'js>(
    ctx: &Ctx<'js>,
    reply: Reply,
    text_delivery: Option<Callback>,
) -> JsResult<Value<'js>> {
    if let Some(check) = text_delivery
        && reply.value.is_null()
        && let Some(data) = &reply.data
        && data.len() <= IO_BYTES
        && check.restore(ctx)?.call::<_, bool>(())?
    {
        // Charge the same transient view and backing store as a binary reply.
        // The bytes stay on the host: only the decoded string is delivered.
        let mut len = Value::new_int(ctx.clone(), data.len() as i32).as_raw();
        // SAFETY: one immediate integer argument creates a VM-allocated Uint8Array.
        let _charge = unsafe {
            let v = qjs::JS_NewTypedArray(
                ctx.as_raw().as_ptr(),
                1,
                &mut len,
                qjs::JSTypedArrayEnum_JS_TYPED_ARRAY_UINT8,
            );
            if qjs::JS_IsException(v) {
                return Err(Error::Exception);
            }
            Value::from_raw(ctx.clone(), v)
        };
        return Ok(JsString::from_str(ctx.clone(), &String::from_utf8_lossy(data))?.into_value());
    }
    let value = json_value(ctx, &reply.value, 0)?;
    let Some(data) = reply.data else {
        return Ok(value);
    };
    let bytes = TypedArray::<u8>::new_copy(ctx.clone(), &data)?;
    if let Some(object) = value.as_object() {
        object.set("body", bytes)?;
        Ok(value)
    } else {
        Ok(bytes.into_value())
    }
}

pub(super) fn install<'js>(
    ctx: &Ctx<'js>,
    scope: &Rc<Scope>,
    resolvers: &Rc<Resolvers>,
) -> JsResult<()> {
    let io = {
        let scope = scope.clone();
        let resolvers = Rc::downgrade(resolvers);
        Function::new(
            ctx.clone(),
            move |ctx: Ctx<'js>,
                  op: String,
                  meta: JsString<'js>,
                  data: Value<'js>,
                  text_delivery: Option<Function<'js>>| {
                scope.admit(&ctx)?;
                let permit = if exempt_from_io_slots(&op) {
                    None
                } else {
                    Some(IO_SLOTS.try_acquire().map_err(|_| {
                        Exception::throw_message(&ctx, "backpressure: global I/O limit reached")
                    })?)
                };
                let counts_io_slot = permit.is_some();
                let meta = meta.to_cstring()?;
                if meta.len() > METADATA_BYTES {
                    return Err(Exception::throw_range(
                        &ctx,
                        "host arguments exceed 256 KiB",
                    ));
                }
                let args = serde_json::from_slice(string_bytes(&meta))
                    .map_err(|e| Exception::throw_type(&ctx, &e.to_string()))?;
                let data = input_bytes(&ctx, data)?;
                let in_bytes = data.as_ref().map_or(0u64, |b| b.len() as u64);
                let host = scope.host.clone();
                scope.dispatch(&ctx, &resolvers, permit, text_delivery, async move {
                    struct IoSlotGuard {
                        live: Arc<std::sync::Mutex<crate::codemode::live::LiveState>>,
                        counted: bool,
                    }
                    impl Drop for IoSlotGuard {
                        fn drop(&mut self) {
                            if self.counted {
                                let mut live = self.live.lock().unwrap();
                                live.io_slots_used = live.io_slots_used.saturating_sub(1);
                            }
                        }
                    }
                    {
                        let mut live = host.cap.live.lock().unwrap();
                        if counts_io_slot {
                            live.io_slots_used = live.io_slots_used.saturating_add(1);
                        }
                        live.record_host_call(&op, in_bytes);
                    }
                    let _guard = IoSlotGuard {
                        live: host.cap.live.clone(),
                        counted: counts_io_slot,
                    };
                    let res = host.io(op, args, data).await;
                    if let Ok(ref reply) = res
                        && let Some(ref out_bytes) = reply.data
                    {
                        let mut live = host.cap.live.lock().unwrap();
                        live.host_calls.io_bytes = live
                            .host_calls
                            .io_bytes
                            .saturating_add(out_bytes.len() as u64);
                    }
                    res
                })
            },
        )?
    };
    let emit = {
        let scope = scope.clone();
        let resolvers = Rc::downgrade(resolvers);
        Function::new(ctx.clone(), move |ctx: Ctx<'js>, value: Value<'js>| {
            scope.admit(&ctx)?;
            let mut blocks = blocks(&ctx, value, false)?;
            blocks
                .prepare_text_on_worker()
                .map_err(|e| Exception::throw_message(&ctx, &e))?;
            let host = scope.host.clone();
            scope.dispatch(&ctx, &resolvers, None, None, async move {
                let id = host.emit(blocks).await?;
                Ok(Reply {
                    value: serde_json::json!({"event_id":id}),
                    data: None,
                })
            })
        })?
    };
    let detach = {
        let scope = scope.clone();
        let resolvers = Rc::downgrade(resolvers);
        Function::new(ctx.clone(), move |ctx: Ctx<'js>, value: Value<'js>| {
            scope.admit(&ctx)?;
            let mut blocks = if value.is_undefined() {
                Blocks::default()
            } else {
                blocks(&ctx, value, true)?
            };
            blocks
                .prepare_text_on_worker()
                .map_err(|e| Exception::throw_message(&ctx, &e))?;
            let host = scope.host.clone();
            scope.dispatch(&ctx, &resolvers, None, None, async move {
                let value = host.detach(blocks).await?;
                Ok(Reply { value, data: None })
            })
        })?
    };
    let log = {
        let scope = scope.clone();
        Function::new(ctx.clone(), move |line: Option<JsString<'_>>| {
            if !scope.accepting.get() || scope.stopped() {
                return;
            }
            match line {
                Some(line) => {
                    if let Ok(raw) = line.to_cstring() {
                        scope
                            .host
                            .cap
                            .live
                            .lock()
                            .unwrap()
                            .log(Some(string_bytes(&raw)));
                    }
                }
                None => scope.host.cap.live.lock().unwrap().log(None),
            }
        })?
    };
    let streams = scope.host.cap.streams.clone();
    let close = Function::new(ctx.clone(), move |id: u32| streams.close(id))?;
    let decode = Function::new(
        ctx.clone(),
        |ctx: Ctx<'js>, data: TypedArray<'js, u8>, fatal: bool| {
            // SAFETY: decoding finishes before the next JS call.
            let bytes = unsafe { data.as_bytes() }
                .ok_or_else(|| Exception::throw_type(&ctx, "detached Uint8Array"))?;
            if bytes.len() > IO_BYTES {
                return Err(Exception::throw_range(&ctx, "response exceeds 8 MiB"));
            }
            if fatal {
                let text = std::str::from_utf8(bytes)
                    .map_err(|_| Exception::throw_type(&ctx, "invalid UTF-8"))?;
                JsString::from_str(ctx, text)
            } else {
                JsString::from_str(ctx, &String::from_utf8_lossy(bytes))
            }
        },
    )?;
    let encode = Function::new(ctx.clone(), |ctx: Ctx<'js>, text: JsString<'js>| {
        let raw = text.to_cstring()?;
        let bytes = string_bytes(&raw);
        if bytes.len() > IO_BYTES {
            return Err(Exception::throw_range(&ctx, "encoded text exceeds 8 MiB"));
        }
        if std::str::from_utf8(bytes).is_ok() {
            return TypedArray::<u8>::new_copy(ctx, bytes);
        }
        let mut owned = bytes.to_vec();
        wtf8_to_utf8(&mut owned);
        TypedArray::<u8>::new_copy(ctx, &owned)
    })?;
    load_factory(ctx, &scope.scripts.decoder)?.call::<_, ()>((
        decode.clone(),
        encode,
        Function::new(ctx.clone(), encode_into)?,
    ))?;
    install_web_apis(ctx, &scope.scripts.webapi)?;
    let task_id = (!scope.host.trigger).then(|| scope.host.cap.origin.task_id());
    let init = load_factory(ctx, &scope.scripts.bootstrap)?;
    let bridge = Object::new(ctx.clone())?;
    bridge.set("io", io)?;
    bridge.set("emit", emit)?;
    bridge.set("detach", detach)?;
    bridge.set("close", close)?;
    bridge.set("decode", decode)?;
    bridge.set("log", log)?;
    bridge.set("branchId", scope.host.cap.bid.as_str())?;
    bridge.set("directoryId", scope.host.directory_id.as_str())?;
    bridge.set("taskId", task_id)?;
    init.call((bridge,))
}
