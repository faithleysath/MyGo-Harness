use rquickjs::{Ctx, Error, Function, Result as JsResult, String as JsString, Value, qjs};

pub(crate) fn compile_factory(ctx: &Ctx<'_>, source: &str) -> JsResult<Box<[u8]>> {
    compile_factory_with(ctx, source, true)
}

pub(crate) fn compile_factory_with(
    ctx: &Ctx<'_>,
    source: &str,
    strict: bool,
) -> JsResult<Box<[u8]>> {
    let source = std::ffi::CString::new(source)?;
    let mut flags = qjs::JS_EVAL_TYPE_GLOBAL | qjs::JS_EVAL_FLAG_COMPILE_ONLY;
    if strict {
        flags |= qjs::JS_EVAL_FLAG_STRICT;
    }
    // SAFETY: Eval requires a NUL terminator. The compiled value is owned by this
    // context. JS_WriteObject borrows it and returns a separately owned buffer.
    unsafe {
        let raw = ctx.as_raw().as_ptr();
        let compiled = qjs::JS_Eval(
            raw,
            source.as_ptr(),
            source.as_bytes().len() as _,
            c"eval_script".as_ptr(),
            flags as _,
        );
        if qjs::JS_IsException(compiled) {
            return Err(Error::Exception);
        }
        let compiled = Value::from_raw(ctx.clone(), compiled);
        let mut len = 0;
        let bytes = qjs::JS_WriteObject(
            raw,
            &mut len,
            compiled.as_raw(),
            qjs::JS_WRITE_OBJ_BYTECODE as _,
        );
        if bytes.is_null() {
            return Err(Error::Exception);
        }
        let saved = Box::from(std::slice::from_raw_parts(bytes, len as usize));
        qjs::js_free(raw, bytes.cast());
        Ok(saved)
    }
}

pub(crate) fn load_factory<'js>(ctx: &Ctx<'js>, bytes: &[u8]) -> JsResult<Function<'js>> {
    // SAFETY: the only callers pass immutable bytecode compiled in this process.
    // EvalFunction consumes the ReadObject reference even when execution throws.
    unsafe {
        let raw = ctx.as_raw().as_ptr();
        let compiled = qjs::JS_ReadObject(
            raw,
            bytes.as_ptr(),
            bytes.len() as _,
            qjs::JS_READ_OBJ_BYTECODE as _,
        );
        if qjs::JS_IsException(compiled) {
            return Err(Error::Exception);
        }
        let value = qjs::JS_EvalFunction(raw, compiled);
        if qjs::JS_IsException(value) {
            return Err(Error::Exception);
        }
        Function::from_value(Value::from_raw(ctx.clone(), value))
    }
}

// QuickJS may encode an unpaired JS surrogate as WTF-8. Validate or decode lossily
// at each boundary before constructing a Rust str.
pub(crate) fn string_bytes<'a>(s: &'a rquickjs::CString<'_>) -> &'a [u8] {
    // SAFETY: CString owns this possibly NUL-containing buffer for the borrow.
    unsafe { std::slice::from_raw_parts(s.as_ptr().cast(), s.len()) }
}

pub(crate) fn describe(ctx: &Ctx<'_>, error: Error) -> String {
    if !matches!(error, Error::Exception) {
        return error.to_string();
    }
    describe_value(ctx.catch())
}

pub(crate) fn describe_value(thrown: Value<'_>) -> String {
    let bounded = |s: JsString<'_>| -> Option<String> {
        let s = s.to_cstring().ok()?;
        let bytes = string_bytes(&s);
        Some(String::from_utf8_lossy(&bytes[..bytes.len().min(4096)]).into_owned())
    };
    if let Some(object) = thrown.as_object() {
        let field = |key: &str| object.get::<_, JsString>(key).ok().and_then(bounded);
        let name = field("name").unwrap_or_else(|| "Error".into());
        let message = field("message").unwrap_or_default();
        let stack = field("stack").unwrap_or_default();
        format!("{name}: {message}\n{stack}").trim_end().to_owned()
    } else {
        thrown
            .as_string()
            .cloned()
            .and_then(bounded)
            .or_else(|| thrown.as_number().map(|n| n.to_string()))
            .unwrap_or_else(|| format!("threw {}", thrown.type_name()))
    }
}
