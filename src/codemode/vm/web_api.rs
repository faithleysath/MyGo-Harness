use super::{IO_BYTES, load_factory};
use crate::js_runtime::string_bytes;
use base64::prelude::{BASE64_STANDARD, Engine as _};
use rquickjs::{
    Array, Ctx, Error, Exception, Function, Object, Result as JsResult, String as JsString,
    TypedArray, Value, object::Property, qjs,
};
use std::borrow::Cow;

pub(super) fn own_property<'js>(
    obj: &Object<'js>,
    key: &str,
    value: impl rquickjs::IntoJs<'js>,
) -> JsResult<()> {
    obj.prop(
        key,
        Property::from(value).writable().enumerable().configurable(),
    )
}

pub(super) fn encode_into<'js>(
    ctx: Ctx<'js>,
    text: JsString<'js>,
    dest: TypedArray<'js, u8>,
    expected: f64,
) -> JsResult<Value<'js>> {
    // Use the interpreter's indexed stores for shared or immutable backing stores.
    // SAFETY: the view owns the returned buffer; both stay live for the class checks.
    let writable = unsafe {
        let raw = qjs::JS_GetTypedArrayBuffer(
            ctx.as_raw().as_ptr(),
            dest.as_value().as_raw(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        );
        if qjs::JS_IsException(raw) {
            return Err(Error::Exception);
        }
        let buf = Value::from_raw(ctx.clone(), raw);
        qjs::JS_IsArrayBuffer(buf.as_raw()) && qjs::JS_IsImmutableArrayBuffer(buf.as_raw()) == 0
    };
    if !writable {
        return Ok(Value::new_undefined(ctx));
    }
    // The JS caller bounds the source in UTF-16 units before native conversion.
    let Ok(raw) = text.to_cstring() else {
        // A wide string can need temporary WTF-8 storage near the heap limit.
        // The original code-unit loop still works without this allocation.
        ctx.catch();
        return Ok(Value::new_undefined(ctx));
    };
    let bytes = string_bytes(&raw);
    let Some(mut ptr) = dest.as_raw() else {
        return Ok(Value::new_undefined(ctx));
    };
    if ptr.len() as f64 != expected {
        return Ok(Value::new_undefined(ctx));
    }
    // SAFETY: this is the checked, offset-adjusted Uint8Array view. No JS calls
    // or engine allocations occur while the exclusive byte slice is live.
    let out = unsafe { ptr.as_mut() };
    let n = bytes.len().min(out.len());
    let (mut read, mut written) = (0, 0);
    if bytes[..n].is_ascii() {
        out[..n].copy_from_slice(&bytes[..n]);
        (read, written) = (n, n);
    } else {
        while written < n {
            let b = bytes[written];
            let width = match b {
                0..=0x7f => 1,
                0xc0..=0xdf => 2,
                0xe0..=0xef => 3,
                _ => 4,
            };
            let end = written + width;
            if end > n {
                break;
            }
            let src = if b == 0xed && bytes[written + 1] >= 0xa0 {
                "�".as_bytes()
            } else {
                &bytes[written..end]
            };
            out[written..end].copy_from_slice(src);
            read += if width == 4 { 2 } else { 1 };
            written = end;
        }
    }
    let result = Object::new(ctx)?;
    own_property(&result, "read", read)?;
    own_property(&result, "written", written)?;
    Ok(result.into_value())
}

fn url_state_value<'js>(ctx: &Ctx<'js>, u: &reqwest::Url) -> JsResult<Value<'js>> {
    let hostname = u.host_str().unwrap_or("");
    let port = u.port().map(|p| p.to_string()).unwrap_or_default();
    let host = if port.is_empty() {
        Cow::Borrowed(hostname)
    } else {
        Cow::Owned(format!("{hostname}:{port}"))
    };
    let search = match u.query() {
        Some(q) if !q.is_empty() => Cow::Owned(format!("?{q}")),
        _ => Cow::Borrowed(""),
    };
    let hash = match u.fragment() {
        Some(f) if !f.is_empty() => Cow::Owned(format!("#{f}")),
        _ => Cow::Borrowed(""),
    };
    let obj = Object::new(ctx.clone())?;
    obj.set("href", u.as_str())?;
    obj.set("origin", u.origin().ascii_serialization())?;
    obj.set("protocol", format!("{}:", u.scheme()))?;
    obj.set("username", u.username())?;
    obj.set("password", u.password().unwrap_or(""))?;
    obj.set("host", host.as_ref())?;
    obj.set("hostname", hostname)?;
    obj.set("port", port)?;
    obj.set("pathname", u.path())?;
    obj.set("search", search.as_ref())?;
    obj.set("hash", hash.as_ref())?;
    Ok(obj.into_value())
}

fn split_host_port(value: &str) -> (&str, Option<&str>) {
    if let Some(rest) = value.strip_prefix('[')
        && let Some(end) = rest.find(']')
    {
        let after = &rest[end + 1..];
        let host = &value[..end + 2];
        if let Some(port) = after.strip_prefix(':') {
            return (host, Some(port));
        }
        return (host, None);
    }
    if let Some((host, port)) = value.rsplit_once(':')
        && !host.contains(':')
    {
        return (host, Some(port));
    }
    (value, None)
}

pub(super) fn install_web_apis<'js>(ctx: &Ctx<'js>, bytecode: &'static [u8]) -> JsResult<()> {
    let parse_url = Function::new(
        ctx.clone(),
        |ctx: Ctx<'js>, input: String, base: Option<String>| {
            let url = match base {
                Some(b) => {
                    let base = reqwest::Url::parse(&b).map_err(|e| {
                        Exception::throw_type(&ctx, &format!("Invalid base URL: {e}"))
                    })?;
                    base.join(&input)
                        .map_err(|e| Exception::throw_type(&ctx, &format!("Invalid URL: {e}")))?
                }
                None => reqwest::Url::parse(&input)
                    .map_err(|e| Exception::throw_type(&ctx, &format!("Invalid URL: {e}")))?,
            };
            url_state_value(&ctx, &url)
        },
    )?;
    let update_url = Function::new(
        ctx.clone(),
        |ctx: Ctx<'js>, href: String, field: String, value: String| {
            let url = if field == "href" {
                reqwest::Url::parse(&value)
                    .map_err(|e| Exception::throw_type(&ctx, &format!("Invalid URL: {e}")))?
            } else {
                let mut url = reqwest::Url::parse(&href)
                    .map_err(|e| Exception::throw_type(&ctx, &format!("Invalid URL: {e}")))?;
                match field.as_str() {
                    "protocol" => {
                        let scheme = value.split(':').next().unwrap_or(&value);
                        let _ = url.set_scheme(scheme);
                    }
                    "username" => {
                        let _ = url.set_username(&value);
                    }
                    "password" => {
                        let _ = url.set_password((!value.is_empty()).then_some(value.as_str()));
                    }
                    "host" => {
                        let (host, port) = split_host_port(&value);
                        if !host.is_empty()
                            && url.set_host(Some(host)).is_ok()
                            && let Some(port) = port
                        {
                            if port.is_empty() {
                                let _ = url.set_port(None);
                            } else if let Ok(p) = port.parse::<u16>() {
                                let _ = url.set_port(Some(p));
                            }
                        }
                    }
                    "hostname" => {
                        if !value.is_empty() {
                            let _ = url.set_host(Some(value.as_str()));
                        }
                    }
                    "port" => {
                        if value.is_empty() {
                            let _ = url.set_port(None);
                        } else if let Ok(p) = value.parse::<u16>() {
                            let _ = url.set_port(Some(p));
                        }
                    }
                    "pathname" => {
                        url.set_path(&value);
                    }
                    "search" => {
                        let q = value.strip_prefix('?').unwrap_or(&value);
                        url.set_query((!q.is_empty()).then_some(q));
                    }
                    "hash" => {
                        let h = value.strip_prefix('#').unwrap_or(&value);
                        url.set_fragment((!h.is_empty()).then_some(h));
                    }
                    _ => {}
                }
                url
            };
            url_state_value(&ctx, &url)
        },
    )?;
    let parse_params = Function::new(ctx.clone(), |ctx: Ctx<'js>, query: String| {
        let out = Array::new(ctx.clone())?;
        for (i, (k, v)) in form_urlencoded::parse(query.as_bytes()).enumerate() {
            let pair = Array::new(ctx.clone())?;
            pair.set(0, k.as_ref())?;
            pair.set(1, v.as_ref())?;
            out.set(i, pair)?;
        }
        Ok::<_, Error>(out)
    })?;
    let format_params = Function::new(
        ctx.clone(),
        |ctx: Ctx<'js>, pairs: Value<'js>| -> JsResult<String> {
            let arr = pairs
                .as_array()
                .ok_or_else(|| Exception::throw_type(&ctx, "expected pairs array"))?;
            let mut ser = form_urlencoded::Serializer::new(String::new());
            for i in 0..arr.len() {
                let pair_val: Value<'js> = arr.get(i)?;
                let pair = pair_val
                    .as_array()
                    .ok_or_else(|| Exception::throw_type(&ctx, "expected [key, value] pair"))?;
                let k: String = pair.get(0)?;
                let v: String = pair.get(1)?;
                ser.append_pair(&k, &v);
            }
            Ok(ser.finish())
        },
    )?;
    let atob = Function::new(ctx.clone(), |ctx: Ctx<'js>, text: JsString<'js>| {
        let raw = text.to_cstring()?;
        let bytes = string_bytes(&raw);
        let space = |b: &u8| matches!(b, b'\t' | b'\n' | 0x0c | b'\r' | b' ');
        let clean: Cow<'_, [u8]> = if bytes.iter().any(space) {
            Cow::Owned(bytes.iter().copied().filter(|b| !space(b)).collect())
        } else {
            Cow::Borrowed(bytes)
        };
        if clean.len() > base64::encoded_len(IO_BYTES, true).unwrap_or(usize::MAX) {
            return Err(Exception::throw_range(&ctx, "atob input exceeds 8 MiB"));
        }
        let engine = if clean.ends_with(b"=") {
            BASE64_STANDARD
        } else {
            base64::prelude::BASE64_STANDARD_NO_PAD
        };
        let decoded = engine.decode(clean.as_ref()).map_err(|_| {
            Exception::throw_type(&ctx, "The string to be decoded is not correctly encoded.")
        })?;
        if decoded.len() > IO_BYTES {
            return Err(Exception::throw_range(&ctx, "atob output exceeds 8 MiB"));
        }
        let out: String = decoded.into_iter().map(char::from).collect();
        JsString::from_str(ctx, &out)
    })?;
    let btoa = Function::new(ctx.clone(), |ctx: Ctx<'js>, text: JsString<'js>| {
        let raw = text.to_cstring()?;
        let bytes = string_bytes(&raw);
        let s = std::str::from_utf8(bytes).map_err(|_| {
            Exception::throw_type(
                &ctx,
                "The string to be encoded contains characters outside of the Latin1 range.",
            )
        })?;
        if s.is_ascii() {
            if s.len() > IO_BYTES {
                return Err(Exception::throw_range(&ctx, "btoa input exceeds 8 MiB"));
            }
            return Ok(BASE64_STANDARD.encode(bytes));
        }
        let mut out = Vec::with_capacity(s.len());
        for ch in s.chars() {
            let code = ch as u32;
            if code > 0xff {
                return Err(Exception::throw_type(
                    &ctx,
                    "The string to be encoded contains characters outside of the Latin1 range.",
                ));
            }
            if out.len() >= IO_BYTES {
                return Err(Exception::throw_range(&ctx, "btoa input exceeds 8 MiB"));
            }
            out.push(code as u8);
        }
        Ok(BASE64_STANDARD.encode(&out))
    })?;
    let can_parse = Function::new(
        ctx.clone(),
        |input: String, base: Option<String>| match base {
            Some(base) => reqwest::Url::parse(&base)
                .and_then(|base| base.join(&input))
                .is_ok(),
            None => reqwest::Url::parse(&input).is_ok(),
        },
    )?;
    load_factory(ctx, bytecode)?.call((
        parse_url,
        update_url,
        parse_params,
        format_params,
        atob,
        btoa,
        can_parse,
    ))
}

// Replace QuickJS 3-byte WTF-8 lone surrogates (ED A0..BF 80..BF) with UTF-8 U+FFFD.
pub(super) fn wtf8_to_utf8(bytes: &mut [u8]) {
    let mut i = 0;
    while i + 3 <= bytes.len() {
        if bytes[i] == 0xed
            && (0xa0..=0xbf).contains(&bytes[i + 1])
            && (0x80..=0xbf).contains(&bytes[i + 2])
        {
            bytes[i..i + 3].copy_from_slice(&[0xef, 0xbf, 0xbd]);
            i += 3;
        } else {
            i += 1;
        }
    }
}

pub(super) fn input_bytes(ctx: &Ctx<'_>, value: Value<'_>) -> JsResult<Option<Vec<u8>>> {
    if value.is_undefined() || value.is_null() {
        return Ok(None);
    }
    let copy = |bytes: &[u8]| {
        if bytes.len() > IO_BYTES {
            return Err(Exception::throw_range(ctx, "host data exceeds 8 MiB"));
        }
        Ok(Some(bytes.to_vec()))
    };
    if let Some(text) = value.as_string() {
        let text = text.clone().to_cstring()?;
        let bytes = string_bytes(&text);
        if std::str::from_utf8(bytes).is_err() {
            return Err(Exception::throw_type(ctx, "expected valid UTF-8 text"));
        }
        return copy(bytes);
    }
    let data = TypedArray::<u8>::from_value(value)?;
    // SAFETY: copy only examines the slice and creates owned Rust data.
    let bytes = unsafe { data.as_bytes() }
        .ok_or_else(|| Exception::throw_type(ctx, "detached Uint8Array"))?;
    copy(bytes)
}

pub(super) fn raw_binary(value: &Value<'_>) -> bool {
    use rquickjs::qjs;
    let raw = value.as_raw();
    // SAFETY: these predicates only inspect the class of a live JS value.
    unsafe {
        qjs::JS_IsArrayBuffer(raw) || qjs::JS_GetTypedArrayType(raw) >= 0 || qjs::JS_IsDataView(raw)
    }
}
