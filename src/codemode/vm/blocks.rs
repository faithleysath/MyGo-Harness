use super::super::Blocks;
use super::web_api::raw_binary;
use crate::id::{EntryId, MessageId, RevisionId, UploadId};
use crate::principal::BlobOwnerKind;
use rquickjs::{
    Ctx, Exception, Function, Object, Result as JsResult, String as JsString, TypedArray, Value,
};

const BINARY_HINT: &str =
    "raw binary data must be wrapped in an image, audio or video block or decoded with TextDecoder";

#[derive(Clone, Copy, PartialEq, Eq)]
enum BlockMatch {
    Matched,
    NotBlock,
}

pub(super) fn blocks<'js>(ctx: &Ctx<'js>, value: Value<'js>, returning: bool) -> JsResult<Blocks> {
    let text_block = |text: String| {
        let mut blocks = Blocks::default();
        if !returning || !text.trim().is_empty() {
            blocks
                .push_text(text)
                .map_err(|e| Exception::throw_message(ctx, &e))?;
        }
        Ok(blocks)
    };
    if let Some(text) = value.as_string() {
        return text_block(text.to_string()?);
    }
    if raw_binary(&value) {
        return Err(Exception::throw_type(ctx, BINARY_HINT));
    }
    if returning {
        let mut single = Blocks::default();
        if try_parse_block(ctx, &value, &mut single, false, true)? == BlockMatch::Matched {
            return Ok(single);
        }
    }
    if let Some(array) = value.as_array() {
        // Array::len assumes a small integer; QuickJS also permits huge sparse arrays.
        let len: f64 = array.as_object().get("length")?;
        if len > (crate::codemode::output::TASK_BYTES / 2) as f64 {
            return Err(Exception::throw_range(
                ctx,
                "array exceeds task output budget",
            ));
        }
        let len = len as usize;
        if !returning {
            if !(1..=1024).contains(&len) {
                return Err(Exception::throw_range(
                    ctx,
                    "expected 1 to 1024 content blocks",
                ));
            }
            let mut out = Blocks::default();
            for index in 0..len {
                let item: Value = array.get(index)?;
                try_parse_block(ctx, &item, &mut out, true, false)?;
            }
            return Ok(out);
        } else if (1..=1024).contains(&len) {
            let mut candidate = Blocks::default();
            let mut all_blocks = true;
            for index in 0..len {
                let item: Value = array.get(index)?;
                if try_parse_block(ctx, &item, &mut candidate, false, true)? == BlockMatch::NotBlock
                {
                    all_blocks = false;
                    break;
                }
            }
            if all_blocks {
                return Ok(candidate);
            }
        }
    } else if !returning {
        return Err(Exception::throw_type(
            ctx,
            "expected text or a content block array",
        ));
    }
    let replacer = Function::new(
        ctx.clone(),
        |ctx: Ctx<'js>, _key: Value<'js>, item: Value<'js>| {
            if raw_binary(&item) {
                return Err(Exception::throw_type(&ctx, BINARY_HINT));
            }
            Ok(item)
        },
    )?;
    let json = ctx
        .json_stringify_replacer(value, replacer)?
        .ok_or_else(|| Exception::throw_type(ctx, "return value cannot be serialized as JSON"))?;
    text_block(json.to_string()?)
}

fn try_parse_block<'js>(
    ctx: &Ctx<'js>,
    value: &Value<'js>,
    blocks: &mut Blocks,
    strict: bool,
    skip_empty_text: bool,
) -> JsResult<BlockMatch> {
    let reject = |msg: &str| -> JsResult<BlockMatch> {
        if strict {
            Err(Exception::throw_type(ctx, msg))
        } else {
            Ok(BlockMatch::NotBlock)
        }
    };
    if raw_binary(value) {
        return reject(BINARY_HINT);
    }
    let Some(part) = value.as_object() else {
        return reject("expected a content block");
    };
    if value.is_array() || value.is_function() {
        return reject("expected a content block");
    }
    let kind_val: Value = part.get("type")?;
    let Some(kind_js) = kind_val.as_string() else {
        return reject("expected a text, image, audio or video block");
    };
    let kind = kind_js.to_string()?;
    let result = match kind.as_str() {
        "text" => {
            if !has_exact_keys(part, &["type", "text"])? {
                return reject("expected block fields type, text");
            }
            let text_val: Value = part.get("text")?;
            let Some(text_js) = text_val.as_string() else {
                return reject("expected string text field");
            };
            let text = text_js.to_string()?;
            if skip_empty_text && text.trim().is_empty() {
                return Ok(BlockMatch::Matched);
            }
            blocks.push_text(text)
        }
        "image" | "audio" | "video" | "file" => {
            if has_exact_keys(part, &["type", "upload_id"])? {
                let Some(id) =
                    string_field(part, "upload_id")?.and_then(|s| s.parse::<UploadId>().ok())
                else {
                    return reject("expected a valid upload_id");
                };
                blocks.push_upload(kind, id)
            } else if has_exact_keys(part, &["type", "vfs_path"])? {
                let Some(path) = string_field(part, "vfs_path")?.filter(|s| !s.trim().is_empty())
                else {
                    return reject("expected nonempty string vfs_path");
                };
                blocks.push_vfs_ref(kind, path)
            } else if has_block_keys(part, &["type", "entry_id"], &["revision_id"])? {
                let Some(id) =
                    string_field(part, "entry_id")?.and_then(|s| s.parse::<EntryId>().ok())
                else {
                    return reject("expected a valid entry_id");
                };
                let rev = if part.contains_key("revision_id")? {
                    let Some(rev) = string_field(part, "revision_id")?
                        .and_then(|s| s.parse::<RevisionId>().ok())
                    else {
                        return reject("expected a valid revision_id");
                    };
                    Some(rev)
                } else {
                    None
                };
                blocks.push_entry_ref(kind, id, rev)
            } else if has_block_keys(
                part,
                &["type", "source"],
                &["blob_hash", "mime_type", "filename"],
            )? {
                let source: Value = part.get("source")?;
                let Some(source) = source.as_object() else {
                    return reject("expected a blob source handle");
                };
                if !has_exact_keys(source, &["owner_kind", "owner_id", "slot"])? {
                    return reject("expected owner_kind, owner_id and slot in source");
                }
                let (Some(owner_kind), Some(owner_id), Some(slot)) = (
                    string_field(source, "owner_kind")?,
                    string_field(source, "owner_id")?,
                    string_field(source, "slot")?,
                ) else {
                    return reject("invalid blob source handle");
                };
                let Ok(owner_kind) = owner_kind.parse::<BlobOwnerKind>() else {
                    return reject("invalid blob source handle");
                };
                let valid = match owner_kind {
                    BlobOwnerKind::Revision => {
                        owner_id.parse::<RevisionId>().is_ok() && slot.is_empty()
                    }
                    BlobOwnerKind::TempUpload => {
                        owner_id.parse::<UploadId>().is_ok() && slot.is_empty()
                    }
                    BlobOwnerKind::MessagePart => {
                        owner_id.parse::<MessageId>().is_ok()
                            && slot.parse::<usize>().is_ok_and(|n| n.to_string() == slot)
                    }
                    _ => false,
                };
                if !valid {
                    return reject("invalid blob source handle");
                }
                let hash = string_field(part, "blob_hash")?;
                let mime = string_field(part, "mime_type")?;
                let filename = string_field(part, "filename")?;
                if (part.contains_key("blob_hash")?
                    && !hash
                        .as_deref()
                        .is_some_and(|s| crate::blobs::hex_decode_32(s).is_ok()))
                    || (part.contains_key("mime_type")?
                        && !mime
                            .as_deref()
                            .is_some_and(|s| crate::codemode::output::valid_mime(&kind, s)))
                    || (part.contains_key("filename")? && filename.is_none())
                {
                    // This shape names an actual byte source. Invalid metadata must fail
                    // here, including for a normal return, before the generic JSON fallback.
                    return Err(Exception::throw_type(
                        ctx,
                        "invalid blob reference metadata",
                    ));
                }
                let source = crate::blobs::BlobSource {
                    owner_kind,
                    owner_id,
                    slot,
                };
                blocks.push_blob_ref(kind, source, hash, mime, filename)
            } else {
                if !has_exact_keys(part, &["type", "mime_type", "data"])? {
                    return reject(
                        "expected media bytes, a VFS path, an entry, an upload or a source handle",
                    );
                }
                let mime_val: Value = part.get("mime_type")?;
                let data_val: Value = part.get("data")?;
                if !strict && (!mime_val.is_string() || !raw_binary(&data_val)) {
                    return Ok(BlockMatch::NotBlock);
                }
                let mime = mime_val
                    .as_string()
                    .ok_or_else(|| Exception::throw_type(ctx, "expected string mime_type"))?
                    .to_string()?;
                let data = TypedArray::<u8>::from_value(data_val)
                    .map_err(|e| Exception::throw_type(ctx, &e.to_string()))?;
                // SAFETY: push_bytes reserves its budget and copies without calling JS.
                let bytes = unsafe { data.as_bytes() }
                    .ok_or_else(|| Exception::throw_type(ctx, "detached Uint8Array"))?;
                blocks.push_bytes(kind, mime, bytes)
            }
        }
        "blob" => {
            if !strict && !part.get::<_, Value>("data").is_ok_and(|v| raw_binary(&v)) {
                return Ok(BlockMatch::NotBlock);
            }
            return Err(Exception::throw_type(
                ctx,
                "MCP resource blob cannot be sent as model content; use block.data in the script or save it with node.fs.write",
            ));
        }
        _ => return reject("expected a text, image, audio or video block"),
    };
    result.map_err(|e| Exception::throw_type(ctx, &e))?;
    Ok(BlockMatch::Matched)
}

fn string_field(part: &Object<'_>, key: &str) -> JsResult<Option<String>> {
    let value: Value = part.get(key)?;
    value.as_string().map(|v| v.to_string()).transpose()
}

fn has_exact_keys(part: &Object<'_>, expected: &[&str]) -> JsResult<bool> {
    has_block_keys(part, expected, &[])
}

fn has_block_keys(part: &Object<'_>, required: &[&str], optional: &[&str]) -> JsResult<bool> {
    let mut found = 0;
    for key in part.keys::<JsString>() {
        let key = key?.to_string()?;
        if required.contains(&key.as_str()) {
            found += 1;
        } else if !optional.contains(&key.as_str()) {
            return Ok(false);
        }
    }
    Ok(found == required.len())
}
