use rusqlite::Connection;
use serde_json::Value;

use super::{
    AttachmentBlob, ContentBlock, can_send_inline_media, format_degraded_file_placeholder,
    parse_hex_32, resolve_part_media_meta, wire::Page,
};
use crate::{Error, Result, id::AttachmentId, model::Protocol};

pub(crate) fn check_protocol_mime(protocol: Protocol, mime: &str) -> Result<()> {
    let essence = mime.split(';').next().unwrap_or(mime).trim();
    let image = matches!(
        essence,
        "image/jpeg" | "image/png" | "image/gif" | "image/webp"
    );
    match protocol {
        Protocol::OpenaiResponses => {
            if essence.starts_with("image/") && !image {
                return Err(Error::bad(format!(
                    "openai-responses cannot send image MIME {essence}; expected JPEG, PNG, GIF or WebP"
                )));
            }
            Ok(())
        }
        Protocol::OpenaiChat => {
            if image
                || matches!(
                    essence,
                    "audio/mpeg"
                        | "audio/mp3"
                        | "audio/wav"
                        | "audio/x-wav"
                        | "audio/vnd.wave"
                        | "audio/wave"
                )
            {
                Ok(())
            } else {
                Err(Error::bad(format!(
                    "openai-chat cannot send MIME {essence}; expected JPEG, PNG, GIF, WebP, WAV or MP3"
                )))
            }
        }
        Protocol::AnthropicMessages => {
            if image {
                Ok(())
            } else {
                Err(Error::bad(format!(
                    "anthropic-messages cannot send MIME {essence}; expected JPEG, PNG, GIF or WebP"
                )))
            }
        }
    }
}

pub(super) fn parts(content: &Value) -> Result<&[Value]> {
    match content {
        Value::String(_) => Ok(std::slice::from_ref(content)),
        Value::Array(parts) => Ok(parts),
        _ => Err(Error::bad(
            "expected text or content blocks in model history",
        )),
    }
}

pub(super) fn text(part: &Value) -> Option<&str> {
    if let Some(s) = part.as_str() {
        return Some(s);
    }
    match part["type"].as_str()? {
        "text" | "input_text" | "output_text" | "summary_text" => part["text"].as_str(),
        "refusal" => part["refusal"].as_str(),
        _ => None,
    }
}

impl Page {
    pub(super) fn text_block(&mut self, value: &str) -> Result<()> {
        self.json.extend_from_slice(br#"{"type":"text","text":"#);
        self.value(value)?;
        self.json.push(b'}');
        Ok(())
    }

    pub(super) fn protocol_text_block(&mut self, protocol: Protocol, value: &str) -> Result<()> {
        if matches!(protocol, Protocol::OpenaiResponses) {
            self.json
                .extend_from_slice(br#"{"type":"input_text","text":"#);
            self.value(value)?;
            self.json.push(b'}');
            Ok(())
        } else {
            self.text_block(value)
        }
    }

    fn data(&mut self, mime: Option<&str>, blob: AttachmentBlob) -> Result<()> {
        self.json.push(b'"');
        if let Some(mime) = mime {
            self.json.extend_from_slice(b"data:");
            self.fragment(mime)?;
            self.json.extend_from_slice(b";base64,");
        }
        self.blobs.push((self.json.len(), blob));
        self.json.push(b'"');
        Ok(())
    }

    pub(super) fn part(
        &mut self,
        conn: &Connection,
        protocol: Protocol,
        modalities: &Value,
        part: &Value,
    ) -> Result<()> {
        if let Some(kind @ ("text" | "image" | "audio" | "video" | "file")) = part["type"].as_str()
        {
            match ContentBlock::parse(part)? {
                ContentBlock::Text { text, .. } => return self.protocol_text_block(protocol, text),
                ContentBlock::Media {
                    attachment_id,
                    blob_hash,
                    ..
                }
                | ContentBlock::File {
                    attachment_id,
                    blob_hash,
                    ..
                } => {
                    let meta = resolve_part_media_meta(conn, part);
                    let live_vfs = meta
                        .vfs_path
                        .as_deref()
                        .filter(|p| crate::vfs::stat(conn, p).ok().flatten().is_some());
                    let essence = meta
                        .mime_type
                        .split(';')
                        .next()
                        .unwrap_or(&meta.mime_type)
                        .trim();

                    if !can_send_inline_media(protocol, modalities, kind, essence) {
                        let placeholder = format_degraded_file_placeholder(
                            meta.filename.as_deref(),
                            essence,
                            meta.byte_len,
                            live_vfs,
                        );
                        return self.protocol_text_block(protocol, &placeholder);
                    }

                    let blob_res = if let Some(aid) = attachment_id {
                        self.attachment(conn, aid)
                    } else if let Some(h_hex) = blob_hash.or(meta.blob_hash.as_deref())
                        && let Some(h_bytes) = parse_hex_32(h_hex)
                    {
                        AttachmentBlob::lookup_by_hash(
                            conn,
                            h_bytes,
                            essence,
                            meta.filename.as_deref().unwrap_or(""),
                        )
                    } else {
                        Err(Error::conflict("media blob reference missing"))
                    };

                    let blob = match blob_res {
                        Ok(b) => b,
                        Err(_) => {
                            // Graceful fallback if local blob bytes are missing or evicted; mark
                            // transient degradation so wire_memo does not cache the placeholder.
                            self.degraded_missing_blob = true;
                            let placeholder = format_degraded_file_placeholder(
                                meta.filename.as_deref(),
                                essence,
                                meta.byte_len,
                                live_vfs,
                            );
                            return self.protocol_text_block(protocol, &placeholder);
                        }
                    };

                    if matches!(protocol, Protocol::OpenaiResponses) {
                        self.responses_media(
                            attachment_id,
                            meta.filename.as_deref(),
                            essence,
                            blob,
                        )?;
                    } else {
                        self.media(protocol, essence, blob)?;
                    }
                    if let Some(vp) = live_vfs {
                        self.json.push(b',');
                        self.protocol_text_block(
                            protocol,
                            &format!("[Attached file also saved in VFS: `{vp}`]"),
                        )?;
                    }
                    return Ok(());
                }
            }
        }
        if matches!(protocol, Protocol::OpenaiResponses) {
            return Err(Error::bad(
                "expected block type text, image, audio, video or file",
            ));
        }
        if let Some(s) = text(part) {
            return self.text_block(s);
        }
        Err(Error::bad(format!(
            "unsupported content block in model history: {}",
            part["type"].as_str().unwrap_or("<missing type>")
        )))
    }

    fn responses_media(
        &mut self,
        id: Option<AttachmentId>,
        filename: Option<&str>,
        mime: &str,
        blob: AttachmentBlob,
    ) -> Result<()> {
        if mime.starts_with("image/") {
            self.json
                .extend_from_slice(br#"{"type":"input_image","detail":"auto","image_url":"#);
        } else {
            let fname = filename
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    let ext = match mime {
                        "audio/mpeg" => "mp3",
                        "audio/x-wav" | "audio/vnd.wave" => "wav",
                        "audio/mp4" => "m4a",
                        "video/quicktime" => "mov",
                        other => other.split_once('/').map_or("bin", |(_, ext)| ext),
                    };
                    match id {
                        Some(aid) => format!("attachment-{aid}.{ext}"),
                        None => format!("file.{ext}"),
                    }
                });
            self.json
                .extend_from_slice(br#"{"type":"input_file","filename":"#);
            self.value(&fname)?;
            self.json.extend_from_slice(br#", "file_data":"#);
        }
        self.data(Some(mime), blob)?;
        self.json.push(b'}');
        Ok(())
    }

    fn media(&mut self, protocol: Protocol, mime: &str, blob: AttachmentBlob) -> Result<()> {
        let image = matches!(
            mime,
            "image/jpeg" | "image/png" | "image/gif" | "image/webp"
        );
        match protocol {
            Protocol::OpenaiChat if image => {
                self.json
                    .extend_from_slice(br#"{"type":"image_url","image_url":{"url":"#);
                self.data(Some(mime), blob)?;
            }
            Protocol::OpenaiChat => {
                let format = match mime {
                    "audio/mpeg" | "audio/mp3" => "mp3",
                    "audio/wav" | "audio/x-wav" | "audio/vnd.wave" | "audio/wave" => "wav",
                    _ => {
                        return Err(Error::bad(format!(
                            "openai-chat cannot send MIME {mime}; expected JPEG, PNG, GIF, WebP, WAV or MP3"
                        )));
                    }
                };
                self.json
                    .extend_from_slice(br#"{"type":"input_audio","input_audio":{"format":"#);
                self.value(format)?;
                self.json.extend_from_slice(br#", "data":"#);
                self.data(None, blob)?;
            }
            Protocol::AnthropicMessages if image => {
                self.json.extend_from_slice(
                    br#"{"type":"image","source":{"type":"base64","media_type":"#,
                );
                self.value(mime)?;
                self.json.extend_from_slice(br#", "data":"#);
                self.data(None, blob)?;
            }
            Protocol::AnthropicMessages => {
                return Err(Error::bad(format!(
                    "anthropic-messages cannot send MIME {mime}; expected JPEG, PNG, GIF or WebP"
                )));
            }
            Protocol::OpenaiResponses => unreachable!(),
        }
        self.json.extend_from_slice(b"}}");
        Ok(())
    }
}
