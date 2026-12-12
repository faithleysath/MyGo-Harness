use crate::media::{media_kind, require};
use mygo_types::Protocol;
use serde_json::Value;

use super::wire::{MediaInputs, Page};
use crate::{Error, Result, blobs::ResolvedBlobRef};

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
        "text" | "input_text" | "output_text" | "reasoning_text" | "summary_text" => {
            part["text"].as_str()
        }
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

    fn data(&mut self, mime: Option<&str>, blob: ResolvedBlobRef) -> Result<()> {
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
        inputs: &MediaInputs,
        protocol: Protocol,
        modalities: &Value,
        part: &Value,
    ) -> Result<()> {
        if let Some(s) = text(part) {
            return self.protocol_text_block(protocol, s);
        }
        if let Some(kind) = media_kind(part) {
            let input = inputs.resolve(part)?;
            let r = &input.reference;
            let mime = r.mime_type.split(';').next().unwrap_or(&r.mime_type).trim();
            if !input.available || !can_send_inline_media(protocol, modalities, kind, mime) {
                self.degraded_missing_blob |= !input.available;
                let placeholder = file_placeholder(r, input.vfs_path.as_deref());
                return self.protocol_text_block(protocol, &placeholder);
            }
            if matches!(protocol, Protocol::OpenaiResponses) {
                self.responses_media(&r.filename, mime, r.clone())?;
            } else {
                self.media(protocol, mime, r.clone())?;
            }
            if let Some(path) = input.vfs_path.as_deref() {
                self.json.push(b',');
                self.protocol_text_block(protocol, &format!("[Workspace copy: `{path}`]"))?;
            }
            return Ok(());
        }
        Err(Error::bad(format!(
            "unsupported content block in model history: {}",
            part["type"].as_str().unwrap_or("<missing type>")
        )))
    }

    fn responses_media(&mut self, filename: &str, mime: &str, blob: ResolvedBlobRef) -> Result<()> {
        if mime.starts_with("image/") {
            self.json
                .extend_from_slice(br#"{"type":"input_image","detail":"auto","image_url":"#);
        } else {
            let fname = if filename.is_empty() {
                "file"
            } else {
                filename
            };
            self.json
                .extend_from_slice(br#"{"type":"input_file","filename":"#);
            self.value(fname)?;
            self.json.extend_from_slice(br#", "file_data":"#);
        }
        self.data(Some(mime), blob)?;
        self.json.push(b'}');
        Ok(())
    }

    fn media(&mut self, protocol: Protocol, mime: &str, blob: ResolvedBlobRef) -> Result<()> {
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
pub fn can_send_inline_media(
    protocol: Protocol,
    modalities: &Value,
    kind: &str,
    mime: &str,
) -> bool {
    matches!(kind, "image" | "audio" | "video")
        && mime
            .split_once('/')
            .is_some_and(|(family, _)| family == kind)
        && require(modalities, kind).is_ok()
        && check_protocol_mime(protocol, mime).is_ok()
}

pub(super) fn file_placeholder(r: &ResolvedBlobRef, live_path: Option<&str>) -> String {
    let name = if r.filename.is_empty() {
        "file"
    } else {
        &r.filename
    };
    let description = format!("{name} ({}, {} bytes)", r.mime_type, r.byte_len);
    match live_path {
        Some(path) => {
            format!("[Attached file: {description}. Read the workspace copy at `{path}`.]")
        }
        None => format!(
            "[Attached file: {description}. The binary content was omitted from this request.]"
        ),
    }
}
