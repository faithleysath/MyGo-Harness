use rusqlite::Connection;
use serde_json::Value;

use super::{AttachmentBlob, ContentBlock, check_mime, wire::Page};
use crate::{Error, Result, id::AttachmentId, model::Protocol};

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

enum Data<'a> {
    Blob(AttachmentBlob),
    Base64(&'a str),
}

impl Page {
    pub(super) fn text_block(&mut self, value: &str) -> Result<()> {
        self.json.extend_from_slice(br#"{"type":"text","text":"#);
        self.value(value)?;
        self.json.push(b'}');
        Ok(())
    }

    fn data(&mut self, mime: Option<&str>, data: Data<'_>) -> Result<()> {
        self.json.push(b'"');
        if let Some(mime) = mime {
            self.json.extend_from_slice(b"data:");
            self.fragment(mime)?;
            self.json.extend_from_slice(b";base64,");
        }
        match data {
            Data::Blob(blob) => self.blobs.push((self.json.len(), blob)),
            Data::Base64(value) => self.fragment(value)?,
        }
        self.json.push(b'"');
        Ok(())
    }

    pub(super) fn part(
        &mut self,
        conn: &Connection,
        protocol: Protocol,
        part: &Value,
    ) -> Result<()> {
        if matches!(
            part["type"].as_str(),
            Some("text" | "image" | "audio" | "video")
        ) {
            return match ContentBlock::parse(part)? {
                ContentBlock::Text { text, .. }
                    if matches!(protocol, Protocol::OpenaiResponses) =>
                {
                    self.json
                        .extend_from_slice(br#"{"type":"input_text","text":"#);
                    self.value(text)?;
                    self.json.push(b'}');
                    Ok(())
                }
                ContentBlock::Text { text, .. } => self.text_block(text),
                ContentBlock::Media {
                    kind,
                    attachment_id,
                } => {
                    let (mime, blob) =
                        AttachmentBlob::lookup(conn, attachment_id).map_err(|e| {
                            if e.0 == axum::http::StatusCode::NOT_FOUND {
                                Error::bad(format!("attachment {attachment_id} does not exist"))
                            } else {
                                e
                            }
                        })?;
                    check_mime(kind.as_str(), attachment_id, &mime)?;
                    let essence = mime.split(';').next().unwrap_or(&mime);
                    if matches!(protocol, Protocol::OpenaiResponses) {
                        self.responses_media(attachment_id, essence, blob)
                    } else {
                        self.media(protocol, essence, Data::Blob(blob))
                    }
                }
            };
        }
        if matches!(protocol, Protocol::OpenaiResponses) {
            return Err(Error::bad(
                "expected block type text, image, audio or video",
            ));
        }
        if let Some(s) = text(part) {
            return self.text_block(s);
        }
        match part["type"].as_str() {
            Some("input_image" | "input_file") => {
                let url = part
                    .get("image_url")
                    .or_else(|| part.get("file_data"))
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::bad("model history needs an image URL or base64 data"))?;
                if let Some((mime, data)) = url
                    .strip_prefix("data:")
                    .and_then(|s| s.split_once(";base64,"))
                {
                    self.media(protocol, mime, Data::Base64(data))
                } else if part["type"] == "input_image"
                    && (url.starts_with("https://") || url.starts_with("http://"))
                {
                    self.json.extend_from_slice(match protocol {
                        Protocol::OpenaiChat => br#"{"type":"image_url","image_url":{"url":"#,
                        Protocol::AnthropicMessages => {
                            br#"{"type":"image","source":{"type":"url","url":"#
                        }
                        Protocol::OpenaiResponses => unreachable!(),
                    });
                    self.value(url)?;
                    self.json.extend_from_slice(b"}}");
                    Ok(())
                } else {
                    Err(Error::bad("unsupported media URL in model history"))
                }
            }
            Some("input_audio") => {
                let audio = &part["input_audio"];
                let mime = match audio["format"].as_str() {
                    Some("mp3") => "audio/mpeg",
                    Some("wav") => "audio/wav",
                    _ => return Err(Error::bad("input_audio format must be wav or mp3")),
                };
                let data = audio["data"]
                    .as_str()
                    .ok_or_else(|| Error::bad("missing input_audio data"))?;
                self.media(protocol, mime, Data::Base64(data))
            }
            _ => Err(Error::bad(format!(
                "unsupported content block in model history: {}",
                part["type"].as_str().unwrap_or("<missing type>")
            ))),
        }
    }

    fn responses_media(
        &mut self,
        id: AttachmentId,
        mime: &str,
        blob: AttachmentBlob,
    ) -> Result<()> {
        if mime.starts_with("image/") {
            self.json
                .extend_from_slice(br#"{"type":"input_image","detail":"auto","image_url":"#);
        } else {
            let ext = match mime {
                "audio/mpeg" => "mp3",
                "audio/x-wav" | "audio/vnd.wave" => "wav",
                "audio/mp4" => "m4a",
                "video/quicktime" => "mov",
                other => other.split_once('/').map_or("bin", |(_, ext)| ext),
            };
            self.json
                .extend_from_slice(br#"{"type":"input_file","filename":"#);
            self.value(&format!("attachment-{id}.{ext}"))?;
            self.json.extend_from_slice(br#", "file_data":"#);
        }
        self.data(Some(mime), Data::Blob(blob))?;
        self.json.push(b'}');
        Ok(())
    }

    fn media(&mut self, protocol: Protocol, mime: &str, data: Data<'_>) -> Result<()> {
        let image = matches!(
            mime,
            "image/jpeg" | "image/png" | "image/gif" | "image/webp"
        );
        match protocol {
            Protocol::OpenaiChat if image => {
                self.json
                    .extend_from_slice(br#"{"type":"image_url","image_url":{"url":"#);
                self.data(Some(mime), data)?;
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
                self.data(None, data)?;
            }
            Protocol::AnthropicMessages if image => {
                self.json.extend_from_slice(
                    br#"{"type":"image","source":{"type":"base64","media_type":"#,
                );
                self.value(mime)?;
                self.json.extend_from_slice(br#", "data":"#);
                self.data(None, data)?;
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
