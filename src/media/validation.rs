use super::{parse_hex_32, require};
use crate::id::AttachmentId;
use rusqlite::Connection;
use serde::{
    Deserialize, Deserializer,
    de::{DeserializeSeed, MapAccess, SeqAccess, Visitor},
};
use serde_json::Value;
use std::fmt;

#[derive(Deserialize, PartialEq)]
#[serde(field_identifier, rename_all = "snake_case")]
enum Field {
    Content,
    Output,
    Summary,
    Type,
    Text,
    AttachmentId,
    BlobHash,
    Filename,
    MimeType,
    VfsPath,
    ByteLen,
    Image,
    Audio,
    Video,
    File,
    InputText,
    OutputText,
    Refusal,
    ReasoningText,
    SummaryText,
    #[serde(other)]
    Other,
}

pub(super) struct Validator<'a> {
    conn: &'a Connection,
    text: bool,
}

impl<'a> Validator<'a> {
    pub(super) fn new(conn: &'a Connection, modalities: &'a Value) -> Self {
        Self {
            conn,
            text: require(modalities, "text").is_ok(),
        }
    }

    pub(super) fn accepts(&self, kind: &str, bytes: &[u8]) -> bool {
        let mut de = serde_json::Deserializer::from_slice(bytes);
        let scan = Scan {
            validator: self,
            kind,
            slot: Slot::Payload,
        };
        scan.deserialize(&mut de).unwrap_or(false) && de.end().is_ok()
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Slot {
    Payload,
    Parts,
    Block,
    Nonblank,
    ValidHash,
    Skip,
}

#[derive(Clone, Copy)]
struct Scan<'a> {
    validator: &'a Validator<'a>,
    kind: &'a str,
    slot: Slot,
}

impl Scan<'_> {
    fn at(self, slot: Slot) -> Self {
        Self { slot, ..self }
    }

    fn block<'de, A: MapAccess<'de>>(self, mut map: A) -> Result<bool, A::Error> {
        let mut fields = 0;
        let mut tag = Field::Other;
        let mut nonblank = false;
        let mut id: Option<AttachmentId> = None;
        let mut has_hash = false;
        let mut has_vfs = false;
        let mut has_unknown = false;
        while let Some(key) = map.next_key::<Field>()? {
            fields += 1;
            match key {
                Field::Type => tag = map.next_value()?,
                Field::Text => nonblank = map.next_value_seed(self.at(Slot::Nonblank))?,
                Field::AttachmentId => id = map.next_value::<Option<AttachmentId>>()?,
                Field::BlobHash => has_hash = map.next_value_seed(self.at(Slot::ValidHash))?,
                Field::VfsPath => has_vfs = map.next_value_seed(self.at(Slot::Nonblank))?,
                Field::Filename | Field::MimeType | Field::ByteLen => {
                    map.next_value_seed(self.at(Slot::Skip))?;
                }
                _ => {
                    has_unknown = true;
                    map.next_value_seed(self.at(Slot::Skip))?;
                }
            }
        }
        if !self.validator.text {
            return Ok(false);
        }
        match tag {
            Field::Text => Ok(fields == 2 && nonblank),
            Field::InputText
            | Field::OutputText
            | Field::SummaryText
            | Field::ReasoningText
            | Field::Refusal => Ok(self.kind != "user_message"),
            Field::Image | Field::Audio | Field::Video | Field::File => {
                if has_unknown || (id.is_none() && !has_hash && !has_vfs) {
                    return Ok(false);
                }
                if let Some(aid) = id {
                    let exists = self
                        .validator
                        .conn
                        .prepare_cached("SELECT EXISTS(SELECT 1 FROM attachments WHERE id=?)")
                        .and_then(|mut s| s.query_row([aid], |r| r.get::<_, bool>(0)))
                        .unwrap_or(false);
                    return Ok(exists);
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }
}

impl<'de> DeserializeSeed<'de> for Scan<'_> {
    type Value = bool;
    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<bool, D::Error> {
        de.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Scan<'_> {
    type Value = bool;
    fn expecting(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.write_str("JSON value")
    }
    fn visit_bool<E>(self, _: bool) -> Result<bool, E> {
        Ok(self.slot == Slot::Skip)
    }
    fn visit_i64<E>(self, _: i64) -> Result<bool, E> {
        Ok(self.slot == Slot::Skip)
    }
    fn visit_u64<E>(self, _: u64) -> Result<bool, E> {
        Ok(self.slot == Slot::Skip)
    }
    fn visit_f64<E>(self, _: f64) -> Result<bool, E> {
        Ok(self.slot == Slot::Skip)
    }
    fn visit_unit<E>(self) -> Result<bool, E> {
        Ok(self.slot == Slot::Skip || self.slot == Slot::Parts && self.kind == "reasoning")
    }
    fn visit_str<E>(self, s: &str) -> Result<bool, E> {
        Ok(match self.slot {
            Slot::Skip => true,
            Slot::Nonblank => !s.trim().is_empty(),
            Slot::ValidHash => parse_hex_32(s).is_some(),
            Slot::Parts => self.kind != "user_message" && self.validator.text,
            _ => false,
        })
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<bool, A::Error> {
        let parts = self.slot == Slot::Parts;
        let child = self.at(if parts { Slot::Block } else { Slot::Skip });
        let mut valid = parts || self.slot == Slot::Skip;
        let mut empty = true;
        while let Some(ok) = seq.next_element_seed(child)? {
            valid &= ok;
            empty = false;
        }
        Ok(valid && !(parts && self.kind == "user_message" && empty))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<bool, A::Error> {
        if self.slot == Slot::Block {
            return self.block(map);
        }
        let payload = self.slot == Slot::Payload;
        let mut valid = !payload
            || !matches!(self.kind, "codemode_event" | "external_event")
            || self.validator.text;
        let mut found = false;
        while let Some(key) = map.next_key::<Field>()? {
            let selected = payload
                && match key {
                    Field::Summary => self.kind == "reasoning",
                    Field::Output => self.kind == "function_call_output",
                    Field::Content => matches!(
                        self.kind,
                        "reasoning"
                            | "user_message"
                            | "assistant_message"
                            | "codemode_event"
                            | "external_event"
                    ),
                    _ => false,
                };
            found |= selected;
            valid &=
                map.next_value_seed(self.at(if selected { Slot::Parts } else { Slot::Skip }))?;
        }
        Ok(valid && (self.slot == Slot::Skip || payload && (found || self.kind == "reasoning")))
    }
}
