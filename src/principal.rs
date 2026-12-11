use crate::{Error, Result};
use axum::{extract::FromRequestParts, http::request::Parts};
pub(crate) const LOCAL_PRINCIPAL: &str = "user";
/// Populated by trusted internal dispatch. IPC and the authenticated HTTP listener represent the local user.
#[derive(Clone, Debug)]
pub(crate) struct MediaPrincipal(pub String);

impl<S: Sync> FromRequestParts<S> for MediaPrincipal {
    type Rejection = Error;
    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self> {
        let ctx = crate::delegation::current()?;
        let actor = parts
            .extensions
            .get::<Self>()
            .map(|p| p.0.as_str())
            .unwrap_or(LOCAL_PRINCIPAL);
        if actor.is_empty() {
            return Err(Error::forbidden("missing caller principal"));
        }
        if let crate::delegation::OriginPrincipal::RemoteNode { node_id } = &ctx.origin {
            let peer = format!("peer:{node_id}");
            if actor != peer && actor != LOCAL_PRINCIPAL {
                return Ok(Self(format!("{peer}/{actor}")));
            }
            return Ok(Self(peer));
        }
        Ok(Self(actor.to_owned()))
    }
}
pub fn validate_ext_id(id: &str) -> Result<()> {
    if id.is_empty()
        || id.len() > 64
        || !id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        || !id.as_bytes()[0].is_ascii_alphanumeric()
    {
        return Err(Error::bad(
            "ext_id must be 1..=64 chars of lowercase [a-z0-9-_] starting with alphanumeric",
        ));
    }
    Ok(())
}

// Blob handles use the same string identifiers in JSON, binary cluster frames and SQLite.
macro_rules! blob_identifier {
    ($name:ident { $($variant:ident => $value:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub(crate) enum $name { $($variant),+ }
        impl $name {
            pub(crate) fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $value),+ }
            }
        }
        impl std::str::FromStr for $name {
            type Err = &'static str;
            fn from_str(raw: &str) -> std::result::Result<Self, Self::Err> {
                match raw {
                    $($value => Ok(Self::$variant),)+
                    _ => Err(concat!("invalid ", stringify!($name))),
                }
            }
        }
        impl serde::Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
                serializer.serialize_str(self.as_str())
            }
        }
        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
                let raw = String::deserialize(deserializer)?;
                raw.parse().map_err(serde::de::Error::custom)
            }
        }
        impl rusqlite::ToSql for $name {
            fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
                Ok(self.as_str().into())
            }
        }
        impl rusqlite::types::FromSql for $name {
            fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
                value.as_str()?.parse().map_err(|err: &str| rusqlite::types::FromSqlError::Other(err.into()))
            }
        }
    };
}
blob_identifier! { BlobOwnerKind {
    Revision => "revision",
    MessagePart => "message_part",
    TempUpload => "temp_upload",
    InboxPart => "inbox_part",
    InFlight => "in_flight",
    Plan => "plan",
    Snapshot => "snapshot",
    ExtFile => "ext_file",
} }

blob_identifier! { BlobScope {
    Workspace => "workspace",
    Catalog => "catalog",
    Local => "local",
} }

pub(crate) fn task_media(call: crate::id::MessageId) -> String {
    format!("codemode:{call}")
}
