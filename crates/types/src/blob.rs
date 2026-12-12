pub const MAX_BLOB_BYTES: usize = 50 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct ResolvedBlobRef {
    pub hash: [u8; 32],
    pub byte_len: i64,
    pub mime_type: String,
    pub filename: String,
}

// Blob handles use the same string identifiers in JSON, binary cluster frames and SQLite.
macro_rules! blob_identifier {
    ($name:ident { $($variant:ident => $value:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum $name { $($variant),+ }
        impl $name {
            pub fn as_str(self) -> &'static str {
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
        #[cfg(feature = "sqlite")]
        impl rusqlite::ToSql for $name {
            fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
                Ok(self.as_str().into())
            }
        }
        #[cfg(feature = "sqlite")]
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
} }

blob_identifier! { BlobScope {
    Workspace => "workspace",
    Local => "local",
} }
