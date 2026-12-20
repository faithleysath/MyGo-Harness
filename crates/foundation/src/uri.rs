use crate::{
    Error, Result,
    id::{EntryId, RecordId},
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::{fmt, str::FromStr};

/// A locator, never proof of access.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ObjectRef {
    Vfs(String),
    Node {
        node_id: String,
        path: String,
    },
    Entry {
        entry_id: EntryId,
        record_id: Option<RecordId>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MygoUri(ObjectRef);

impl MygoUri {
    pub fn object(&self) -> &ObjectRef {
        &self.0
    }
}

impl FromStr for MygoUri {
    type Err = Error;

    fn from_str(raw: &str) -> Result<Self> {
        let invalid = || Error::BadRequest("invalid MyGo URI".into());
        if raw.is_empty() || raw.contains('\0') {
            return Err(invalid());
        }
        let object = if let Some(rest) = raw.strip_prefix("mygo://") {
            let (entry, record) = rest
                .split_once('#')
                .map_or((rest, None), |(e, r)| (e, Some(r)));
            ObjectRef::Entry {
                entry_id: entry.parse().map_err(Error::BadRequest)?,
                record_id: record
                    .map(str::parse)
                    .transpose()
                    .map_err(Error::BadRequest)?,
            }
        } else if let Some(rest) = raw.strip_prefix("node://") {
            let (node, path) = rest.split_at(rest.find('/').ok_or_else(invalid)?);
            if node.is_empty()
                || !node
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
            {
                return Err(invalid());
            }
            ObjectRef::Node {
                node_id: node.into(),
                path: path.into(),
            }
        } else {
            if raw.contains("://") {
                return Err(invalid());
            }
            ObjectRef::Vfs(raw.into())
        };
        Ok(Self(object))
    }
}

impl fmt::Display for MygoUri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            ObjectRef::Vfs(path) => f.write_str(path),
            ObjectRef::Node { node_id, path } => write!(f, "node://{node_id}{path}"),
            ObjectRef::Entry {
                entry_id,
                record_id,
            } => {
                write!(f, "mygo://{entry_id}")?;
                if let Some(id) = record_id {
                    write!(f, "#{id}")?;
                }
                Ok(())
            }
        }
    }
}

impl Serialize for MygoUri {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for MygoUri {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}
