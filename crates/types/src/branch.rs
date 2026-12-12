use crate::id::{BranchId, MessageId, ModelId};

#[derive(serde::Serialize, serde::Deserialize)]
pub struct Branch {
    pub id: BranchId,
    #[serde(default)]
    pub directory_id: String,
    pub title: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub status: BranchStatus,
    pub reasoning_effort: Option<String>,
    #[serde(default)]
    pub cache_ttl: Option<String>,
    pub last_error: String,
    pub model_id: ModelId,
    #[serde(default)]
    pub head_message_id: Option<MessageId>,
    #[serde(default)]
    pub heads: Vec<MessageId>,
    #[serde(default)]
    pub runner_node_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum BranchStatus {
    Idle,
    Running,
    Pausing,
    Paused,
}

impl BranchStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Running => "running",
            Self::Pausing => "pausing",
            Self::Paused => "paused",
        }
    }
}

#[cfg(feature = "sqlite")]
impl rusqlite::types::FromSql for BranchStatus {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        use serde::{Deserialize, de::value::StrDeserializer};
        Self::deserialize(StrDeserializer::<serde::de::value::Error>::new(
            value.as_str()?,
        ))
        .map_err(|err| rusqlite::types::FromSqlError::Other(Box::new(err)))
    }
}
