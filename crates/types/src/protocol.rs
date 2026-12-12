use serde::Deserialize;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Deserialize, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Protocol {
    #[default]
    OpenaiResponses,
    OpenaiChat,
    AnthropicMessages,
}

impl Protocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::OpenaiResponses => "openai-responses",
            Self::OpenaiChat => "openai-chat",
            Self::AnthropicMessages => "anthropic-messages",
        }
    }

    pub fn supports_effort(self, effort: &str) -> bool {
        self != Self::AnthropicMessages || Self::thinking_budget(effort).is_some()
    }

    pub fn supports_cache_ttl(self, ttl: &str) -> bool {
        self == Self::AnthropicMessages && matches!(ttl, "5m" | "1h")
    }

    pub fn thinking_budget(effort: &str) -> Option<u32> {
        match effort {
            "none" => Some(0),
            "low" => Some(1024),
            "medium" => Some(4096),
            "high" => Some(8192),
            _ => None,
        }
    }

    pub fn url(self, base: &str) -> String {
        let base = base.trim_end_matches('/');
        let path = match self {
            Self::OpenaiResponses => "/responses",
            Self::OpenaiChat => "/chat/completions",
            Self::AnthropicMessages if base.ends_with("/v1") => "/messages",
            Self::AnthropicMessages => "/v1/messages",
        };
        format!("{base}{path}")
    }
}

#[cfg(feature = "sqlite")]
impl rusqlite::types::FromSql for Protocol {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        use serde::de::value::{Error, StrDeserializer};
        Self::deserialize(StrDeserializer::<Error>::new(value.as_str()?))
            .map_err(|err| rusqlite::types::FromSqlError::Other(Box::new(err)))
    }
}

#[cfg(feature = "sqlite")]
impl rusqlite::ToSql for Protocol {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        Ok(self.as_str().into())
    }
}
