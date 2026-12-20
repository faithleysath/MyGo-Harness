use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Wait {
    trigger_code: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawScript {
    code: String,
    #[serde(default)]
    label: Option<String>,
}

pub struct Script {
    pub code: String,
    pub label: String,
}

pub enum Action {
    Run(Script),
    Wait(Option<String>),
}

#[derive(Debug)]
pub enum ActionError {
    Json(serde_json::Error),
    InvalidScript,
    InvalidTrigger,
    UnknownTool(String),
}

impl std::fmt::Display for ActionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Json(err) => err.fmt(f),
            Self::InvalidScript => {
                f.write_str("expected nonempty code up to 256 KiB and label up to 256 bytes")
            }
            Self::InvalidTrigger => f.write_str("expected nonempty trigger_code up to 256 KiB"),
            Self::UnknownTool(name) => write!(f, "unknown tool {name}"),
        }
    }
}
impl std::error::Error for ActionError {}

impl Action {
    pub fn parse(name: &str, arguments: &str) -> Result<Self, ActionError> {
        match name {
            "codemode" => {
                let raw: RawScript = serde_json::from_str(arguments).map_err(ActionError::Json)?;
                let script = Script {
                    code: raw.code,
                    label: raw.label.unwrap_or_default(),
                };
                if script.code.trim().is_empty()
                    || script.code.len() > 256 * 1024
                    || script.label.len() > 256
                {
                    return Err(ActionError::InvalidScript);
                }
                Ok(Action::Run(script))
            }
            "codemode_wait" => {
                let code = serde_json::from_str::<Wait>(arguments)
                    .map_err(ActionError::Json)?
                    .trigger_code;
                if code
                    .as_ref()
                    .is_some_and(|code| code.trim().is_empty() || code.len() > 256 * 1024)
                {
                    return Err(ActionError::InvalidTrigger);
                }
                Ok(Action::Wait(code))
            }
            _ => Err(ActionError::UnknownTool(name.to_owned())),
        }
    }
}
