use serde_json::{Value, json};

fn definition(
    name: &str,
    description: &str,
    properties: Value,
    required: &[&str],
    strict: bool,
) -> Value {
    json!({"type":"function", "name":name, "description":description, "strict":strict,
        "parameters":{"type":"object", "properties":properties, "required":required, "additionalProperties":false}})
}

const CODEMODE_DESCRIPTION: &str = "Execute an async JavaScript function body in a fresh QuickJS runtime. Use await and return. Long-running work detaches into a managed background task.";

const CODEMODE_WAIT_DESCRIPTION: &str = concat!(
    "Wait in the current step for active codemode tasks, task events, or user messages without polling. ",
    "Call with {} (omit trigger_code) to wait for background task results or events; requires pending input or an active task, and returns on queued events, user messages, branch pause, all tasks finishing, or a 60-minute limit. ",
    "With trigger_code, race a one-shot async JS script (even with no active tasks) against those events; any competing event cancels the script and discards its output."
);

const CODE_PARAM_DESC: &str = "Async JavaScript function body (nonempty, up to 256 KiB).";
const LABEL_PARAM_DESC: &str =
    "Optional short name shown in task lists and lease warnings (up to 256 bytes).";
const TRIGGER_CODE_PARAM_DESC: &str =
    "Optional one-shot, side-effect-free async JS body. Omit to wait for events alone.";

pub fn definitions() -> Value {
    json!([
        definition(
            "codemode",
            CODEMODE_DESCRIPTION,
            json!({
                "code": {"type":"string", "description": CODE_PARAM_DESC},
                "label": {"type":"string", "description": LABEL_PARAM_DESC}
            }),
            &["code"],
            false
        ),
        definition(
            "codemode_wait",
            CODEMODE_WAIT_DESCRIPTION,
            json!({"trigger_code":{"type":"string", "description": TRIGGER_CODE_PARAM_DESC}}),
            &[],
            false
        )
    ])
}

/// Strict-mode tool schemas for OpenAI Responses API (`strict: true`, all properties required,
/// optional parameters nullable via `anyOf`).
pub fn strict_definitions() -> Value {
    json!([
        definition(
            "codemode",
            CODEMODE_DESCRIPTION,
            json!({
                "code": {"type":"string", "description": CODE_PARAM_DESC},
                "label": {"anyOf":[{"type":"string"},{"type":"null"}], "description": LABEL_PARAM_DESC}
            }),
            &["code", "label"],
            true
        ),
        definition(
            "codemode_wait",
            CODEMODE_WAIT_DESCRIPTION,
            json!({
                "trigger_code": {"anyOf":[{"type":"string"},{"type":"null"}], "description": TRIGGER_CODE_PARAM_DESC}
            }),
            &["trigger_code"],
            true
        )
    ])
}
