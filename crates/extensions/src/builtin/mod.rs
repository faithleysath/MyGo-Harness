use serde_json::{Value, json};
pub fn actions(ext: &str) -> Value {
    if ext == "mygo/branch" {
        json!([
            "enqueue",
            "withdraw",
            "append",
            "start",
            "pause",
            "stop",
            "fork",
            "merge",
            "setHead",
            "configure"
        ])
    } else {
        json!([])
    }
}
