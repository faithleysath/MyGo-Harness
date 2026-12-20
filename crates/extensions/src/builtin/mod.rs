mod annotations;
pub use annotations::anchor;
mod canvas;
use mygo_state::{Error::*, Result};
use serde_json::{Value as V, json};

pub fn actions(ext: &str) -> V {
    match ext {
        "mygo/branch" => json!([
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
        ]),
        "mygo/canvas" => json!(["place", "move", "remove", "link", "unlink"]),
        _ => json!([]),
    }
}
fn string<'a>(v: &'a V, k: &str) -> Result<&'a str> {
    v[k].as_str().filter(|s| !s.is_empty()).ok_or(Invalid)
}
pub fn edit(data: &mut V, source: &V, args: &V) -> Result<V> {
    if string(args, "action")?.starts_with("annotations.") {
        annotations::edit(data, source, args)
    } else {
        canvas::edit(data, source, args)
    }
}
pub fn context(e: &V) -> Result<String> {
    Ok(match e["extType"].as_str(){
        Some("mygo/canvas")=>canvas::context(e)?,
        Some("mygo/mount")=>json!({"node":e["meta"]["node"],"path":e["meta"]["path"]}).to_string(),
        Some("mygo/skill")=>e["skill"]["text"].as_str().ok_or(Missing)?.to_owned(),
        Some("mygo/mcp")=>{
            let doc:V=serde_json::from_str(string(e,"text")?).map_err(|_|Invalid)?;
            json!({"service":e["name"],"description":doc["description"],"tools":doc["tools"]}).to_string()
        }
        Some("mygo/annotations")=>string(e,"text")?.to_owned(),
        _=>json!({"name":e["name"],"type":e["extType"],"kind":e["kind"],"bytes":e["length"],"excerpt":"metadata only"}).to_string()
    })
}
