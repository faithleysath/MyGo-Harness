use super::*;
use std::collections::BTreeMap;

pub fn environment(mut scope: V) -> Result<String> {
    let mut skills = BTreeMap::new();
    for item in scope["skills"].as_object().ok_or(Invalid)?.values() {
        let path = item["path"].as_str().ok_or(Invalid)?;
        let doc = item["intro"].as_str();
        let front = doc.unwrap_or("").trim_start_matches('\u{feff}').lines();
        let mut lines = front;
        let mut fields = BTreeMap::new();
        if lines.next() == Some("---") {
            for line in lines.take_while(|l| *l != "---") {
                if let Some((k, v)) = line.split_once(':') {
                    fields.insert(k.trim(), v.trim().trim_matches(['"', '\'']));
                }
            }
        }
        let name = item["meta"]["name"]
            .as_str()
            .or(fields.get("name").copied())
            .or(item["name"].as_str())
            .ok_or(Invalid)?;
        let desc = item["meta"]["description"]
            .as_str()
            .or(fields.get("description").copied())
            .unwrap_or("");
        let depth = path.matches('/').count();
        if let Some((prior, _)) = skills.get(name) {
            if *prior == depth {
                return Err(Conflict);
            }
            if *prior > depth {
                continue;
            }
        }
        skills.insert(name,(depth,json!({"name":name,"description":desc,"path":format!("{path}/SKILL.md"),"available":doc.is_some()})));
    }
    let summaries = skills.into_values().map(|(_, v)| v).collect::<Vec<_>>();
    let rules = scope["rules"].take();
    Ok(format!(
        "[MyGo environment: replaces all earlier rules and skills; later rules override earlier ones. Read skill bodies with fs.read.]\n{}",
        json!({"space":scope["space"],"rules":rules,"skills":summaries})
    ))
}
