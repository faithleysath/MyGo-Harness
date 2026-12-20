use super::*;
use mygo_foundation::id::{LinkId, PlacementId};
pub(super) fn context(e: &V) -> Result<String> {
    let data: V = serde_json::from_str(string(e, "text")?).map_err(|_| Invalid)?;
    let mut cards = vec![];
    if let Some(items) = data["placements"].as_object() {
        for (id, p) in items {
            cards.push(json!({"placement_id":id,"target":p["target"],"x":p["x"],"y":p["y"],"w":p["w"],"h":p["h"]}));
        }
    }
    Ok(json!({"placements":cards}).to_string())
}
pub(super) fn edit(doc: &mut V, source: &V, v: &V) -> Result<V> {
    let action = string(v, "action")?;
    let id = match action {
        "place" => {
            let id = PlacementId::new().map_err(|_| Storage)?.to_string();
            doc["placements"][&id] = json!({"target":source["entryId"],"x":v["x"],"y":v["y"],"w":v.get("w").cloned().unwrap_or(json!(210)),"h":v.get("h").cloned().unwrap_or(json!(112))});
            id
        }
        "move" | "remove" => {
            let id = string(v, "placementId")?;
            let cards = doc["placements"].as_object_mut().ok_or(Invalid)?;
            if action == "remove" {
                cards.remove(id).ok_or(Missing)?;
                doc["links"]
                    .as_object_mut()
                    .ok_or(Invalid)?
                    .retain(|_, l| l["from"] != id && l["to"] != id);
            } else {
                let p = cards.get_mut(id).ok_or(Missing)?;
                for k in ["x", "y", "w", "h"] {
                    if let Some(n) = v.get(k) {
                        p[k] = n.clone()
                    }
                }
            }
            id.to_owned()
        }
        "link" => {
            let id = LinkId::new().map_err(|_| Storage)?.to_string();
            doc["links"][&id] = json!({"from":string(v,"from")?,"to":string(v,"to")?,"label":v["label"].as_str().unwrap_or("")});
            return Ok(json!({"linkId":id}));
        }
        "unlink" => {
            let id = string(v, "linkId")?;
            doc["links"]
                .as_object_mut()
                .ok_or(Invalid)?
                .remove(id)
                .ok_or(Missing)?;
            return Ok(json!({"linkId":id}));
        }
        _ => return Err(Invalid),
    };
    Ok(json!({"placementId":id}))
}
