use super::*;
use mygo_foundation::{id::CommentId, utc::now_ms};

pub fn anchor(e: &V, v: &V) -> Result<V> {
    let mut a = v["anchor"].clone();
    if a.is_null() {
        return Ok(a);
    }
    let kind = string(&a, "kind")?;
    if e["kind"] == "file" && v["targetRevision"] != e["revision"] {
        return Err(Conflict);
    }
    match kind {
        "text_range" => {
            if e["extType"] == "mygo/canvas"
                || e["mime"].as_str().is_some_and(|m| m.starts_with("image/"))
            {
                return Err(Invalid);
            }
            let text = string(e, "text")?;
            let start = a["start"].as_u64().ok_or(Invalid)? as usize;
            let end = a["end"].as_u64().ok_or(Invalid)? as usize;
            if text.get(start..end) != Some(string(&a, "quote")?) {
                return Err(Invalid);
            }
            for (key, slice) in [
                (
                    "prefix",
                    &text[text.ceil_char_boundary(start.saturating_sub(48))..start],
                ),
                (
                    "suffix",
                    &text[end..text.floor_char_boundary((end + 48).min(text.len()))],
                ),
            ] {
                if let Some(raw) = a.get(key) {
                    let s = raw.as_str().ok_or(Invalid)?;
                    if !(if key == "prefix" {
                        text[..start].ends_with(s)
                    } else {
                        text[end..].starts_with(s)
                    }) {
                        return Err(Invalid);
                    }
                } else {
                    a[key] = json!(slice)
                }
            }
        }
        "record_id"
            if e["extType"] == "mygo/branch"
                && a["record_id"]
                    .as_str()
                    .is_some_and(|id| e["activeRecords"].get(id).is_some()) => {}
        "placement_id" if e["extType"] == "mygo/canvas" => {
            let doc: V = serde_json::from_str(string(e, "text")?).map_err(|_| Invalid)?;
            if doc["placements"].get(string(&a, "placement_id")?).is_none() {
                return Err(Missing);
            }
        }
        "region" if string(e, "mime")?.starts_with("image/") => {
            let n = |k: &str| {
                a[k].as_f64()
                    .filter(|n| (0.0..=1.0).contains(n))
                    .ok_or(Invalid)
            };
            let (x, y, w, h) = (n("x")?, n("y")?, n("w")?, n("h")?);
            if x + w > 1.0 || y + h > 1.0 || (w == 0.) != (h == 0.) {
                return Err(Invalid);
            }
        }
        _ if mygo_state::valid_type(kind) => {}
        _ => return Err(Invalid),
    }
    Ok(a)
}
// Include overlapping matches. A lower confidence tier cannot break a tie.
fn relocate(text: &str, a: &V) -> Option<usize> {
    let quote = string(a, "quote").ok()?;
    let pre = a["prefix"].as_str()?;
    let post = a["suffix"].as_str()?;
    let mut best = None;
    let mut score = 0;
    let mut offset = 0;
    while let Some(i) = text[offset..].find(quote) {
        let start = offset + i;
        let left = !pre.is_empty() && text[..start].ends_with(pre);
        let right = !post.is_empty() && text[start + quote.len()..].starts_with(post);
        let rank = 1 + u8::from(left) + u8::from(right);
        if rank > score {
            score = rank;
            best = Some(start)
        } else if rank == score {
            best = None;
            if score == 3 {
                return None;
            }
        }
        offset = text.ceil_char_boundary(start + 1);
    }
    best
}
fn locate(e: &V, c: &mut V, canvas: &V) {
    let a = &c["anchor"];
    if a.is_null() {
        return;
    }
    let changed = c["revision"] != e["revision"];
    let state = match a["kind"].as_str() {
        Some("text_range") if changed => {
            if let Some(start) = e["text"].as_str().and_then(|t| relocate(t, a)) {
                c["range"] = json!({"start":start,"end":start+a["quote"].as_str().unwrap().len()});
                "relocated"
            } else {
                "unresolved"
            }
        }
        Some("record_id")
            if a["record_id"]
                .as_str()
                .is_none_or(|r| e["activeRecords"].get(r).is_none()) =>
        {
            "unresolved"
        }
        Some("region") if changed => "original",
        Some("placement_id")
            if a["placement_id"]
                .as_str()
                .is_none_or(|id| canvas["placements"].get(id).is_none()) =>
        {
            "unresolved"
        }
        Some(k) if k.contains('/') => "custom",
        _ => "exact",
    };
    c["location"] = json!(state)
}
pub(super) fn edit(doc: &mut V, e: &V, v: &V) -> Result<V> {
    let notes = doc.as_object_mut().ok_or(Invalid)?;
    let action = string(v, "action")?;
    let now = now_ms();
    if action == "annotations.list" {
        let canvas = if e["extType"] == "mygo/canvas" {
            serde_json::from_str(string(e, "text")?).map_err(|_| Invalid)?
        } else {
            V::Null
        };
        for c in notes.values_mut() {
            locate(e, c, &canvas)
        }
        return Ok(V::Array(notes.values_mut().map(V::take).collect()));
    }
    let id = if action == "annotations.add" {
        let id = CommentId::new().map_err(|_| Storage)?.to_string();
        let a = anchor(e, v)?;
        let c = json!({"id":id,"revision":e["revision"],"anchor":a,"body":string(v,"body")?,"author":v["author"].as_str().unwrap_or("user"),"status":"open","reply":null,"created_at":now,"updated_at":now});
        notes.insert(id.clone(), c);
        id
    } else {
        let id = string(v, "commentId")?;
        match action {
            "annotations.remove" => {
                notes.remove(id).ok_or(Missing)?;
            }
            "annotations.update" => {
                let c = notes.get_mut(id).ok_or(Missing)?;
                for key in ["status", "body", "reply"] {
                    if v.get(key).is_some() {
                        c[key] = json!(string(v, key)?)
                    }
                }
                if v.get("anchor").is_some() {
                    c["anchor"] = anchor(e, v)?;
                    c["revision"] = e["revision"].clone()
                }
                c["updated_at"] = json!(now);
            }
            _ => return Err(Invalid),
        }
        id.to_owned()
    };
    Ok(json!({"commentId":id}))
}
