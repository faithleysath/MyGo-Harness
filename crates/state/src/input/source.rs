use super::*;
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

const MAX_OBS: usize = 256;
const MAX_PENDING_MATERIAL: usize = 2 * 1024 * 1024;

pub(super) struct Base {
    pub head: Option<MessageId>,
    pub inbox: Vec<InboxId>,
    pub end: i64,
    pub subscriptions: Vec<(String, String, bool)>,
}

impl Base {
    pub fn skills_muted(&self) -> bool {
        self.subscriptions
            .iter()
            .any(|(kind, id, muted)| kind == "skills_catalog" && id == "/skills" && *muted)
    }
}

#[derive(PartialEq)]
pub(super) struct Target {
    pub settings: Settings,
    pub url: String,
}

pub(super) fn target(conn: &Connection, bid: BranchId) -> Result<Target> {
    let (model_id, provider_id, model, effort, cache_ttl, max_output_tokens, url) = conn.prepare_cached(
        "SELECT m.id,m.provider_id,m.model_key,b.reasoning_effort,b.cache_ttl,m.max_output_tokens,p.base_url
         FROM branches b JOIN llm_models m ON m.id=b.model_id JOIN llm_providers p ON p.id=m.provider_id
         WHERE b.id=? AND b.deleted=0 AND m.archived_at IS NULL AND p.archived_at IS NULL",
    )?.query_row([bid], |r| Ok((r.get::<_,ModelId>(0)?,r.get::<_,ProviderId>(1)?,r.get::<_,String>(2)?,
                                 r.get::<_,Option<String>>(3)?,r.get::<_,Option<String>>(4)?,r.get(5)?,r.get(6)?)))
        .optional()?.ok_or_else(||Error::conflict("model or provider unavailable"))?;
    let (modalities, protocol) = crate::catalog::validate_model_selection(
        conn,
        model_id,
        effort.as_deref(),
        cache_ttl.as_deref(),
    )?;
    let prev_cache_end = if protocol == Protocol::AnthropicMessages {
        conn.prepare_cached("SELECT r.input_end_position FROM runs r
            JOIN branch_context c ON c.branch_id=r.branch_id AND c.position=r.input_end_position AND c.message_id=r.input_head_message_id
            WHERE r.branch_id=? AND r.outcome='ok' AND r.model_id=? ORDER BY r.id DESC LIMIT 1")?
            .query_row((bid,model_id), |r| r.get(0)).optional()?
    } else {
        None
    };
    let system_prompt = mygo_model::INSTRUCTIONS.to_owned();
    Ok(Target {
        url,
        settings: Settings {
            model_id,
            provider_id,
            model,
            effort,
            cache_ttl,
            max_output_tokens,
            modalities,
            protocol,
            prev_cache_end,
            system_prompt,
        },
    })
}

pub(super) fn subscriptions(
    conn: &Connection,
    bid: BranchId,
) -> Result<Vec<(String, String, bool)>> {
    // Muted entries are checked at their observation sites. Keep the catalog switch
    // even when all entry slots are occupied.
    let mut stmt = conn.prepare_cached(
        "SELECT target_kind,target_id,muted FROM branch_subscriptions
         WHERE branch_id=? AND (muted=0 OR target_kind='skills_catalog')
         ORDER BY muted,target_kind,target_id LIMIT ?",
    )?;
    let subs = stmt
        .query_map(
            params![bid, crate::graph::MAX_BRANCH_SUBSCRIPTIONS as i64 + 1],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if let Some((kind, id, false)) = subs.get(crate::graph::MAX_BRANCH_SUBSCRIPTIONS) {
        return Err(Error::bad(format!(
            "more than 256 active subscriptions; mute excess targets such as {kind}:{id}"
        )));
    }
    Ok(subs)
}

pub(super) struct Delta {
    pub skill_epoch: Option<i64>,
    pub payload: Value,
    pub observations: Vec<Observation>,
}

fn changed(conn: &Connection, obs: &Observation) -> Result<bool> {
    let id: mygo_types::id::EntryId = obs.target_id.parse().map_err(Error::bad)?;
    let live = conn
        .prepare_cached("SELECT 1 FROM entries WHERE id=? AND deleted=0")?
        .exists([id])?;
    if obs.seen_revision_id == "deleted" {
        return Ok(live);
    }
    if !live || !obs.deps_json.as_array().is_some_and(|x| !x.is_empty()) {
        return Ok(true);
    }
    let deps: Vec<crate::resources::ResourceDependency> =
        serde_json::from_value(obs.deps_json.clone())
            .map_err(|e| Error::internal(format!("invalid stored render dependencies: {e}")))?;
    crate::resources::dependencies_changed(conn, &deps)
}

pub(super) fn source_error(e: Error) -> Error {
    if e.is_not_found() {
        Error::input_changed("source retired")
    } else {
        e
    }
}

// Edits after capture are observed on the next step. A retired source,
// however, can no longer authorize new material.
pub(super) fn check_sources(conn: &Connection, delta: &Delta) -> Result<()> {
    if let Some(epoch) = delta.skill_epoch
        && crate::vfs::SkillCache::epoch(conn)? != epoch
    {
        return Err(Error::input_changed("skill catalog changed"));
    }
    let mut entry = conn.prepare_cached("SELECT 1 FROM entries WHERE id=? AND deleted=0")?;
    let mut revision=conn.prepare_cached("SELECT 1 FROM entry_revisions r JOIN entries e ON e.id=r.entry_id WHERE r.id=? AND e.deleted=0")?;
    for obs in &delta.observations {
        if obs.target_kind != "entry" || obs.seen_revision_id == "deleted" {
            continue;
        }
        if !entry.exists([&obs.target_id])? {
            return Err(Error::input_changed("entry retired"));
        }
        for dep in obs.deps_json.as_array().into_iter().flatten() {
            if dep["target_kind"] == "revision_bytes"
                && !dep["hash"].is_null()
                && !revision.exists([dep["target_id"].as_str().unwrap_or_default()])?
            {
                return Err(Error::input_changed("revision retired"));
            }
        }
    }
    Ok(())
}

struct DeltaContent {
    parts: Vec<Value>,
    bytes: usize,
}
impl DeltaContent {
    fn new() -> Self {
        Self {
            parts: Vec::new(),
            bytes: b"{\"content\":[]}".len(),
        }
    }

    // Charge JSON escaping, metadata and delimiters before committing a part.
    fn try_push(&mut self, part: Value) -> Result<bool> {
        let len = serde_json::to_vec(&part).map_err(invalid_json)?.len()
            + usize::from(!self.parts.is_empty());
        if self.parts.len() == 1024 || self.bytes + len > MAX_PENDING_MATERIAL {
            return Ok(false);
        }
        self.bytes += len;
        self.parts.push(part);
        Ok(true)
    }

    fn extend(&mut self, parts: impl IntoIterator<Item = Value>) -> Result<()> {
        for part in parts {
            if !self.try_push(part)? {
                return Err(Error::bad(
                    "resource material exceeds input byte or part limit",
                ));
            }
        }
        Ok(())
    }

    fn resource(&mut self, resource: &crate::resources::RenderedResource) -> Result<()> {
        let mut parts = resource.content_parts();
        // The renderer supplies the leading text followed by each media's own revision handle.
        let text = parts
            .first_mut()
            .and_then(|p| p.get_mut("text"))
            .ok_or_else(|| Error::internal("resource renderer returned no text part"))?;
        *text = Value::String(format!(
            "<context_delta entry_id=\"{}\">\n{}\n</context_delta>",
            resource.entry_id, resource.text
        ));
        self.extend(parts)
    }
}

#[derive(Default)]
pub(super) struct Materials {
    pub witnesses: Vec<Observation>,
    pub delta: Option<Delta>,
}

pub(super) fn resources(
    conn: &Connection,
    bid: BranchId,
    base: &Base,
    skills: Option<&crate::vfs::SkillCatalog>,
) -> Result<Materials> {
    let mut known = BTreeMap::new();
    let mut observation_budget = MAX_INPUT_BYTES;
    let mut stmt=conn.prepare_cached("SELECT target_kind,target_id,seen_revision_id,deps_json,comments_hash FROM branch_observations o WHERE branch_id=?1 AND NOT EXISTS(SELECT 1 FROM branch_subscriptions s WHERE s.branch_id=o.branch_id AND s.target_kind=o.target_kind AND s.target_id=o.target_id AND s.muted=1) AND target_kind IN ('entry','skills_catalog') ORDER BY target_kind,target_id LIMIT 257")?;
    let mut rows = stmt.query([bid])?;
    let mut skills_seen = None;
    while let Some(r) = rows.next()? {
        observation_budget = observation_budget
            .checked_sub(
                r.get_ref(3)?
                    .as_bytes()
                    .map_err(rusqlite::Error::from)?
                    .len(),
            )
            .ok_or_else(|| Error::bad("observations exceed input budget"))?;
        let obs = Observation {
            target_kind: r.get(0)?,
            target_id: r.get(1)?,
            seen_revision_id: r.get(2)?,
            deps_json: r.get(3)?,
            comments_hash: r.get(4)?,
        };
        if obs.target_kind == "skills_catalog" {
            skills_seen = Some(obs.seen_revision_id);
        } else {
            known.insert(obs.target_id.clone(), Some(obs));
        }
    }
    for (kind, id, muted) in &base.subscriptions {
        if kind == "entry" && !muted {
            known.entry(id.clone()).or_insert(None);
        }
    }
    // The inbox is folded into the input in delivery order. This prevents a pending tool
    // observation from rewinding a newer watermark when consumption finally commits.
    let mut read=conn.prepare_cached("SELECT observations_json FROM inbox WHERE branch_id=? AND id=? AND withdrawn=0 AND consumed_by_message_id IS NULL")?;
    let mut muted = conn.prepare_cached("SELECT 1 FROM branch_subscriptions WHERE branch_id=? AND target_kind='entry' AND target_id=? AND muted=1")?;
    for id in &base.inbox {
        let data: String = read.query_row((bid, id), |r| r.get(0))?;
        observation_budget = observation_budget
            .checked_sub(data.len())
            .ok_or_else(|| Error::bad("observations exceed input budget"))?;
        let observed: Vec<Observation> = serde_json::from_str(&data).map_err(invalid_json)?;
        for obs in observed {
            if obs.target_kind == "entry" && !muted.exists((bid, &obs.target_id))? {
                known.insert(obs.target_id.clone(), Some(obs));
            }
        }
    }
    if let Some(id) = known.keys().nth(MAX_OBS) {
        return Err(Error::bad(format!(
            "too many observed resources for one input; mute excess entries such as {id}"
        )));
    }
    let mut observations = Vec::new();
    let mut witnesses = Vec::new();
    let mut content = DeltaContent::new();
    let mut batch = crate::resources::ReferenceBatch::new(MAX_OBS, MAX_PENDING_MATERIAL);
    for (target, old) in known {
        if let Some(previous) = old
            && !changed(conn, &previous)?
        {
            witnesses.push(previous);
            continue;
        }
        let id = target.parse().map_err(Error::bad)?;
        let obs = match batch.render(conn, id) {
            Ok((rendered, observation)) => {
                content.resource(&rendered)?;
                observation
            }
            Err(e) if e.is_not_found() => {
                let text = format!("<context_delta entry_id=\"{id}\" status=\"deleted\"/>");
                content.extend([json!({"type":"text","text":text})])?;
                Observation {
                    target_kind: "entry".into(),
                    target_id: target,
                    seen_revision_id: "deleted".into(),
                    deps_json: json!([]),
                    comments_hash: String::new(),
                }
            }
            Err(e) => return Err(e),
        };
        witnesses.push(obs.clone());
        observations.push(obs);
    }
    let mut skill_epoch = None;
    if let Some(skills) = skills
        && skills_seen.as_deref() != Some(&skills.fingerprint)
        && (skills_seen.is_some() || !skills.skills.is_empty() || !skills.conflicts.is_empty())
    {
        let mut text = String::from("<skills_catalog>\n");
        use std::fmt::Write;
        for issue in &skills.conflicts {
            writeln!(
                &mut text,
                "- Unavailable: {} ({}): {}",
                issue.path, issue.entry_id, issue.reason
            )
            .unwrap();
        }
        for skill in &skills.skills {
            writeln!(
                &mut text,
                "- {} ({}): {}",
                skill.name, skill.path, skill.description
            )
            .unwrap();
        }
        text.push_str("</skills_catalog>");
        // The catalog is optional. Only advance its watermark if it fits.
        if content.try_push(json!({"type":"text","text":text}))? {
            skill_epoch = Some(skills.epoch);
            observations.push(Observation {
                target_kind: "skills_catalog".into(),
                target_id: "/skills".into(),
                seen_revision_id: skills.fingerprint.clone(),
                deps_json: json!([]),
                comments_hash: String::new(),
            });
        }
    }
    Ok(Materials {
        witnesses,
        delta: (!content.parts.is_empty()).then(|| Delta {
            skill_epoch,
            payload: Value::Object(serde_json::Map::from_iter([(
                "content".into(),
                Value::Array(content.parts),
            )])),
            observations,
        }),
    })
}

pub(super) type RawRow = (String, String, String, Option<RunId>, bool);
pub(super) fn decode_rows(raw: Vec<RawRow>) -> Result<Vec<SourceRow>> {
    raw.into_iter()
        .map(|(id, mut kind, data, run_id, send)| {
            let mut payload: Value = serde_json::from_str(&data).map_err(invalid_json)?;
            let mut origin = None;
            if kind == "merge_import" {
                let (k, _) = crate::graph::replay_message(&kind, &payload)?;
                kind = k.to_owned();
                origin = payload["source_message_id"].as_str().map(str::to_owned);
                payload = payload["payload"].take();
            }
            Ok(SourceRow {
                id,
                kind,
                payload,
                byte_len: data.len() + 128,
                run_id,
                send,
                origin,
            })
        })
        .collect()
}

type CachedRows = (MessageId, usize, Arc<Vec<SourceRow>>);
static PREFIX: Mutex<VecDeque<CachedRows>> = Mutex::new(VecDeque::new());

pub(super) async fn history(
    db: &crate::store::Db,
    bid: BranchId,
    base: &Base,
) -> Result<Arc<Vec<SourceRow>>> {
    let Some(head) = base.head else {
        return Ok(Arc::default());
    };
    if let Some((_, _, rows)) = PREFIX.lock().unwrap().iter().find(|v| v.0 == head) {
        return Ok(rows.clone());
    }
    let mut total = 0;
    let mut after = 0;
    let mut result = Vec::new();
    let end = base.end;
    while after < end {
        let (raw, bytes) = db.call(move |s| {
            let tip: Option<MessageId> = s.conn.prepare_cached(
                "SELECT message_id FROM branch_context WHERE branch_id=? AND position=?",
            )?.query_row((bid, end), |r| r.get(0)).optional()?;
            if tip != Some(head) {
                return Err(Error::input_changed("head"));
            }
            let mut stmt = s.conn.prepare_cached(
                "SELECT m.id,m.kind,m.payload_json,m.run_id,m.send_to_llm
                 FROM branch_context c JOIN messages m ON m.id=c.message_id
                 WHERE c.branch_id=? AND c.position>? AND c.position<=? ORDER BY c.position LIMIT 64",
            )?;
            let mut rows = stmt.query(params![bid, after, end])?;
            let mut batch = Vec::new();
            let mut size = 0;
            while let Some(r) = rows.next()? {
                let payload = r.get_ref(2)?.as_str().map_err(|e| Error::internal(e.to_string()))?;
                let len = payload.len() + 128;
                if total + size + len > MAX_INPUT_BYTES {
                    return Err(Error::bad("model history exceeds input text budget"));
                }
                if !batch.is_empty() && size + len > 256 * 1024 {
                    break;
                }
                size += len;
                batch.push((r.get(0)?, r.get(1)?, payload.to_owned(), r.get(3)?, r.get(4)?));
            }
            Ok((batch, size))
        }).await?;
        if raw.is_empty() {
            return Err(Error::input_changed("incomplete history"));
        }
        total += bytes;
        after += raw.len() as i64;
        result.extend(blocking(move || decode_rows(raw)).await?);
    }
    let rows = Arc::new(result);
    if total <= 2 * 1024 * 1024 {
        let mut cache = PREFIX.lock().unwrap();
        let mut bytes: usize = cache.iter().map(|v| v.1).sum();
        while cache.len() >= 16 || bytes + total > 4 * 1024 * 1024 {
            if let Some(v) = cache.pop_front() {
                bytes -= v.1;
            } else {
                break;
            }
        }
        cache.push_back((head, total, rows.clone()));
    }
    Ok(rows)
}

pub(super) fn pending(conn: &Connection, bid: BranchId, ids: &[InboxId]) -> Result<Vec<RawRow>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut read=conn.prepare_cached("SELECT CASE WHEN kind='user' THEN kind ELSE 'external_event' END,payload_json FROM inbox WHERE branch_id=? AND id=? AND withdrawn=0 AND consumed_by_message_id IS NULL")?;
    let mut total = 0;
    let mut raw = Vec::new();
    for id in ids {
        let (kind, data): (String, String) = read
            .query_row((bid, id), |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?
            .ok_or_else(|| Error::input_changed("inbox"))?;
        total += data.len() + 128;
        if total > MAX_INPUT_BYTES {
            return Err(Error::bad("pending input exceeds input text budget"));
        }
        raw.push((id.to_string(), kind, data, None, true));
    }
    Ok(raw)
}

pub(super) fn media_inputs(
    conn: &Connection,
    parts: &[Part],
) -> Result<(MediaInputs, BTreeSet<[u8; 32]>)> {
    let mut missing = BTreeSet::new();
    let mut media = MediaInputs::default();
    for Part { value: p, .. } in parts {
        media.capture_part(p, || -> Result<_> {
            let reference = crate::media::resolve_replay_part(conn, p).map_err(source_error)?;
            if !blobs::blob_present(conn, &reference.hash, Some(reference.byte_len))? {
                missing.insert(reference.hash);
            }
            let vfs_path = p
                .get("vfs_path")
                .and_then(Value::as_str)
                .filter(|p| crate::vfs::stat(conn, p).ok().flatten().is_some())
                .map(str::to_owned);
            Ok(wire::MediaInput {
                reference,
                vfs_path,
            })
        })?;
    }
    Ok((media, missing))
}
