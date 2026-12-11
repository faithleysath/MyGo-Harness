use super::*;
use crate::{cluster::gov::LocalCapCeiling, graph::Observation, model::wire::MediaInputs};
use rusqlite::{Connection, OptionalExtension, params};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

const MAX_OBS: usize = 256;
const MAX_PENDING_MATERIAL: usize = 2 * 1024 * 1024;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Base {
    pub head: Option<MessageId>,
    pub inbox: Vec<InboxId>,
    pub end: i64,
    pub model_stamp: String,
    pub extensions_stamp: String,
    pub subscriptions_stamp: String,
    pub skills_stamp: String,
    pub previous: Option<PlanId>,
}

pub(super) struct Baseline {
    pub base: Base,
    pub settings: Settings,
    pub hooks: bool,
    skills: Arc<crate::vfs::SkillCatalog>,
}

pub(super) fn transport_fingerprints(conn: &Connection, id: ModelId) -> Result<(String, String)> {
    let (base,protocol,model):(String,Protocol,String)=conn.prepare_cached("SELECT p.base_url,p.protocol,json_array(m.id,p.id,p.protocol,m.model_key,m.max_output_tokens,m.context_window_tokens,json(m.input_modalities),json(m.reasoning_efforts),json(m.cache_ttls)) FROM llm_models m JOIN llm_providers p ON p.id=m.provider_id WHERE m.id=? AND m.archived_at IS NULL AND p.archived_at IS NULL")?.query_row([id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?.ok_or_else(||Error::conflict("frozen model or provider is unavailable"))?;
    // Store only one-way fingerprints, including the gateway path and any URL query. The
    // endpoint may contain private routing information or credentials and must never reach CAS.
    Ok((digest(&protocol.url(&base))?, digest(&model)?))
}

pub(super) fn baseline(
    conn: &Connection,
    cache: &crate::vfs::SkillCache,
    bid: BranchId,
    ceiling: &LocalCapCeiling,
) -> Result<Baseline> {
    let head = crate::graph::single_head(conn, bid)?;
    let inbox = crate::store::eligible_ids(conn, bid, ceiling)?;
    let end = crate::store::max_context_position(conn, bid)?;
    if inbox.len() > 128 || end < 0 || end as usize + inbox.len() > MAX_ROWS {
        return Err(Error::bad(
            "model input exceeds message limit; checkpoint this branch",
        ));
    }
    let selection = conn.prepare_cached(
        "SELECT m.id,m.provider_id,m.model_key,b.reasoning_effort,b.cache_ttl,m.max_output_tokens,
                json_array(b.selection_ts,m.identity_ts,m.max_output_ts,m.context_window_ts,m.input_modalities_ts,
                           m.reasoning_efforts_ts,m.cache_ttls_ts,m.pricing_ts,p.endpoint_ts,p.protocol_ts)
         FROM branches b JOIN llm_models m ON m.id=b.model_id JOIN llm_providers p ON p.id=m.provider_id
         WHERE b.id=? AND b.deleted=0",
    )?.query_row([bid], |r| Ok((r.get::<_,ModelId>(0)?,r.get::<_,ProviderId>(1)?,r.get::<_,String>(2)?,
                                 r.get::<_,Option<String>>(3)?,r.get::<_,Option<String>>(4)?,r.get::<_,Option<i64>>(5)?,r.get::<_,String>(6)?)))?;
    let (model_id, provider_id, model, effort, cache_ttl, max_output_tokens, versions) = selection;
    let (modalities, protocol) = crate::catalog::validate_model_selection(
        conn,
        model_id,
        effort.as_deref(),
        cache_ttl.as_deref(),
    )?;
    let (endpoint_fingerprint, model_fingerprint) = transport_fingerprints(conn, model_id)?;
    let model_stamp = digest(&(
        &endpoint_fingerprint,
        &model_fingerprint,
        &effort,
        &cache_ttl,
        &versions,
    ))?;
    let previous:Option<(PlanId,Option<i64>)>=conn.prepare_cached("SELECT plan_id,input_end_position FROM runs WHERE branch_id=? AND outcome='ok' ORDER BY id DESC LIMIT 1")?.query_row([bid],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let prev_cache_end = previous.and_then(|p| p.1).filter(|p| *p > 0 && *p <= end);
    let mut system_prompt = crate::model::INSTRUCTIONS.to_owned();
    let mut system_sources =
        vec![json!({"source":"builtin","offset":0,"byte_len":system_prompt.len()})];
    let mut ext_deps = Vec::new();
    let mut hooks = false;
    for ext in crate::extensions::registry::resolve_branch_extensions(conn, bid, ceiling)? {
        if let Some(prompt) = ext
            .manifest
            .static_system_prompt
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if system_prompt.len() + prompt.len() + 2 > MAX_PENDING_MATERIAL {
                return Err(Error::bad("system prompt exceeds plan budget"));
            }
            system_prompt.push_str("\n\n");
            system_sources.push(json!({"source":ext.id,"content_hash":ext.actual_hash,"offset":system_prompt.len(),"byte_len":prompt.len()}));
            system_prompt.push_str(prompt);
        }
        hooks |= ext.manifest.entry.hooks.is_some()
            && (ext.has_perm("hooks.context") || ext.has_perm("hooks.lifecycle"));
        let mut perms: Vec<_> = ext.effective_perms.into_iter().collect();
        perms.sort_unstable();
        ext_deps.push((ext.id, ext.actual_hash, digest(&ext.config)?, perms));
    }
    let extensions_stamp = digest(&ext_deps)?;
    let mut sub=conn.prepare_cached("SELECT target_kind,target_id,muted FROM branch_subscriptions WHERE branch_id=? ORDER BY target_kind,target_id LIMIT ?")?;
    let subs = sub
        .query_map(
            params![bid, crate::graph::MAX_BRANCH_SUBSCRIPTIONS as i64 + 1],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if subs.len() > crate::graph::MAX_BRANCH_SUBSCRIPTIONS {
        return Err(Error::bad("too many subscriptions for one input plan"));
    }
    let subscriptions_stamp = digest(&subs)?;
    let skills = cache.get(conn)?;
    let skills_stamp = skills.fingerprint.clone();
    let settings = Settings {
        model_id,
        provider_id,
        endpoint_fingerprint,
        model_fingerprint,
        model,
        protocol,
        effort,
        cache_ttl,
        max_output_tokens,
        modalities,
        system_prompt,
        system_sources,
        prev_cache_end,
    };
    Ok(Baseline {
        base: Base {
            head,
            inbox,
            end,
            model_stamp,
            extensions_stamp,
            subscriptions_stamp,
            skills_stamp,
            previous: previous.map(|p| p.0),
        },
        settings,
        hooks,
        skills,
    })
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Delta {
    pub payload: Value,
    pub observations: Vec<Observation>,
}

fn changed(conn: &Connection, obs: &Observation) -> Result<bool> {
    let id: crate::id::EntryId = obs.target_id.parse().map_err(Error::bad)?;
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

pub(super) fn witnesses_current(conn: &Connection, observed: &[Observation]) -> Result<bool> {
    for obs in observed {
        if changed(conn, obs)? {
            return Ok(false);
        }
    }
    Ok(true)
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

    fn extend(&mut self, parts: impl IntoIterator<Item = Value>) -> Result<()> {
        for part in parts {
            // Charge the actual JSON metadata, escaping and delimiters, including repeated media slots.
            if self.parts.len() == 1024 {
                return Err(Error::bad(
                    "resource material exceeds the message part limit",
                ));
            }
            let len = serde_json::to_vec(&part).map_err(invalid_json)?.len();
            self.bytes += len + usize::from(!self.parts.is_empty());
            if self.bytes > MAX_PENDING_MATERIAL {
                return Err(Error::bad("resource material exceeds plan byte budget"));
            }
            self.parts.push(part);
        }
        Ok(())
    }

    fn resource(
        &mut self,
        resource: &crate::resources::RenderedResource,
    ) -> Result<std::ops::Range<usize>> {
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
        let start = self.parts.len();
        self.extend(parts)?;
        Ok(start..self.parts.len())
    }
}

pub(super) struct Formatter {
    span: std::ops::Range<usize>,
    observation: usize,
    witness: usize,
    resource: crate::resources::RenderedResource,
}
pub(super) struct Materials {
    pub witnesses: Vec<Observation>,
    pub delta: Option<Delta>,
    pub formatters: Vec<Formatter>,
}

impl Materials {
    pub async fn evaluate(&mut self, app: &App) -> Result<()> {
        let delta = self
            .delta
            .as_mut()
            .ok_or_else(|| Error::internal("missing formatter delta"))?;
        let content = delta
            .payload
            .get_mut("content")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| Error::internal("missing formatter content parts"))?;
        let original_len = content.len();
        let mut original = std::mem::take(content).into_iter();
        let mut consumed = 0;
        let mut evaluated = DeltaContent::new();
        for f in self.formatters.drain(..) {
            if f.span.is_empty() || f.span.start < consumed || f.span.end > original_len {
                return Err(Error::internal("invalid formatter span"));
            }
            evaluated.extend(original.by_ref().take(f.span.start - consumed))?;
            original.nth(f.span.len() - 1);
            consumed = f.span.end;
            let resource = crate::resources::evaluate_resource(app, f.resource)
                .await
                .map_err(|e| {
                    if e.0 == StatusCode::CONFLICT {
                        drift("extension formatter dependencies")
                    } else {
                        e
                    }
                })?;
            evaluated.resource(&resource)?;
            let obs = resource.observation();
            self.witnesses[f.witness] = obs.clone();
            delta.observations[f.observation] = obs;
        }
        evaluated.extend(original)?;
        *content = evaluated.parts;
        Ok(())
    }
}

pub(super) fn resources(
    conn: &Connection,
    bid: BranchId,
    baseline: &Baseline,
) -> Result<Materials> {
    let mut known = BTreeMap::new();
    let mut fresh = std::collections::BTreeSet::new();
    let mut formatters = Vec::new();
    let mut stmt=conn.prepare_cached("SELECT target_kind,target_id,seen_revision_id,deps_json,comments_hash FROM branch_observations o WHERE branch_id=?1 AND NOT EXISTS(SELECT 1 FROM branch_subscriptions s WHERE s.branch_id=o.branch_id AND s.target_kind=o.target_kind AND s.target_id=o.target_id AND s.muted=1) AND target_kind IN ('entry','skills_catalog') ORDER BY target_kind,target_id LIMIT 257")?;
    let mut rows = stmt.query([bid])?;
    let mut skills_seen = None;
    while let Some(r) = rows.next()? {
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
    let mut sub=conn.prepare_cached("SELECT target_id FROM branch_subscriptions WHERE branch_id=? AND target_kind='entry' AND muted=0 LIMIT ?")?;
    for id in sub.query_map(
        params![bid, crate::graph::MAX_BRANCH_SUBSCRIPTIONS as i64 + 1],
        |r| r.get::<_, String>(0),
    )? {
        known.entry(id?).or_insert(None);
    }
    // The inbox is folded into the preview in delivery order. This prevents a pending tool
    // observation from rewinding a newer watermark when consumption finally commits.
    let mut read=conn.prepare_cached("SELECT observations_json FROM inbox WHERE branch_id=? AND id=? AND withdrawn=0 AND consumed_by_message_id IS NULL")?;
    let mut muted=conn.prepare_cached("SELECT 1 FROM branch_subscriptions WHERE branch_id=? AND target_kind='entry' AND target_id=? AND muted=1")?;
    if let Some(head) = baseline.base.head {
        let observed:Option<String>=conn.prepare_cached("SELECT observations_json FROM messages WHERE id=? AND kind IN ('user','tool_result')")?.query_row([head],|r|r.get(0)).optional()?;
        if let Some(raw) = observed {
            for obs in serde_json::from_str::<Vec<Observation>>(&raw).map_err(invalid_json)? {
                fresh.insert(obs.target_id);
            }
        }
    }
    for id in &baseline.base.inbox {
        let data: String = read.query_row((bid, id), |r| r.get(0))?;
        let observed: Vec<Observation> = serde_json::from_str(&data).map_err(invalid_json)?;
        for obs in observed {
            if obs.target_kind == "entry" && !muted.exists((bid, &obs.target_id))? {
                fresh.insert(obs.target_id.clone());
                known.insert(obs.target_id.clone(), Some(obs));
            }
        }
    }
    if known.len() > MAX_OBS {
        return Err(Error::bad("too many observed resources for one input plan"));
    }
    let mut observations = Vec::new();
    let mut witnesses = Vec::new();
    let mut content = DeltaContent::new();
    let mut batch = crate::resources::ReferenceBatch::new(MAX_OBS, MAX_PENDING_MATERIAL);
    for (target, old) in known {
        if let Some(previous) = old
            && !changed(conn, &previous)?
        {
            let formatter = fresh.contains(&target)
                && conn
                    .prepare_cached(
                        "SELECT 1 FROM entries WHERE id=? AND kind='ext' AND deleted=0",
                    )?
                    .exists([&target])?;
            if !formatter {
                witnesses.push(previous);
                continue;
            }
        }
        let id = target.parse().map_err(Error::bad)?;
        let obs = match batch.render(conn, id) {
            Ok((rendered, observation)) => {
                let span = content.resource(&rendered)?;
                if rendered.status == "estimated" {
                    formatters.push(Formatter {
                        span,
                        observation: observations.len(),
                        witness: witnesses.len(),
                        resource: rendered,
                    });
                }
                observation
            }
            Err(e) if e.0 == StatusCode::NOT_FOUND => {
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
    if skills_seen.as_deref() != Some(&baseline.base.skills_stamp)
        && (skills_seen.is_some()
            || !baseline.skills.skills.is_empty()
            || !baseline.skills.conflicts.is_empty())
    {
        let mut text = String::from("<skills_catalog>\n");
        use std::fmt::Write;
        for issue in &baseline.skills.conflicts {
            writeln!(
                &mut text,
                "- Unavailable: {} ({}): {}",
                issue.path, issue.entry_id, issue.reason
            )
            .unwrap();
        }
        for skill in &baseline.skills.skills {
            writeln!(
                &mut text,
                "- {} ({}): {}",
                skill.name, skill.path, skill.description
            )
            .unwrap();
            if content.bytes + text.len() > MAX_PENDING_MATERIAL {
                return Err(Error::bad("skill catalog exceeds plan byte budget"));
            }
        }
        text.push_str("</skills_catalog>");
        content.extend([json!({"type":"text","text":text})])?;
        observations.push(Observation {
            target_kind: "skills_catalog".into(),
            target_id: "/skills".into(),
            seen_revision_id: baseline.base.skills_stamp.clone(),
            deps_json: json!([]),
            comments_hash: String::new(),
        });
    }
    Ok(Materials {
        witnesses,
        delta: (!content.parts.is_empty()).then(|| Delta {
            payload: Value::Object(serde_json::Map::from_iter([(
                "content".into(),
                Value::Array(content.parts),
            )])),
            observations,
        }),
        formatters,
    })
}

type RawRow = (String, String, String, Option<RunId>, bool);
fn decode_rows(raw: Vec<RawRow>) -> Result<Vec<SourceRow>> {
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
                return Err(drift("head"));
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
                    return Err(Error::bad("model history exceeds plan text budget; checkpoint this branch"));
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
            return Err(drift("incomplete history"));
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

pub(super) fn pending(conn: &Connection, bid: BranchId, ids: &[InboxId]) -> Result<Vec<SourceRow>> {
    let mut read=conn.prepare_cached("SELECT kind,payload_json FROM inbox WHERE branch_id=? AND id=? AND withdrawn=0 AND consumed_by_message_id IS NULL")?;
    let mut total = 0;
    let mut raw = Vec::new();
    for id in ids {
        let (kind, data): (String, String) = read
            .query_row((bid, id), |r| Ok((r.get(0)?, r.get(1)?)))
            .optional()?
            .ok_or_else(|| drift("inbox"))?;
        total += data.len() + 128;
        if total > MAX_INPUT_BYTES {
            return Err(Error::bad("pending input exceeds plan text budget"));
        }
        raw.push((id.to_string(), kind, data, None, true));
    }
    decode_rows(raw)
}

pub(super) fn media_inputs(conn: &Connection, parts: &[Value]) -> Result<MediaInputs> {
    let mut media = MediaInputs::default();
    for p in parts {
        media.capture_part(conn, p)?;
    }
    Ok(media)
}
