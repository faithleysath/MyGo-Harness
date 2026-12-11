use std::fmt::Write as _;

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    comments, entry_heads, ext,
    references::{self, Reference},
};
use crate::{
    App, Error, Result,
    blobs::{self, BlobSource, ResolvedBlobRef},
    id::{EntryId, RevisionId},
    principal::LOCAL_PRINCIPAL,
    vfs,
};

const TEXT_PREFIX: usize = 48 * 1024;
const DIRECTORY_LIMIT: usize = 48;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EntryState {
    name: String,
    kind: String,
    place_ts: String,
    meta_ts: String,
    heads: Vec<RevisionId>,
    #[serde(default)]
    heads_truncated: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtensionState {
    content_hash: String,
    enabled: bool,
    hlc_ts: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "target_kind", rename_all = "snake_case")]
pub enum ResourceDependency {
    Entry {
        target_id: EntryId,
        state: Option<EntryState>,
    },
    Heads {
        target_id: EntryId,
        heads: Vec<RevisionId>,
        #[serde(default)]
        heads_truncated: bool,
    },
    Directory {
        target_id: EntryId,
        fingerprint: String,
    },
    VfsPath {
        target_id: String,
        entry_id: Option<EntryId>,
    },
    RevisionBytes {
        target_id: RevisionId,
        hash: Option<String>,
        local_present: bool,
    },
    Extension {
        target_id: String,
        state: Option<ExtensionState>,
    },
    Comments {
        target_id: EntryId,
        fingerprint: String,
    },
}

#[derive(Debug, Serialize)]
pub struct RenderedMedia {
    pub revision_id: RevisionId,
    pub reference: ResolvedBlobRef,
}

#[derive(Debug, Serialize)]
pub struct RenderedResource {
    pub entry_id: EntryId,
    pub revision_id: Option<RevisionId>,
    pub text: String,
    pub media_refs: Vec<RenderedMedia>,
    pub dependencies: Vec<ResourceDependency>,
    pub comments_hash: String,
    pub status: &'static str,
}

pub(crate) struct ReferenceBatch {
    ids: Vec<EntryId>,
    limit: usize,
    remaining_bytes: usize,
}

impl ReferenceBatch {
    pub fn new(limit: usize, bytes: usize) -> Self {
        Self {
            ids: Vec::new(),
            limit,
            remaining_bytes: bytes,
        }
    }

    pub fn add(&mut self, id: EntryId) -> Result<()> {
        if !self.ids.contains(&id) {
            if self.ids.len() == self.limit {
                return Err(Error::bad("too many resource references"));
            }
            self.ids.push(id);
        }
        Ok(())
    }

    pub fn scan(&mut self, conn: &Connection, text: &str) -> Result<()> {
        if text.contains("entry://") || text.contains("vfs://") {
            for id in references::extract_references(conn, text)? {
                self.add(id)?;
            }
        }
        Ok(())
    }

    pub fn take_ids(&mut self) -> Vec<EntryId> {
        std::mem::take(&mut self.ids)
    }

    pub fn render(
        &mut self,
        conn: &Connection,
        id: EntryId,
    ) -> Result<(RenderedResource, crate::graph::Observation)> {
        let resource = render_resource(conn, id, None)?;
        let observation = resource.observation();
        let size = serde_json::to_vec(&observation)
            .map_err(|e| Error::internal(e.to_string()))?
            .len();
        self.remaining_bytes = self
            .remaining_bytes
            .checked_sub(size + resource.text.len())
            .ok_or_else(|| Error::bad("referenced resources exceed byte budget"))?;
        Ok((resource, observation))
    }
}

impl RenderedResource {
    pub fn observation(&self) -> crate::graph::Observation {
        crate::graph::Observation {
            target_kind: "entry".into(),
            target_id: self.entry_id.to_string(),
            seen_revision_id: self
                .revision_id
                .map_or_else(String::new, |id| id.to_string()),
            deps_json: json!(self.dependencies),
            comments_hash: self.comments_hash.clone(),
        }
    }

    pub fn content_parts(&self) -> Vec<Value> {
        let mut parts = Vec::with_capacity(self.media_refs.len() + 1);
        parts.push(json!({"type":"text","text":self.text}));
        for media in &self.media_refs {
            let mime = &media.reference.mime_type;
            let kind = media_family(mime).unwrap_or("file");
            parts.push(json!({"type":kind,"source":BlobSource::revision(media.revision_id)}));
        }
        parts
    }

    fn record(&mut self, dependency: ResourceDependency) {
        if !self.dependencies.contains(&dependency) {
            self.dependencies.push(dependency);
        }
    }
}

pub fn file_read_observation(
    entry_id: EntryId,
    revision_id: RevisionId,
    heads: &[RevisionId],
    heads_truncated: bool,
) -> crate::graph::Observation {
    crate::graph::Observation {
        target_kind: "entry".into(),
        target_id: entry_id.to_string(),
        seen_revision_id: revision_id.to_string(),
        deps_json: json!([ResourceDependency::Heads {
            target_id: entry_id,
            heads: heads.to_vec(),
            heads_truncated
        }]),
        comments_hash: String::new(),
    }
}

fn entry_state(conn: &Connection, id: EntryId) -> Result<Option<EntryState>> {
    let state = conn
        .prepare_cached("SELECT name,kind,place_ts,meta_ts FROM entries WHERE id=?1 AND deleted=0")?
        .query_row([id], |r| {
            Ok(EntryState {
                name: r.get(0)?,
                kind: r.get(1)?,
                place_ts: r.get(2)?,
                meta_ts: r.get(3)?,
                heads: vec![],
                heads_truncated: false,
            })
        })
        .optional()?;
    state
        .map(|mut state| {
            if state.kind != "dir" {
                (state.heads, state.heads_truncated) = entry_heads(conn, id)?;
            }
            Ok(state)
        })
        .transpose()
}

fn extension_state(conn: &Connection, id: &str) -> Result<Option<ExtensionState>> {
    Ok(conn
        .prepare_cached(
            "SELECT content_hash,enabled,hlc_ts FROM extensions WHERE id=?1 AND deleted=0",
        )?
        .query_row([id], |r| {
            Ok(ExtensionState {
                content_hash: r.get(0)?,
                enabled: r.get(1)?,
                hlc_ts: r.get(2)?,
            })
        })
        .optional()?)
}

type DirectoryMember = (EntryId, String, String);
fn directory_members(
    conn: &Connection,
    id: EntryId,
) -> Result<(Vec<DirectoryMember>, bool, String)> {
    let mut members = vfs::directory_member_page(conn, Some(id), None, DIRECTORY_LIMIT + 1)?;
    let more = members.len() > DIRECTORY_LIMIT;
    members.truncate(DIRECTORY_LIMIT);
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"mygo/directory-members/2");
    for (id, name, _) in &members {
        hasher.update(id.as_str().as_bytes());
        hasher.update(name.as_bytes());
        hasher.update(b"\0");
    }
    hasher.update(&[u8::from(more)]);
    Ok((members, more, hasher.finalize().to_hex().to_string()))
}

// The trusted revision handle is resolved before inspecting local bytes. A missing owner or
// pending blob_refs row is observable, so delivery of the missing metadata can cause a delta.
fn byte_source(
    conn: &Connection,
    id: RevisionId,
) -> Result<(Option<ResolvedBlobRef>, ResourceDependency)> {
    let reference = match blobs::resolve_source(conn, &BlobSource::revision(id), LOCAL_PRINCIPAL) {
        Ok(reference) => Some(reference),
        Err(error) if error.0 == axum::http::StatusCode::NOT_FOUND => None,
        Err(error) => return Err(error),
    };
    let local_present = if let Some(r) = &reference {
        blobs::blob_present(conn, &r.hash, Some(r.byte_len))?
    } else {
        false
    };
    let dependency = ResourceDependency::RevisionBytes {
        target_id: id,
        hash: reference.as_ref().map(|r| blobs::hex_encode(&r.hash)),
        local_present,
    };
    Ok((reference, dependency))
}

pub fn dependencies_changed(
    conn: &Connection,
    dependencies: &[ResourceDependency],
) -> Result<bool> {
    if dependencies.len() > 256 {
        return Err(Error::bad("resource dependency set exceeds 256 reads"));
    }
    for dependency in dependencies {
        let changed = match dependency {
            ResourceDependency::Entry { target_id, state } => {
                entry_state(conn, *target_id)?.as_ref() != state.as_ref()
            }
            ResourceDependency::Heads {
                target_id,
                heads,
                heads_truncated,
            } => {
                let (current, truncated) = entry_heads(conn, *target_id)?;
                current != *heads
                    || truncated != *heads_truncated
                    || !conn
                        .prepare_cached("SELECT 1 FROM entries WHERE id=?1 AND deleted=0")?
                        .exists([target_id])?
            }
            ResourceDependency::Directory {
                target_id,
                fingerprint,
            } => match directory_members(conn, *target_id) {
                Ok((_, _, current)) => current != *fingerprint,
                Err(e) if e.0 == axum::http::StatusCode::NOT_FOUND => true,
                Err(e) => return Err(e),
            },
            ResourceDependency::VfsPath {
                target_id,
                entry_id,
            } => vfs::resolve_entry_id(conn, target_id)? != *entry_id,
            ResourceDependency::RevisionBytes { target_id, .. } => {
                byte_source(conn, *target_id)?.1 != *dependency
            }
            ResourceDependency::Extension { target_id, state } => {
                extension_state(conn, target_id)?.as_ref() != state.as_ref()
            }
            ResourceDependency::Comments {
                target_id,
                fingerprint,
            } => comments::current_fingerprint(conn, *target_id)? != *fingerprint,
        };
        if changed {
            return Ok(true);
        }
    }
    Ok(false)
}

fn clip(text: &str, limit: usize) -> &str {
    &text[..text.floor_char_boundary(limit)]
}

fn media_family(mime: &str) -> Option<&str> {
    let (family, _) = mime.split_once('/')?;
    matches!(family, "image" | "audio" | "video").then_some(family)
}

fn is_text(name: &str, mime: &str) -> bool {
    let mime = mime.split(';').next().unwrap_or(mime);
    name.to_ascii_lowercase().ends_with(".md")
        || mime.starts_with("text/")
        || mime.ends_with("+json")
        || mime.ends_with("+xml")
        || matches!(
            mime,
            "application/json"
                | "application/xml"
                | "application/javascript"
                | "application/toml"
                | "application/yaml"
        )
}

fn head_summary(state: &EntryState) -> String {
    match state.heads.as_slice() {
        [] => "no revision".into(),
        [one] => one.to_string(),
        heads => format!(
            "{}{} heads ({})",
            heads.len(),
            if state.heads_truncated { "+" } else { "" },
            heads
                .iter()
                .map(RevisionId::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn add_media(out: &mut RenderedResource, revision: RevisionId, reference: ResolvedBlobRef) {
    if !out
        .media_refs
        .iter()
        .any(|media| media.revision_id == revision)
    {
        out.media_refs.push(RenderedMedia {
            revision_id: revision,
            reference,
        });
    }
}

fn render_file(
    conn: &Connection,
    out: &mut RenderedResource,
    state: &EntryState,
    revision: RevisionId,
) -> Result<()> {
    let (source, dependency) = byte_source(conn, revision)?;
    let available = matches!(
        &dependency,
        ResourceDependency::RevisionBytes {
            local_present: true,
            ..
        }
    );
    out.record(dependency);
    let Some(source) = source else {
        out.text.push_str("[Revision byte reference unavailable]\n");
        return Ok(());
    };
    let _ = writeln!(out.text, "{} ({} bytes)", source.mime_type, source.byte_len);
    if !is_text(&state.name, &source.mime_type) {
        if !available {
            out.text.push_str("[File bytes unavailable locally]\n");
        }
        add_media(out, revision, source);
        return Ok(());
    }
    let Some((bytes, truncated)) = blobs::read_prefix(conn, &source.hash, TEXT_PREFIX)? else {
        out.text.push_str("[File bytes unavailable locally]\n");
        return Ok(());
    };
    let body = match std::str::from_utf8(&bytes) {
        Ok(text) => text,
        Err(err) if truncated && err.error_len().is_none() => {
            std::str::from_utf8(&bytes[..err.valid_up_to()]).expect("valid UTF-8 prefix")
        }
        Err(_) => {
            out.text.push_str("[File content is not valid UTF-8]\n");
            return Ok(());
        }
    };
    out.text.push('\n');
    out.text.push_str(body);
    if truncated {
        out.text.push_str("\n[File content truncated at 48 KiB]\n");
    }
    let (refs, more) = references::scan(body);
    render_links(conn, out, refs, more)
}

fn render_links(
    conn: &Connection,
    out: &mut RenderedResource,
    refs: Vec<Reference>,
    more: bool,
) -> Result<()> {
    if !refs.is_empty() {
        out.text.push_str("\n\nReferenced resources:\n");
    }
    for reference in refs {
        let (target, label) = match reference {
            Reference::Entry(id) => (Some(id), format!("entry://{id}")),
            Reference::Path(path) => {
                let id = vfs::resolve_entry_id(conn, &path)?;
                let label = format!("vfs://{}", clip(&path, 320));
                out.record(ResourceDependency::VfsPath {
                    target_id: path,
                    entry_id: id,
                });
                (id, label)
            }
        };
        let Some(id) = target else {
            let _ = writeln!(out.text, "- {label} [unresolved]");
            continue;
        };
        let state = entry_state(conn, id)?;
        if let Some(state) = &state {
            let _ = writeln!(
                out.text,
                "- {label} — {} [{} {}] {}",
                state.name,
                state.kind,
                id,
                head_summary(state)
            );
            if state.kind == "file"
                && let [rev] = state.heads.as_slice()
            {
                let (source, dependency) = byte_source(conn, *rev)?;
                out.record(dependency);
                if let Some(source) = source
                    && (media_family(&source.mime_type).is_some()
                        || source.mime_type == "application/pdf")
                {
                    add_media(out, *rev, source);
                }
            }
        } else {
            let _ = writeln!(out.text, "- {label} [unresolved]");
        }
        out.record(ResourceDependency::Entry {
            target_id: id,
            state,
        });
    }
    if more {
        out.text
            .push_str("[Additional resource references omitted after 32]\n");
    }
    Ok(())
}

fn render_directory(conn: &Connection, out: &mut RenderedResource) -> Result<()> {
    let (ids, more, fingerprint) = directory_members(conn, out.entry_id)?;
    out.record(ResourceDependency::Directory {
        target_id: out.entry_id,
        fingerprint,
    });
    if ids.is_empty() {
        out.text.push_str("[Empty directory]\n");
    }
    for (id, projected_name, _) in ids {
        let state = entry_state(conn, id)?
            .ok_or_else(|| Error::conflict("directory member disappeared"))?;
        let _ = writeln!(
            out.text,
            "- {} [{} {}] {}",
            projected_name,
            state.kind,
            id,
            head_summary(&state)
        );
        out.record(ResourceDependency::Entry {
            target_id: id,
            state: Some(state),
        });
    }
    if more {
        out.text
            .push_str("[Additional directory entries omitted after 48]\n");
    }
    Ok(())
}

fn render_comments(conn: &Connection, out: &mut RenderedResource) -> Result<()> {
    let rows = comments::open_for_render(conn, out.entry_id)?;
    let fingerprint = comments::rendered_fingerprint(&rows);
    out.comments_hash = fingerprint.clone();
    out.record(ResourceDependency::Comments {
        target_id: out.entry_id,
        fingerprint,
    });
    if rows.is_empty() {
        return Ok(());
    }
    out.text.push_str("\nOpen comments:\n");
    for comment in rows.iter().take(comments::RENDER_LIMIT) {
        let _ = write!(
            out.text,
            "- {} by {} on {}",
            comment.id, comment.author, comment.revision_id
        );
        if Some(comment.revision_id) != out.revision_id {
            out.text.push_str(" [anchored to another revision]");
        }
        if let Some(quote) = comment.anchor.get("quote").and_then(Value::as_str) {
            let _ = write!(
                out.text,
                " (bytes {}..{}, {:?})",
                comment.anchor["byte_start"],
                comment.anchor["byte_end"],
                clip(quote, 256)
            );
        }
        let _ = writeln!(
            out.text,
            ": {}{}",
            clip(&comment.body, 1024),
            if comment.body.len() > 1024 {
                " [truncated]"
            } else {
                ""
            }
        );
    }
    if rows.len() > comments::RENDER_LIMIT {
        out.text.push_str("[Additional open comments omitted]\n");
    }
    Ok(())
}

enum Format<'a> {
    Preview,
    Evaluated(&'a str),
    Unavailable,
}

fn render_ext(
    conn: &Connection,
    out: &mut RenderedResource,
    revision: RevisionId,
    format: Format<'_>,
) -> Result<()> {
    let node = ext::node_at(conn, out.entry_id, revision)?;
    let (ext_id, _) = ext::split_kind(&node.kind)?;
    let package = extension_state(conn, ext_id)?;
    let enabled = package.as_ref().is_some_and(|s| s.enabled);
    let _ = writeln!(out.text, "{} ({})", node.title, node.kind);
    out.record(ResourceDependency::Extension {
        target_id: ext_id.into(),
        state: package,
    });
    let text = match format {
        Format::Evaluated(text) => text.to_owned(),
        Format::Preview | Format::Unavailable => {
            if enabled && matches!(format, Format::Preview) {
                out.status = "estimated";
                out.text.push_str("[Extension formatter pending]\n");
            } else {
                out.text.push_str("[Using stored extension properties]\n");
            }
            serde_json::to_string(&node.props).map_err(|e| Error::internal(e.to_string()))?
        }
    };
    let body = clip(&text, TEXT_PREFIX);
    out.text.push_str(body);
    if body.len() < text.len() {
        out.text
            .push_str("\n[Extension text truncated at 48 KiB]\n");
    }
    let (refs, more) = references::scan(body);
    render_links(conn, out, refs, more)
}

fn render(
    conn: &Connection,
    id: EntryId,
    revision: Option<RevisionId>,
    format: Format<'_>,
) -> Result<RenderedResource> {
    let state =
        entry_state(conn, id)?.ok_or_else(|| Error::not_found(format!("entry not found: {id}")))?;
    let revision = if state.kind == "dir" {
        if revision.is_some() {
            return Err(Error::bad("a directory has no content revision"));
        }
        None
    } else if let Some(rev) = revision {
        if !conn
            .prepare_cached("SELECT 1 FROM entry_revisions WHERE id=?1 AND entry_id=?2")?
            .exists(params![rev, id])?
        {
            return Err(Error::not_found("revision does not belong to this entry"));
        }
        Some(rev)
    } else {
        Some(vfs::single_revision(
            Some(id),
            &state.heads,
            state.heads_truncated,
        )?)
    };
    let mut out = RenderedResource {
        entry_id: id,
        revision_id: revision,
        text: format!("# {}\n", state.name),
        media_refs: vec![],
        dependencies: vec![],
        comments_hash: String::new(),
        status: "ready",
    };
    match (state.kind.as_str(), revision) {
        ("file", Some(rev)) => render_file(conn, &mut out, &state, rev)?,
        ("ext", Some(rev)) => render_ext(conn, &mut out, rev, format)?,
        ("dir", None) => render_directory(conn, &mut out)?,
        _ => return Err(Error::conflict("invalid resource kind or missing revision")),
    }
    out.record(ResourceDependency::Entry {
        target_id: id,
        state: Some(state),
    });
    render_comments(conn, &mut out)?;
    Ok(out)
}

pub fn render_resource(
    conn: &Connection,
    entry_id: EntryId,
    revision_id: Option<RevisionId>,
) -> Result<RenderedResource> {
    render(conn, entry_id, revision_id, Format::Preview)
}

/// Evaluate a formatter only for an actual send/freeze. The hook runs after releasing SQLite,
/// against the pinned node revision. A concurrent change invalidates the result before sealing.
pub async fn evaluate_resource(app: &App, preview: RenderedResource) -> Result<RenderedResource> {
    if preview.status != "estimated" {
        return Ok(preview);
    }
    let id = preview.entry_id;
    let rev = preview
        .revision_id
        .ok_or_else(|| Error::conflict("extension formatter has no pinned revision"))?;
    let node = app.db.call(move |s| ext::node_at(&s.conn, id, rev)).await?;
    let (ext_id, sub_kind) = ext::split_kind(&node.kind)?;
    let formatted = match app
        .extensions
        .run_node_handler(
            app,
            ext_id,
            "format_context",
            sub_kind,
            &node,
            None,
            Value::Null,
        )
        .await
    {
        Ok((result, hash)) => {
            let expected = preview.dependencies.iter().find_map(|dep| match dep {
                ResourceDependency::Extension {
                    target_id,
                    state: Some(s),
                } if target_id == ext_id => Some(&s.content_hash),
                _ => None,
            });
            if expected != Some(&hash) {
                return Err(Error::conflict("extension formatter version changed"));
            }
            result
                .as_str()
                .or_else(|| result.get("text").and_then(Value::as_str))
                .filter(|s| !s.is_empty())
                .map(|s| clip(s, TEXT_PREFIX + 4).to_owned())
        }
        Err(_) => None,
    };
    app.db
        .call(move |s| {
            if dependencies_changed(&s.conn, &preview.dependencies)? {
                return Err(Error::conflict("extension render dependencies changed"));
            }
            let format = formatted
                .as_deref()
                .map_or(Format::Unavailable, Format::Evaluated);
            render(&s.conn, id, Some(rev), format)
        })
        .await
}
