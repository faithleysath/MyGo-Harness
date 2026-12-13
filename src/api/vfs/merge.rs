use crate::api::http::{ApiResult, Json};
use crate::api::principal::MediaPrincipal;
use crate::{Error, Result, daemon::App};
use axum::{
    body::Bytes,
    extract::{Path, State},
};
use mygo_state::vfs::{WrittenFile, prepare_file};
use mygo_types::{
    BlobOwnerKind,
    id::{EntryId, RevisionId},
};
use serde::{Deserialize, Serialize};
use serde_json::json;

const MAX_LINES: usize = 65535;
const MAX_DIFF_CELLS: usize = 4 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MergeRequest {
    parent_ids: [RevisionId; 2],
    #[serde(default)]
    allow_conflicts: bool,
}

#[derive(Serialize)]
struct Edit<'a> {
    start: usize,
    end: usize,
    replacement: Vec<&'a str>,
}

fn edits<'a>(base: &[&str], version: &[&'a str]) -> Result<Vec<Edit<'a>>> {
    let prefix = base.iter().zip(version).take_while(|(a, b)| a == b).count();
    let suffix = base[prefix..]
        .iter()
        .rev()
        .zip(version[prefix..].iter().rev())
        .take_while(|(a, b)| a == b)
        .count();
    let a = &base[prefix..base.len() - suffix];
    let b = &version[prefix..version.len() - suffix];
    let stride = b.len() + 1;
    let cells = (a.len() + 1)
        .checked_mul(stride)
        .filter(|n| *n <= MAX_DIFF_CELLS)
        .ok_or_else(|| Error::bad("line diff exceeds merge budget"))?;
    let mut lcs = vec![0u16; cells];
    for i in (0..a.len()).rev() {
        for j in (0..b.len()).rev() {
            let k = i * stride + j;
            lcs[k] = if a[i] == b[j] {
                1 + lcs[k + stride + 1]
            } else {
                lcs[k + stride].max(lcs[k + 1])
            };
        }
    }
    let mut out = Vec::new();
    let (mut i, mut j) = (0, 0);
    while i < a.len() || j < b.len() {
        if i < a.len() && j < b.len() && a[i] == b[j] {
            i += 1;
            j += 1;
            continue;
        }
        let (start, insert) = (i, j);
        while (i < a.len() || j < b.len()) && !(i < a.len() && j < b.len() && a[i] == b[j]) {
            let k = i * stride + j;
            if j < b.len() && (i == a.len() || lcs[k + 1] > lcs[k + stride]) {
                j += 1;
            } else {
                i += 1;
            }
        }
        out.push(Edit {
            start: prefix + start,
            end: prefix + i,
            replacement: b[insert..j].to_vec(),
        });
    }
    Ok(out)
}

fn side_text(base: &[&str], start: usize, end: usize, edits: &[Edit<'_>]) -> String {
    let mut text = String::new();
    let mut pos = start;
    for edit in edits {
        text.extend(
            base[pos..edit.start]
                .iter()
                .chain(&edit.replacement)
                .copied(),
        );
        pos = edit.end;
    }
    text.extend(base[pos..end].iter().copied());
    text
}

fn text_merge(
    input: [Bytes; 3],
    base_id: RevisionId,
    tips: [RevisionId; 2],
    allow_conflicts: bool,
) -> Result<Vec<u8>> {
    let base = split_lines(&input[0])?;
    let a = edits(&base, &split_lines(&input[1])?)?;
    let b = edits(&base, &split_lines(&input[2])?)?;
    let mut merged = Vec::new();
    let (mut ai, mut bi, mut pos) = (0, 0, 0);
    while ai < a.len() || bi < b.len() {
        let hunk = match (a.get(ai), b.get(bi)) {
            (Some(x), Some(y)) if x.start == y.start || (x.start < y.end && y.start < x.end) => {
                let start = x.start.min(y.start);
                let mut end = x.end.max(y.end);
                let (left, right) = (ai, bi);
                ai += 1;
                bi += 1;
                // Include every connected edit, even if one side spans several opposite hunks.
                loop {
                    if let Some(h) = a.get(ai).filter(|h| h.start < end) {
                        end = end.max(h.end);
                        ai += 1;
                    } else if let Some(h) = b.get(bi).filter(|h| h.start < end) {
                        end = end.max(h.end);
                        bi += 1;
                    } else {
                        break;
                    }
                }
                let lhs = side_text(&base, start, end, &a[left..ai]);
                let rhs = side_text(&base, start, end, &b[right..bi]);
                for line in &base[pos..start] {
                    merged.extend_from_slice(line.as_bytes());
                }
                pos = end;
                if lhs == rhs {
                    merged.extend_from_slice(lhs.as_bytes());
                    continue;
                }
                if allow_conflicts {
                    if !merged.is_empty() && !merged.ends_with(b"\n") {
                        merged.push(b'\n');
                    }
                    for (marker, body) in [
                        (format!("<<<<<<< {}\n", tips[0]), lhs),
                        ("=======\n".into(), rhs),
                    ] {
                        merged.extend_from_slice(marker.as_bytes());
                        merged.extend_from_slice(body.as_bytes());
                        if !merged.ends_with(b"\n") {
                            merged.push(b'\n');
                        }
                    }
                    merged.extend_from_slice(format!(">>>>>>> {}\n", tips[1]).as_bytes());
                    continue;
                }
                return Err(Error::conflict_details(
                    "overlapping text edits",
                    [
                        ("base_revision".into(), json!(base_id)),
                        ("heads".into(), json!(tips)),
                        ("left".into(), json!(x)),
                        ("right".into(), json!(y)),
                    ]
                    .into_iter()
                    .collect(),
                ));
            }
            (Some(x), Some(y)) if x.start < y.start => {
                ai += 1;
                x
            }
            (_, Some(y)) => {
                bi += 1;
                y
            }
            (Some(x), None) => {
                ai += 1;
                x
            }
            (None, None) => break,
        };
        for line in base[pos..hunk.start].iter().chain(&hunk.replacement) {
            merged.extend_from_slice(line.as_bytes());
        }
        pos = hunk.end;
    }
    for line in &base[pos..] {
        merged.extend_from_slice(line.as_bytes());
    }
    Ok(merged)
}

fn split_lines(bytes: &[u8]) -> Result<Vec<&str>> {
    let text = std::str::from_utf8(bytes).map_err(|_| Error::bad("text merge requires UTF-8"))?;
    if text.contains('\0') {
        return Err(Error::bad("binary content cannot be merged as text"));
    }
    let lines: Vec<_> = text.split_inclusive('\n').take(MAX_LINES + 1).collect();
    if lines.len() > MAX_LINES {
        return Err(Error::bad("too many lines for text merge"));
    }
    Ok(lines)
}

pub(super) async fn merge(
    State(app): State<App>,
    Path(id): Path<EntryId>,
    principal: MediaPrincipal,
    Json(req): Json<MergeRequest>,
) -> ApiResult<Json<WrittenFile>> {
    let _permit = super::WRITERS.try_acquire().map_err(|_| {
        Error::new(
            axum::http::StatusCode::TOO_MANY_REQUESTS,
            "VFS write capacity exhausted".into(),
        )
    })?;
    let tips = req.parent_ids;
    let (base, mime) = app.db.merge_base(id, tips, principal.0.clone()).await?;
    let mut inputs = [Bytes::new(), Bytes::new(), Bytes::new()];
    for (dest, rev) in inputs.iter_mut().zip([base, tips[0], tips[1]]) {
        app.db.check_merge_size(id, rev).await?;
        app.cluster
            .sync
            .hydrate_pending_revision(rev, principal.0.clone())
            .await?;
        let proof = app.db.merge_input(rev, principal.0.clone()).await?;
        app.cluster
            .sync
            .ensure_blob_ref(BlobOwnerKind::Revision, rev.as_str(), "", proof.hash())
            .await?;
        *dest = proof.read(&app.db).await?;
    }
    let bytes =
        tokio::task::spawn_blocking(move || text_merge(inputs, base, tips, req.allow_conflicts))
            .await
            .map_err(|e| Error::internal(e.to_string()))??;
    let blob = prepare_file(bytes).await?;
    let written = app
        .db
        .commit_merge(id, tips, blob, mime, principal.0)
        .await?;
    Ok(Json(written))
}
