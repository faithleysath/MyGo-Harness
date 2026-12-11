use crate::native_ops::BODY_LIMIT;
use std::sync::{Arc, Mutex};

use serde::Serialize;
use serde_json::{Value, json};

use super::{Host, HostError, Reply};
use crate::{
    graph::Observation,
    id::{EntryId, RevisionId, SnapshotId},
    resources,
    store::{DbTx, Store},
    vfs,
};

// Only a successfully committed delivery acknowledges these reads. Reads from other
// concurrent host calls can arrive during the transaction and belong to a later delivery.
#[derive(Clone)]
pub(super) struct Observations {
    state: Arc<Mutex<PendingReads>>,
    budget: Arc<tokio::sync::Semaphore>,
}

impl Default for Observations {
    fn default() -> Self {
        Self {
            state: Arc::default(),
            budget: Arc::new(tokio::sync::Semaphore::new(256 * 1024)),
        }
    }
}

#[derive(Default)]
struct PendingReads {
    generation: u64,
    entries: Vec<(u64, ReservedRead)>,
}

struct ReservedRead {
    fact: Observation,
    _budget: tokio::sync::OwnedSemaphorePermit,
}

impl Observations {
    fn reserve(&self, fact: Observation) -> Result<ReservedRead, HostError> {
        // A minimum charge bounds the number of small observations as well.
        let bytes = serde_json::to_vec(&fact)
            .map_err(|e| HostError::coded("EIO", e.to_string()))?
            .len()
            .max(1024);
        let budget = u32::try_from(bytes)
            .ok()
            .and_then(|n| self.budget.clone().try_acquire_many_owned(n).ok())
            .ok_or_else(|| {
                HostError::coded(
                    "E2BIG",
                    "resource observations exceed the task delivery budget",
                )
            })?;
        Ok(ReservedRead {
            fact,
            _budget: budget,
        })
    }

    fn record(&self, read: ReservedRead) {
        let mut state = self.state.lock().unwrap();
        if let Some(i) = state.entries.iter().position(|(_, old)| {
            old.fact.target_kind == read.fact.target_kind
                && old.fact.target_id == read.fact.target_id
        }) {
            state.entries.swap_remove(i);
        }
        state.generation += 1;
        let generation = state.generation;
        state.entries.push((generation, read));
    }

    fn reserve_file(
        &self,
        info: &vfs::VfsEntryInfo,
        revision: Option<RevisionId>,
    ) -> Result<Option<ReservedRead>, HostError> {
        info.entry_id
            .zip(revision)
            .map(|(id, rev)| {
                self.reserve(resources::file_read_observation(
                    id,
                    rev,
                    &info.heads,
                    info.heads_truncated,
                ))
            })
            .transpose()
    }

    fn file(&self, info: &vfs::VfsEntryInfo) -> Result<(), HostError> {
        if let Some(read) = self.reserve_file(info, info.revision_id)? {
            self.record(read);
        }
        Ok(())
    }

    pub(super) fn deliver<T>(
        &self,
        store: &mut Store,
        write: impl FnOnce(&mut DbTx<'_>, &[Observation]) -> crate::Result<T>,
    ) -> crate::Result<T> {
        let (through, facts) = {
            let state = self.state.lock().unwrap();
            (
                state.generation,
                state
                    .entries
                    .iter()
                    .map(|(_, read)| read.fact.clone())
                    .collect::<Vec<_>>(),
            )
        };
        let result = store.transaction(|tx| write(tx, &facts))?;
        self.state
            .lock()
            .unwrap()
            .entries
            .retain(|(generation, _)| *generation > through);
        Ok(result)
    }
}

fn req_str<'a>(args: &'a Value, key: &str) -> Result<&'a str, HostError> {
    args[key]
        .as_str()
        .ok_or_else(|| HostError::coded("EINVAL", format!("{key} must be a string")))
}

fn optional_str<'a>(args: &'a Value, key: &str) -> Result<Option<&'a str>, HostError> {
    args.get(key).map(|_| req_str(args, key)).transpose()
}

fn parse_id<T: std::str::FromStr>(value: &str, field: &str) -> Result<T, HostError> {
    value
        .parse()
        .map_err(|_| HostError::coded("EINVAL", format!("invalid {field}")))
}

fn write_parents(args: &Value) -> Result<Vec<RevisionId>, HostError> {
    match (optional_str(args, "baseRevision")?, args.get("parentIds")) {
        (None, None) => Ok(Vec::new()),
        (Some(base), None) => Ok(vec![parse_id(base, "baseRevision")?]),
        (None, Some(Value::Array(parents))) if (2..=vfs::MAX_HEADS).contains(&parents.len()) => {
            let ids = parents
                .iter()
                .map(|p| parse_id(p.as_str().unwrap_or(""), "parentIds"))
                .collect::<Result<_, _>>()?;
            vfs::merge_parents(ids).map_err(api_error)
        }
        _ => Err(HostError::coded(
            "EINVAL",
            "pass either baseRevision or 2 to 64 distinct parentIds",
        )),
    }
}

fn api_error(error: crate::Error) -> HostError {
    let code = match error.0.as_u16() {
        400 | 422 => "EINVAL",
        401 | 403 => "EACCES",
        404 => "ENOENT",
        409 => "ECONFLICT",
        413 => "EFBIG",
        429 => "EBUSY",
        _ => "EIO",
    };
    HostError::coded(code, error.1)
}

fn json_reply(value: impl Serialize) -> Result<Reply, HostError> {
    serde_json::to_value(value)
        .map(Reply::value)
        .map_err(|e| HostError::coded("EIO", e.to_string()))
}

fn changed(store: &Store, path: &str, operation: &str) {
    store.publish_global("vfs.updated", json!({"path":path,"op":operation}));
    if path == "/skills" || path.starts_with("/skills/") {
        store.publish_global("skills.updated", json!({"path":path}));
    }
}

pub async fn execute(
    host: &Host,
    op: &str,
    args: Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    tokio::select! {
        biased;
        _ = host.cap.cancel.cancelled() => Err(HostError::coded("ECANCELED", "task cancelled")),
        result = dispatch(host, op, args, data) => result,
    }
}

async fn dispatch(
    host: &Host,
    op: &str,
    args: Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    let app = &host.cap.app;
    let ctx = crate::delegation::current().map_err(api_error)?;
    let read = matches!(
        op,
        "vfs.read" | "vfs.stat" | "vfs.list" | "vfs.glob" | "vfs.render" | "vfs.snapshots"
    );
    if (read && !ctx.data_scopes.sessions_read) || (!read && !ctx.data_scopes.sessions_write) {
        return Err(HostError::coded(
            "EACCES",
            "workspace operation outside delegated scope",
        ));
    }
    match op {
        "vfs.read" => {
            let path = req_str(&args, "path")?;
            let text = match optional_str(&args, "encoding")? {
                None => false,
                Some(s) if s.eq_ignore_ascii_case("utf8") || s.eq_ignore_ascii_case("utf-8") => {
                    true
                }
                Some(_) => {
                    return Err(HostError::coded(
                        "EINVAL",
                        "vfs.read encoding must be utf8 or utf-8",
                    ));
                }
            };
            let (info, bytes) = vfs::ensure_and_read_file(app, path, BODY_LIMIT)
                .await
                .map_err(api_error)?;
            if bytes.len() > BODY_LIMIT {
                return Err(HostError::coded("EFBIG", "VFS read exceeds 8 MiB"));
            }
            let reply = if text {
                let value =
                    tokio::task::spawn_blocking(move || String::from_utf8(Vec::from(bytes)))
                        .await
                        .map_err(|e| HostError::coded("EIO", e.to_string()))?
                        .map_err(|_| HostError::coded("EINVAL", "VFS file is not valid UTF-8"))?;
                Reply::value(Value::String(value))
            } else {
                Reply {
                    value: Value::Null,
                    data: Some(bytes),
                }
            };
            host.observations.file(&info)?;
            Ok(reply)
        }
        "vfs.write" => {
            let path = req_str(&args, "path")?.to_owned();
            let parents = write_parents(&args)?;
            let mime = optional_str(&args, "mimeType")?.map(str::to_owned);
            let bytes =
                data.ok_or_else(|| HostError::coded("EINVAL", "vfs.write requires text or bytes"))?;
            if bytes.len() > BODY_LIMIT {
                return Err(HostError::coded("EFBIG", "VFS write exceeds 8 MiB"));
            }
            let blob = vfs::prepare_file(bytes).await.map_err(api_error)?;
            let cancel = host.cap.cancel.clone();
            let observations = host.observations.clone();
            let principal = super::media_principal(host.cap.origin);
            let info = app
                .db
                .write(
                    move |tx| {
                        if cancel.is_cancelled() {
                            return Err(crate::Error::conflict("task cancelled"));
                        }
                        let written = vfs::write_prepared_as(
                            tx,
                            &path,
                            &blob,
                            mime.as_deref(),
                            &parents,
                            &principal,
                        )?;
                        // Reject quota exhaustion before COMMIT. The postcommit callback can
                        // acknowledge the written revision even if the caller disconnects.
                        let read = observations
                            .reserve_file(&written.entry, Some(written.new_revision))
                            .map_err(|e| crate::Error::bad(e.message()))?;
                        Ok((written, read, observations))
                    },
                    |s, (written, read, observations)| {
                        if let Some(read) = read {
                            observations.record(read);
                        }
                        changed(s, &written.entry.path, "write");
                        Ok(written)
                    },
                )
                .await
                .map_err(api_error)?;
            json_reply(info)
        }
        "vfs.render" => {
            let id: EntryId = parse_id(req_str(&args, "entryId")?, "entryId")?;
            let revision = optional_str(&args, "revisionId")?
                .map(|s| parse_id(s, "revisionId"))
                .transpose()?;
            let resource = app
                .db
                .call(move |s| resources::render_resource(&s.conn, id, revision))
                .await
                .map_err(api_error)?;
            let read = host.observations.reserve(resource.observation())?;
            host.observations.record(read);
            json_reply(resource)
        }
        "vfs.stat" => {
            let path = req_str(&args, "path")?.to_owned();
            let info = app
                .db
                .call(move |s| vfs::stat(&s.conn, &path))
                .await
                .map_err(api_error)?
                .ok_or_else(|| HostError::coded("ENOENT", "VFS path not found"))?;
            host.observations.file(&info)?;
            json_reply(info)
        }
        "vfs.list" | "vfs.glob" => {
            let glob = op == "vfs.glob";
            let path = req_str(&args, if glob { "pattern" } else { "path" })?.to_owned();
            let recursive = args["recursive"].as_bool().unwrap_or(false);
            let entries = app
                .db
                .call(move |s| {
                    if glob {
                        vfs::glob(&s.conn, &path)
                    } else {
                        vfs::list(&s.conn, &path, recursive)
                    }
                })
                .await
                .map_err(api_error)?;
            tokio::task::spawn_blocking(move || json_reply(entries))
                .await
                .map_err(|e| HostError::coded("EIO", e.to_string()))?
        }
        "vfs.mkdir" => {
            let path = req_str(&args, "path")?.to_owned();
            let info = app
                .db
                .write(
                    move |tx| vfs::mkdir(tx, &path),
                    |s, info| {
                        changed(s, &info.path, "mkdir");
                        Ok(info)
                    },
                )
                .await
                .map_err(api_error)?;
            json_reply(info)
        }
        "vfs.remove" => {
            let path = vfs::normalize_path(req_str(&args, "path")?).map_err(api_error)?;
            let recursive = args["recursive"].as_bool().unwrap_or(false);
            let count = app
                .db
                .write(
                    move |tx| {
                        let n = vfs::remove(tx, &path, recursive)?;
                        Ok((n, path))
                    },
                    |s, (n, path)| {
                        if n > 0 {
                            changed(s, &path, "delete");
                        }
                        Ok(n)
                    },
                )
                .await
                .map_err(api_error)?;
            Ok(Reply::value(json!({"removed":count})))
        }
        "vfs.copy" | "vfs.move" => {
            let from = vfs::normalize_path(req_str(&args, "from")?).map_err(api_error)?;
            let to = vfs::normalize_path(req_str(&args, "to")?).map_err(api_error)?;
            let moving = op == "vfs.move";
            let count = app
                .db
                .write(
                    move |tx| {
                        let n = if moving {
                            vfs::move_tree(tx, &from, &to)?
                        } else {
                            vfs::copy_tree_as(tx, &from, &to, crate::principal::LOCAL_PRINCIPAL)?
                        };
                        Ok((n, from, to))
                    },
                    move |s, (n, from, to)| {
                        if n > 0 {
                            if moving {
                                changed(s, &from, "move");
                            }
                            changed(s, &to, if moving { "move" } else { "copy" });
                        }
                        Ok(n)
                    },
                )
                .await
                .map_err(api_error)?;
            Ok(Reply::value(json!({"count":count})))
        }
        "vfs.snapshots" => {
            let path = req_str(&args, "path")?.to_owned();
            let views = app
                .db
                .call(move |s| vfs::list_snapshots(&s.conn, &path))
                .await
                .map_err(api_error)?;
            json_reply(views)
        }
        "vfs.snapshot" => {
            let path = req_str(&args, "path")?;
            let label = optional_str(&args, "label")?.unwrap_or("Snapshot");
            json_reply(
                vfs::create_snapshot(app, path, Some(host.cap.bid), label)
                    .await
                    .map_err(api_error)?,
            )
        }
        "vfs.restore" | "vfs.fork" => {
            let id: SnapshotId = parse_id(req_str(&args, "snapshotId")?, "snapshotId")?;
            if op == "vfs.restore" {
                return json_reply(
                    vfs::restore_snapshot(app, None, id, crate::principal::LOCAL_PRINCIPAL)
                        .await
                        .map_err(api_error)?,
                );
            }
            let path = req_str(&args, "destPath")?;
            let count = vfs::fork_snapshot(app, id, path, crate::principal::LOCAL_PRINCIPAL)
                .await
                .map_err(api_error)?;
            Ok(Reply::value(
                json!({"snapshot_id":id,"dest_path":path,"count":count}),
            ))
        }
        _ => Err(HostError::coded(
            "EINVAL",
            format!("unknown VFS operation {op}"),
        )),
    }
}
