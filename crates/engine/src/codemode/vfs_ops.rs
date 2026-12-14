use super::Host;
use mygo_state::store::tasks::TaskWrite;
use mygo_state::vfs;
use mygo_tools::{HostError, Reply, limits::BODY_LIMIT};
use mygo_types::id::{EntryId, RevisionId, SnapshotId};
use serde::Serialize;
use serde_json::{Value, json};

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
    let services = &host.services;
    let ctx = crate::delegation::current().map_err(api_error)?;
    let read = mygo_tools::is_vfs_read(op);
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
            let (info, bytes) = crate::vfs::ensure_and_read_file(services, path, BODY_LIMIT)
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
            let info = services
                .db
                .write_task_file(TaskWrite {
                    origin: host.cap.origin,
                    path,
                    blob,
                    mime,
                    parents,
                    observations,
                    cancel,
                })
                .await
                .map_err(api_error)?;
            json_reply(info)
        }
        "vfs.render" => {
            let id: EntryId = parse_id(req_str(&args, "entryId")?, "entryId")?;
            let revision = optional_str(&args, "revisionId")?
                .map(|s| parse_id(s, "revisionId"))
                .transpose()?;
            let resource = services
                .db
                .render_task_resource(id, revision)
                .await
                .map_err(api_error)?;
            host.observations.rendered(&resource)?;
            json_reply(resource)
        }
        "vfs.stat" => {
            let path = req_str(&args, "path")?.to_owned();
            let info = services
                .db
                .stat_task_file(path)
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
            let entries = services
                .db
                .list_task_files(path, glob, recursive)
                .await
                .map_err(api_error)?;
            tokio::task::spawn_blocking(move || json_reply(entries))
                .await
                .map_err(|e| HostError::coded("EIO", e.to_string()))?
        }
        "vfs.mkdir" => {
            let path = req_str(&args, "path")?.to_owned();
            let info = services.db.make_task_dir(path).await.map_err(api_error)?;
            json_reply(info)
        }
        "vfs.remove" => {
            let path = vfs::normalize_path(req_str(&args, "path")?).map_err(api_error)?;
            let recursive = args["recursive"].as_bool().unwrap_or(false);
            let count = services
                .db
                .remove_task_path(path, recursive)
                .await
                .map_err(api_error)?;
            Ok(Reply::value(json!({"removed":count})))
        }
        "vfs.copy" | "vfs.move" => {
            let from = vfs::normalize_path(req_str(&args, "from")?).map_err(api_error)?;
            let to = vfs::normalize_path(req_str(&args, "to")?).map_err(api_error)?;
            let moving = op == "vfs.move";
            let count = services
                .db
                .transfer_task_path(from, to, moving, host.cap.cancel.clone())
                .await
                .map_err(api_error)?;
            Ok(Reply::value(json!({"count":count})))
        }
        "vfs.snapshots" => {
            let path = req_str(&args, "path")?.to_owned();
            let views = services.db.task_snapshots(path).await.map_err(api_error)?;
            json_reply(views)
        }
        "vfs.snapshot" => {
            let path = req_str(&args, "path")?;
            let label = optional_str(&args, "label")?.unwrap_or("Snapshot");
            json_reply(
                crate::vfs::create_snapshot(services, path, Some(host.cap.bid), label)
                    .await
                    .map_err(api_error)?,
            )
        }
        "vfs.restore" | "vfs.fork" => {
            let id: SnapshotId = parse_id(req_str(&args, "snapshotId")?, "snapshotId")?;
            if op == "vfs.restore" {
                return json_reply(
                    crate::vfs::restore_snapshot(
                        services,
                        None,
                        id,
                        mygo_state::store::principal::LOCAL_PRINCIPAL,
                    )
                    .await
                    .map_err(api_error)?,
                );
            }
            let path = req_str(&args, "destPath")?;
            let count = crate::vfs::fork_snapshot(
                services,
                id,
                path,
                mygo_state::store::principal::LOCAL_PRINCIPAL,
            )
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
