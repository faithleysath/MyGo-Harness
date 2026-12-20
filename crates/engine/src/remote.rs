use super::*;
use base64::prelude::{BASE64_STANDARD as B64, Engine as _};
use mygo_host::{
    http,
    live::{CommandGuard, CommandPreview},
};

#[cfg(unix)]
type TransferKey = (String, u64, String);
#[cfg(unix)]
pub(super) type Transfers = Arc<Mutex<HashMap<TransferKey, Transfer>>>;
#[cfg(unix)]
pub(super) struct Transfer {
    file: mygo_host::mount::Destination,
    pos: u64,
    size: u64,
}
#[cfg(unix)]
fn version(file: &std::fs::File) -> Result<V> {
    use std::os::unix::fs::MetadataExt;
    let m = file.metadata()?;
    Ok(json!([
        m.dev(),
        m.ino(),
        m.len(),
        m.mtime(),
        m.mtime_nsec(),
        m.ctime(),
        m.ctime_nsec()
    ]))
}
#[cfg(unix)]
fn disk_error(e: std::io::Error) -> mygo_state::Error {
    if e.kind() == std::io::ErrorKind::AlreadyExists {
        Conflict
    } else {
        Forbidden
    }
}
impl Engine {
    pub async fn capability(&self, peer: mygo_ports::Source, mut req: V) -> Result<V> {
        let op = req["method"].as_str().ok_or(Invalid)?.to_string();
        let data = req["data"]
            .as_str()
            .map(|s| B64.decode(s))
            .transpose()
            .map_err(|_| Invalid)?;
        let args = req["args"].take();
        if peer.revoked.is_cancelled() {
            return Err(Forbidden);
        }
        let (value, out) = match op.as_str() {
            "exec" => {
                let cmd = mygo_host::Command::validate(std::env::home_dir().as_deref(), args)
                    .map_err(|_| Invalid)?;
                let cancel = peer.revoked.child_token();
                let _drop = cancel.clone().drop_guard();
                // Revocation drops the RPC; the command monitor must still reap its group.
                let v = tokio::spawn(async move {
                    let live = Mutex::default();
                    let guard = CommandGuard::start(&live, "local", cmd.program(), None);
                    cmd.execute(data, cancel, &CommandPreview::Local(&guard))
                        .await
                })
                .await
                .map_err(|_| Storage)?
                .map_err(|_| Storage)?;
                (v, None)
            }
            "http" => {
                let resp = http::execute_http_prepared(&self.http, &args, None, data, false)
                    .await
                    .map_err(|_| Invalid)?;
                let r = http::collect_http_body("http.fetch", resp)
                    .await
                    .map_err(|_| Storage)?;
                (r.value, r.data.map(|b| b.to_vec()))
            }
            #[cfg(unix)]
            "read" | "write" | "stat" | "list" | "mkdir" | "rm" | "chunk" | "copy"
            | "copy_stat" | "copy_abort" => {
                let root = if let Some(id) = args["id"].as_str() {
                    let e = self.db.query(Query::Entry, json!({"id":id})).await?;
                    if e["extType"] != "mygo/mount" || e["meta"]["node"] != self.net.local_id() {
                        return Err(Forbidden);
                    }
                    e["meta"]["path"].as_str().ok_or(Invalid)?.to_owned()
                } else {
                    "/".into()
                };
                let rel = args["relative"].as_str().ok_or(Invalid)?.to_owned();
                let transfers = self.transfers.clone();
                tokio::task::spawn_blocking(move || {
                    use mygo_host::mount;
                    if peer.revoked.is_cancelled() {
                        return Err(Forbidden);
                    }
                    let offset = args["offset"].as_u64().unwrap_or(0);
                    if op == "chunk" || op == "copy_stat" {
                        use std::os::unix::fs::FileExt;
                        let f = mount::open(&root, &rel).map_err(disk_error)?;
                        let stamp = version(&f)?;
                        let len = stamp[2].as_u64().ok_or(Storage)?;
                        if op == "copy_stat" {
                            return Ok((json!({"length":len,"version":stamp}), None));
                        }
                        if args["version"] != stamp {
                            return Err(Conflict);
                        }
                        let mut buf =
                            vec![0; len.checked_sub(offset).ok_or(Invalid)?.min(262144) as usize];
                        f.read_exact_at(&mut buf, offset)?;
                        if version(&f)? != stamp {
                            return Err(Conflict);
                        }
                        return Ok((json!({"length":len}), Some(buf)));
                    }
                    if op == "copy" || op == "copy_abort" {
                        let key = (
                            peer.node,
                            peer.epoch,
                            args["transfer"]
                                .as_str()
                                .ok_or(Invalid)?
                                .parse::<UploadId>()
                                .map_err(|_| Invalid)?
                                .to_string(),
                        );
                        if op == "copy_abort" {
                            let removed = transfers.lock().unwrap().remove(&key);
                            drop(removed);
                            return Ok((V::Null, None));
                        }
                        let size = args["size"]
                            .as_u64()
                            .filter(|n| *n <= mygo_foundation::MAX_BLOB_BYTES as u64)
                            .ok_or(Limit)?;
                        let mut upload = if offset == 0 {
                            Transfer {
                                file: mount::Destination::create(&root, &rel)
                                    .map_err(disk_error)?,
                                pos: 0,
                                size,
                            }
                        } else {
                            transfers.lock().unwrap().remove(&key).ok_or(Conflict)?
                        };
                        let bytes = data.ok_or(Invalid)?;
                        if offset != upload.pos
                            || upload.size != size
                            || bytes.len() > 262144
                            || offset + bytes.len() as u64 > size
                        {
                            return Err(Invalid);
                        }
                        upload.file.push(&bytes)?;
                        upload.pos += bytes.len() as u64;
                        if peer.revoked.is_cancelled() {
                            return Err(Forbidden);
                        }
                        if upload.pos == size {
                            upload.file.publish(true).map_err(disk_error)?;
                        } else {
                            let mut map = transfers.lock().unwrap();
                            if map.len() >= 32 || map.contains_key(&key) {
                                return Err(Limit);
                            }
                            map.insert(key.clone(), upload);
                            drop(map);
                            if offset == 0 {
                                tokio::spawn(async move {
                                    tokio::time::sleep(Duration::from_secs(120)).await;
                                    transfers.lock().unwrap().remove(&key);
                                });
                            }
                        }
                        return Ok((json!({"length":size}), None));
                    }
                    mount::access(&root, &rel, &op, data.as_deref()).map_err(disk_error)
                })
                .await
                .map_err(|_| Storage)??
            }
            _ => return Err(Invalid),
        };
        Ok(json!({"value":value,"data":out.map(|d|B64.encode(d))}))
    }
    async fn location(&self, path: &str) -> Result<Option<V>> {
        if let Some((id, rel)) = path.strip_prefix("node://").and_then(|p| p.split_once('/')) {
            return Ok(Some(
                json!({"node":if id=="local"{self.net.local_id()}else{id},"relative":rel}),
            ));
        }
        self.db.mount(path.into()).await
    }
    async fn at(
        &self,
        source: Option<&mygo_ports::Source>,
        location: V,
        method: &str,
        bytes: Option<Vec<u8>>,
    ) -> Result<(V, Option<Vec<u8>>)> {
        let node = location["node"].as_str().ok_or(Invalid)?.to_owned();
        let req = json!({"method":method,"args":location,"data":bytes.map(|d|B64.encode(d))});
        let mut reply = if node == self.net.local_id() {
            self.capability(
                source
                    .cloned()
                    .unwrap_or_else(|| mygo_ports::Source::local(&node)),
                req,
            )
            .await?
        } else {
            let request = json!({"op":"cap","args":req});
            match source {
                Some(origin) => self.net.delegate(node, request, origin),
                None => self.net.request(node, request),
            }
            .await
            .ok_or(Forbidden)?
        };
        if reply["conflict"] == true {
            return Err(Conflict);
        }
        Ok((
            reply["value"].take(),
            reply["data"]
                .as_str()
                .map(|s| B64.decode(s))
                .transpose()
                .map_err(|_| Storage)?,
        ))
    }
    pub async fn routed(
        &self,
        source: Option<&mygo_ports::Source>,
        proxy: bool,
        op: &str,
        args: &V,
        data: Option<&[u8]>,
    ) -> Result<Option<(V, Option<Vec<u8>>)>> {
        let Some(path) = args["uri"].as_str() else {
            return Ok(None);
        };
        let src = self.location(path).await?;
        let dest = if matches!(op, "cp" | "mv") {
            self.location(args["to"].as_str().ok_or(Invalid)?).await?
        } else {
            None
        };
        if proxy
            && src
                .iter()
                .chain(dest.iter())
                .any(|loc| loc["node"] != self.net.local_id())
        {
            return Err(Forbidden);
        }
        if src.is_none() && dest.is_none() {
            return Ok(None);
        }
        if op == "mv" {
            return Err(Conflict);
        }
        if op == "cp" {
            let mut reader = None;
            let mut src = src;
            let len = if let Some(loc) = &mut src {
                let (mut stat, _) = self.at(source, loc.clone(), "copy_stat", None).await?;
                loc["version"] = stat["version"].take();
                stat["length"].as_u64().ok_or(Invalid)?
            } else {
                let e = self.db.query(Query::Read, json!({"uri":path})).await?;
                reader = Some(self.db.reader(tools::source(&e)).await?);
                e["length"].as_u64().ok_or(Invalid)?
            };
            if len > mygo_foundation::MAX_BLOB_BYTES as u64 {
                return Err(Limit);
            }
            let mut upload = if dest.is_none() {
                Some(self.db.begin_upload(len as usize).await?)
            } else {
                None
            };
            let transfer = UploadId::new().map_err(|_| Storage)?;
            let mut offset = 0;
            loop {
                let bytes = if let Some(loc) = src.as_ref() {
                    let mut req = loc.clone();
                    req["offset"] = json!(offset);
                    let (meta, data) = match self.at(source, req, "chunk", None).await {
                        Ok(r) => r,
                        Err(e) => {
                            if offset != 0
                                && let Some(mut dst) = dest.clone()
                            {
                                dst["transfer"] = json!(transfer);
                                let _ = self.at(source, dst, "copy_abort", None).await;
                            }
                            return Err(e);
                        }
                    };
                    if meta["length"] != len {
                        return Err(Conflict);
                    }
                    data.ok_or(Invalid)?
                } else {
                    reader
                        .as_mut()
                        .ok_or(Storage)?
                        .next_chunk()
                        .await?
                        .unwrap_or_default()
                };
                let next = offset + bytes.len() as u64;
                if next > len || bytes.is_empty() && offset != len {
                    return Err(Conflict);
                }
                if let Some(loc) = dest.as_ref() {
                    let mut req = loc.clone();
                    req["offset"] = json!(offset);
                    req["size"] = json!(len);
                    req["transfer"] = json!(transfer);
                    self.at(source, req, "copy", Some(bytes)).await?;
                } else {
                    let u = upload.as_mut().ok_or(Storage)?;
                    for part in bytes.chunks(65536) {
                        u.push(part.to_vec()).await?
                    }
                }
                offset = next;
                if offset == len {
                    break;
                }
            }
            let result = if let Some(u) = upload {
                u.write(json!({"uri":args["to"],"baseRevision":args["baseRevision"]}))
                    .await?
            } else {
                json!({"length":len})
            };
            return Ok(Some((result, None)));
        }
        let loc = src.ok_or(Invalid)?;
        if loc["relative"] == "" && matches!(op, "rm" | "stat") && loc["id"].is_string() {
            return Ok(None);
        }
        self.at(source, loc, op, data.map(|b| b.to_vec()))
            .await
            .map(Some)
    }
}
