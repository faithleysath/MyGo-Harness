use futures_util::StreamExt;
#[cfg(windows)]
use mygo_host::pipe::Listener;
use mygo_host::stdio;
use mygo_ports::{Bridge, External, Io, Launch, Session};
use serde_json::{Value as V, json};
use std::{collections::VecDeque, path::PathBuf, sync::Arc};
use tokio::io::AsyncWriteExt;
#[cfg(unix)]
use tokio::net::UnixListener as Listener;
use tokio_util::codec::{FramedRead, LinesCodec};

type Adapter = fn(&str, V) -> Option<V>;
pub struct Host(pub Adapter);
struct Socket(#[cfg(unix)] PathBuf, tokio::task::JoinHandle<()>);
impl Drop for Socket {
    fn drop(&mut self) {
        #[cfg(windows)]
        self.0.abort();
        #[cfg(unix)]
        self.1.abort();
        #[cfg(unix)]
        let _ = std::fs::remove_file(&self.0);
    }
}
async fn bridge(socket: Listener, handler: Arc<dyn Bridge>) {
    let mut tasks = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
        Some(_)=tasks.join_next()=>(),
        client=socket.accept(),if tasks.len()<8=>{
        let Ok((s,_))=client else{return};
        let handler=handler.clone();
        tasks.spawn(async move{
        let (reader,mut writer)=tokio::io::split(s);
        let mut lines=FramedRead::new(reader,LinesCodec::new_with_max_length(300000));
        while let Some(Ok(line))=lines.next().await{
        let Ok(req)=serde_json::from_str::<V>(&line)else{break};
        if req["jsonrpc"]!="2.0"||req.get("id").is_none(){continue}
        let result=match req["method"].as_str(){
        Some("initialize")=>Some(json!({"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"mygo","version":"2"}})),
        Some("tools/list")=>{
        let tools=mygo_foundation::definitions();
        Some(json!({"tools":tools.as_array().unwrap().iter().map(|t|json!({"name":t["name"],"description":t["description"],"inputSchema":t["parameters"]})).collect::<Vec<_>>()}))
        }
        Some("tools/call")=>{
        let p=&req["params"];
        if let Some(name @ ("codemode"|"codemode_wait"))=p["name"].as_str(){
        handler.invoke(name.to_owned(),p["arguments"].clone()).await.map(|v|json!({"content":[{"type":"text","text":v["text"]}],"isError":v["error"]==true}))
        }else{None}
        }
        _=>None
        };
        let mut reply=json!({"jsonrpc":"2.0","id":req["id"]});
        if let Some(r)=result{reply["result"]=r}else{reply["error"]=json!({"code":-32601,"message":"unavailable"})}
        if writer.write_all(format!("{reply}\n").as_bytes()).await.is_err(){break}
        }
        });
        }
        }
    }
}
struct Process {
    _bridge: Socket,
    _child: stdio::Child,
    writer: stdio::Stdin,
    reader: FramedRead<stdio::Stdout, LinesCodec>,
    adapter: Adapter,
    source: Arc<str>,
    frames: VecDeque<V>,
    state: V,
}
async fn call(adapter: Adapter, source: Arc<str>, event: V) -> Option<V> {
    tokio::task::spawn_blocking(move || adapter(&source, event))
        .await
        .ok()?
}
impl External for Host {
    fn launch(&self, id: String, mut config: V, handler: Arc<dyn Bridge>) -> Launch {
        let adapter = self.0;
        Box::pin(async move {
            let home = std::env::home_dir()?.join(".mygo");
            let cwd = home.join("work").join(&id);
            tokio::fs::create_dir_all(&cwd).await.ok()?;
            #[cfg(windows)]
            let socket = PathBuf::from(format!(
                r"\\.\pipe\mygo-bridge-{}",
                mygo_foundation::id::JobId::new().ok()?
            ));
            #[cfg(unix)]
            let socket = home.join(format!(
                "{}.sock",
                mygo_foundation::id::JobId::new().ok()?.suffix()
            ));
            let listener = Listener::bind(&socket).ok()?;
            let bridge = Socket(
                #[cfg(unix)]
                socket.clone(),
                tokio::spawn(bridge(listener, handler)),
            );
            let source: Arc<str> = config["source"].as_str()?.into();
            let session = if config["capabilities"]["resume"] == true
                && let Some(path) = config["session"].as_str()
                && tokio::fs::metadata(path).await.is_ok_and(|m| m.is_file())
            {
                Some(path.to_owned())
            } else {
                None
            };
            let sign = "通过 MyGo MCP 的 `codemode` 访问工作区，使用 `branch.uri`、`branch.space`、`branch.canvas` 获取当前分支、所在空间和默认画布。";
            let spec=call(adapter,source.clone(),json!({"op":"launch","session":session,"model":config["modelId"],"cwd":cwd,"bridge":socket,"instructions":sign,"access":"full"})).await?;
            let command = config["local"]["program"]
                .as_str()
                .or(spec["program"].as_str())?
                .to_owned();
            let args = serde_json::from_value(spec["args"].clone()).ok()?;
            let mut env = std::collections::BTreeMap::new();
            if config["local"]["env"].is_object() {
                env = serde_json::from_value(config["local"]["env"].take()).ok()?
            }
            env.insert("MYGO_MCP_SOCKET".into(), socket.to_str()?.to_owned());
            env.insert("MYGO_INSTRUCTIONS".into(), sign.into());
            let (child, stdout, stdin, mut stderr) = stdio::spawn(
                mygo_foundation::StdioConfig {
                    command,
                    args,
                    env,
                    cwd: None,
                },
                cwd,
            )
            .ok()?;
            tokio::spawn(async move {
                let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
            });
            let mut frames = VecDeque::new();
            frames.push_back(json!({"type":"ready","resume":session.is_some()}));
            Some(Box::new(Process {
                _bridge: bridge,
                _child: child,
                writer: stdin,
                reader: FramedRead::new(stdout, LinesCodec::new_with_max_length(2097152)),
                adapter,
                source,
                frames,
                state: spec["state"].clone(),
            }) as Box<dyn Session>)
        })
    }
}
impl Session for Process {
    fn terminate(&mut self) -> Io<'_> {
        Box::pin(async move {
            #[cfg(unix)]
            self._bridge.1.abort();
            #[cfg(windows)]
            self._bridge.0.abort();
            self._child.finish().await.ok()?;
            Some(V::Null)
        })
    }
    fn next(&mut self) -> Io<'_> {
        Box::pin(async move {
            loop {
                if let Some(v) = self.frames.pop_front() {
                    return Some(v);
                }
                let line = self.reader.next().await?.ok()?;
                let raw: V = serde_json::from_str(&line).ok()?;
                let mut result = call(
                    self.adapter,
                    self.source.clone(),
                    json!({"op":"event","event":raw,"state":self.state}),
                )
                .await?;
                if result.get("state").is_some() {
                    self.state = result["state"].take()
                }
                self.frames
                    .extend(result["frames"].as_array_mut()?.drain(..));
            }
        })
    }
    fn send(&mut self, input: V) -> Io<'_> {
        Box::pin(async move {
            let mut result = call(
                self.adapter,
                self.source.clone(),
                json!({"op":"send","input":input,"state":self.state}),
            )
            .await?;
            if result.get("state").is_some() {
                self.state = result["state"].take()
            }
            let wire = result.get("wire")?;
            self.writer
                .write_all(format!("{wire}\n").as_bytes())
                .await
                .ok()?;
            Some(V::Null)
        })
    }
}
