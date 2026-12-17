use crate::daemon::ipc::RuntimeInfo;
use serde_json::Value;
#[cfg(unix)]
use std::path::PathBuf;
use std::{
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};
pub(crate) fn run_cli_async<R>(fut: impl std::future::Future<Output = R>) -> Result<R, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to start runtime: {e}"))?;
    let res = runtime.block_on(fut);
    runtime.shutdown_timeout(Duration::from_secs(1));
    Ok(res)
}

pub(crate) struct Endpoint {
    pub(crate) base_url: String,
    pub(crate) token: Option<String>,
}

#[derive(Default)]
pub(crate) struct ConnectArgs {
    pub(crate) url: Option<String>,
    pub(crate) token: Option<String>,
    #[cfg(unix)]
    pub(crate) socket: Option<PathBuf>,
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    pub(crate) system: bool,
}

impl ConnectArgs {
    pub(crate) fn try_parse_flag<I: Iterator<Item = std::ffi::OsString>>(
        &mut self,
        flag: &str,
        inline: Option<std::ffi::OsString>,
        args: &mut super::CliArgs<I>,
    ) -> Result<bool, String> {
        match flag {
            "--url" => {
                self.url = Some(super::nonempty(
                    args.take_str(inline, flag)?,
                    "--url requires a base URL",
                )?);
                Ok(true)
            }
            "--token" => {
                self.token = Some(args.take_str(inline, flag)?);
                Ok(true)
            }
            #[cfg(unix)]
            "--unix-socket" | "--socket" => {
                let v = args.take_os(inline, flag)?;
                if v.is_empty() {
                    return Err(format!("{flag} requires a socket path"));
                }
                self.socket = Some(PathBuf::from(v));
                Ok(true)
            }
            #[cfg(any(target_os = "macos", target_os = "linux"))]
            "--system" if inline.is_none() => {
                self.system = true;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    pub(crate) fn validate(&self) -> Result<(), String> {
        #[cfg(any(target_os = "macos", target_os = "linux"))]
        if self.system && (self.socket.is_some() || self.url.is_some()) {
            return Err("--system cannot be combined with --unix-socket or --url".into());
        }
        #[cfg(unix)]
        if self.socket.is_some() && self.url.is_some() {
            return Err("--unix-socket and --url cannot be used together".into());
        }
        Ok(())
    }

    pub(crate) fn resolve_endpoint(&self) -> io::Result<Endpoint> {
        let env_url = std::env::var("MYGO_URL")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let env_token = std::env::var("MYGO_TOKEN")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let explicit_token = self.token.clone().or(env_token);

        #[cfg(unix)]
        let use_local_socket = self.system || self.socket.is_some();
        #[cfg(not(unix))]
        let use_local_socket = false;

        if let Some(url) = self
            .url
            .clone()
            .or_else(|| (!use_local_socket).then_some(env_url).flatten())
        {
            return Ok(Endpoint {
                base_url: url.trim_end_matches('/').to_owned(),
                token: explicit_token,
            });
        }

        #[cfg(unix)]
        let scope = if self.system {
            crate::platform::install::Scope::System
        } else {
            crate::platform::install::Scope::User
        };
        #[cfg(windows)]
        let scope = crate::platform::install::Scope::User;
        let info = local_runtime(
            scope,
            #[cfg(unix)]
            self.socket.as_deref(),
        )?;
        Ok(Endpoint {
            base_url: format!("http://{}", normalize_local_addr(info.listen)),
            token: explicit_token.or(Some(info.token)),
        })
    }
}

pub(crate) fn local_runtime(
    scope: crate::platform::install::Scope,
    #[cfg(unix)] socket: Option<&std::path::Path>,
) -> io::Result<RuntimeInfo> {
    #[cfg(unix)]
    {
        if let Some(path) = socket {
            return crate::daemon::socket::query_runtime(path)
                .and_then(|info| {
                    info.ok_or_else(|| {
                        io::Error::other("daemon did not provide runtime information")
                    })
                })
                .map_err(|e| io::Error::new(e.kind(), format!("query {}: {e}", path.display())));
        }
        crate::platform::service::webui_runtime(scope)
    }
    #[cfg(windows)]
    {
        crate::platform::service::runtime(scope)
    }
}

pub(crate) fn normalize_local_addr(mut addr: SocketAddr) -> SocketAddr {
    if addr.ip().is_unspecified() {
        addr = SocketAddr::new(
            match addr.ip() {
                IpAddr::V4(_) => Ipv4Addr::LOCALHOST.into(),
                IpAddr::V6(_) => Ipv6Addr::LOCALHOST.into(),
            },
            addr.port(),
        );
    }
    addr
}

pub(crate) struct ApiClient {
    http: reqwest::Client,
    base_url: String,
    token: Option<String>,
}

impl ApiClient {
    pub(crate) fn new(endpoint: Endpoint, timeout: Option<Duration>) -> Result<Self, String> {
        let mut builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .redirect(reqwest::redirect::Policy::none());
        if reqwest::Url::parse(&endpoint.base_url)
            .ok()
            .and_then(|url| {
                url.host_str()?
                    .trim_matches(['[', ']'])
                    .parse::<std::net::IpAddr>()
                    .ok()
            })
            .is_some_and(|ip| ip.is_loopback())
        {
            builder = builder.no_proxy();
        }
        if let Some(t) = timeout {
            builder = builder.timeout(t);
        }
        let http = builder
            .build()
            .map_err(|e| format!("init HTTP client: {e}"))?;
        Ok(Self {
            http,
            base_url: endpoint.base_url,
            token: endpoint.token,
        })
    }

    pub(crate) fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let mut req = self
            .http
            .request(method, format!("{}{path}", self.base_url));
        if let Some(token) = &self.token {
            req = req.bearer_auth(token);
        }
        req
    }

    pub(crate) async fn read_api_error(res: reqwest::Response) -> String {
        let status = res.status();
        let body = res.text().await.unwrap_or_default();
        if let Ok(parsed) = serde_json::from_str::<Value>(&body)
            && let Some(err) = parsed["error"].as_str().filter(|s| !s.trim().is_empty())
        {
            return format!("HTTP {status}: {err}");
        }
        let trimmed = body.trim();
        if trimmed.is_empty() {
            format!("HTTP {status}")
        } else {
            format!("HTTP {status}: {trimmed}")
        }
    }

    pub(crate) async fn get_value(&self, path: &str) -> Result<Value, String> {
        let bytes = self.send_raw(reqwest::Method::GET, path, None).await?;
        serde_json::from_slice(&bytes).map_err(|e| format!("decode GET {path}: {e}"))
    }

    pub(crate) async fn send_value(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Value, String> {
        let bytes = self.send_raw(method.clone(), path, body).await?;
        serde_json::from_slice(&bytes).map_err(|e| format!("decode {method} {path}: {e}"))
    }

    pub(crate) async fn send_opt_value(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<Option<Value>, String> {
        let bytes = self.send_raw(method.clone(), path, body).await?;
        if bytes.is_empty() {
            return Ok(None);
        }
        serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|e| format!("decode {method} {path}: {e}"))
    }

    async fn send_raw(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<axum::body::Bytes, String> {
        let mut req = self.request(method.clone(), path);
        if let Some(b) = body {
            let encoded =
                serde_json::to_vec(b).map_err(|e| format!("encode {method} {path}: {e}"))?;
            req = req.header("Content-Type", "application/json").body(encoded);
        }
        let res = req
            .send()
            .await
            .map_err(|e| format!("{method} {path} failed: {e}"))?;
        if !res.status().is_success() {
            return Err(Self::read_api_error(res).await);
        }
        res.bytes()
            .await
            .map_err(|e| format!("read {method} {path}: {e}"))
    }

    pub(crate) async fn soft_pause(&self, bid: &str) {
        let path = format!("/branches/{bid}/run?mode=soft");
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            self.request(reqwest::Method::DELETE, &path).send(),
        )
        .await;
    }
}
