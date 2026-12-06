use std::sync::OnceLock;

use axum::{
    Router,
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};

struct Asset {
    content_type: &'static str,
    gzipped: bool,
    body: &'static [u8],
    hash: u64,
    etag: OnceLock<(String, HeaderValue)>,
}

const fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    let mut i = 0;
    while i < bytes.len() {
        hash ^= bytes[i] as u64;
        hash = hash.wrapping_mul(0x100000001b3);
        i += 1;
    }
    hash
}

impl Asset {
    const fn new(content_type: &'static str, gzipped: bool, body: &'static [u8]) -> Self {
        Self {
            content_type,
            gzipped,
            body,
            hash: fnv1a_64(body),
            etag: OnceLock::new(),
        }
    }

    fn etag(&self) -> (&str, &HeaderValue) {
        let (tag, value) = self.etag.get_or_init(|| {
            let tag = format!("\"{:016x}\"", self.hash);
            let value = HeaderValue::from_str(&tag).expect("hex ETag header");
            (tag, value)
        });
        (tag.as_str(), value)
    }

    fn serve(&'static self, headers: &HeaderMap) -> Response {
        let (tag, header_val) = self.etag();
        if headers
            .get(header::IF_NONE_MATCH)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.split(',').any(|part| part.trim() == tag))
        {
            return (
                StatusCode::NOT_MODIFIED,
                [
                    (header::ETAG, header_val.clone()),
                    (header::CACHE_CONTROL, HeaderValue::from_static("no-cache")),
                ],
            )
                .into_response();
        }
        let mut resp = Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, self.content_type)
            .header(header::CACHE_CONTROL, "no-cache")
            .header(header::ETAG, header_val.clone());
        if self.gzipped {
            resp = resp.header(header::CONTENT_ENCODING, "gzip");
        }
        resp.body(axum::body::Body::from(self.body)).unwrap()
    }
}

static INDEX_HTML: Asset = Asset::new(
    "text/html; charset=utf-8",
    false,
    include_bytes!("webui/index.html"),
);
static APP_JS_GZ: Asset = Asset::new(
    "application/javascript; charset=utf-8",
    true,
    include_bytes!("webui/app.js.gz"),
);
static APP_CSS_GZ: Asset = Asset::new(
    "text/css; charset=utf-8",
    true,
    include_bytes!("webui/app.css.gz"),
);
static EXT_SDK_PREACT_GZ: Asset = Asset::new(
    "application/javascript; charset=utf-8",
    true,
    include_bytes!("webui/ext-sdk-preact.mjs.gz"),
);
static EXT_SDK_HOST_GZ: Asset = Asset::new(
    "application/javascript; charset=utf-8",
    true,
    include_bytes!("webui/ext-sdk-sdk.mjs.gz"),
);

fn serve_cors_asset(asset: &'static Asset, headers: &HeaderMap) -> Response {
    let mut resp = asset.serve(headers);
    resp.headers_mut().insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    resp
}

pub fn serve_ext_sdk_preact(headers: &HeaderMap) -> Response {
    serve_cors_asset(&EXT_SDK_PREACT_GZ, headers)
}

pub fn serve_ext_sdk_host(headers: &HeaderMap) -> Response {
    serve_cors_asset(&EXT_SDK_HOST_GZ, headers)
}

const PROXY_BOOTSTRAP_HTML: &str = r#"<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover"><meta name="color-scheme" content="light dark"><title>MyGo Harness</title><link rel="icon" type="image/svg+xml" href="data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 64 64'%3E%3Cpath d='M5 54V10C5 7.79 6.79 6 9 6H15.8C17.28 6 18.66 6.74 19.48 7.97L32 26.2L44.52 7.97C45.34 6.74 46.72 6 48.2 6H55C57.21 6 59 7.79 59 10V54C59 56.21 57.21 58 55 58H50C47.79 58 46 56.21 46 54V27L35.1 43.1C33.6 45.3 30.4 45.3 28.9 43.1L18 27V54C18 56.21 16.21 58 14 58H9C6.79 58 5 56.21 5 54Z' fill='%234D6BFE'/%3E%3C/svg%3E"><script>(()=>{try{const t=localStorage.getItem('mygo_theme');const d=t==='dark'||(t!=='light'&&matchMedia('(prefers-color-scheme:dark)').matches);if(d)document.documentElement.dataset.theme='dark';}catch{}})();</script><style id="mygo-boot-css">:root{--bg:#f8fafc;--fg:#0f172a;--muted:#64748b;--card:#fff;--bd:#e2e8f0;--acc:#4d6bfe}[data-theme=dark]{--bg:#0b0f17;--fg:#e5e7eb;--muted:#94a3b8;--card:#111827;--bd:#1f2937;--acc:#637dff}*{box-sizing:border-box}html,body{margin:0;height:100%;background:var(--bg);color:var(--fg);font:14px/1.5 -apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif}.boot-wrap{min-height:100%;display:flex;align-items:center;justify-content:center;padding:24px}.boot-card{max-width:440px;width:100%;background:var(--card);border:1px solid var(--bd);border-radius:12px;padding:20px 22px;display:flex;flex-direction:column;gap:12px}.boot-title{font-weight:600;font-size:15px}.boot-msg{color:var(--muted);font-size:13px;word-break:break-word}.boot-actions{display:flex;gap:8px;margin-top:4px}.boot-btn{appearance:none;border:1px solid var(--bd);background:transparent;color:var(--fg);padding:7px 12px;border-radius:8px;font-size:13px;cursor:pointer;text-decoration:none;display:inline-flex;align-items:center}.boot-btn.pri{background:var(--acc);border-color:var(--acc);color:#fff}</style></head><body><div id="app"><div class="boot-wrap"><div class="boot-card"><div class="boot-title" id="boot-t">Loading remote node…</div><div class="boot-msg" id="boot-m"></div><div class="boot-actions" id="boot-a" style="display:none"><a class="boot-btn pri" href="/" id="boot-home">Back to local node</a><button type="button" class="boot-btn" id="boot-retry">Retry</button></div></div></div></div><script type="module">(async()=>{const lang=(()=>{try{const p=localStorage.getItem('mygo_lang');if(p==='zh'||p==='en')return p;}catch{}return(navigator.language||'').toLowerCase().startsWith('zh')?'zh':'en';})();const zh=lang==='zh';const $t=document.getElementById('boot-t'),$m=document.getElementById('boot-m'),$a=document.getElementById('boot-a'),$h=document.getElementById('boot-home'),$r=document.getElementById('boot-retry');if($t)$t.textContent=zh?'正在加载远端节点界面…':'Loading remote node UI…';if($h)$h.textContent=zh?'返回本机视角':'Back to local node';if($r){$r.textContent=zh?'重试':'Retry';$r.onclick=()=>location.reload();}const fail=(title,msg)=>{if($t)$t.textContent=title;if($m)$m.textContent=msg;if($a)$a.style.display='flex';};const match=/^\/nodes\/(nod_[a-z0-9]+)(?:\/|$)/.exec(location.pathname);if(!match){fail(zh?'无效的节点路径':'Invalid node URL',location.pathname);return;}const nodeId=match[1];if(location.pathname===`/nodes/${nodeId}`){history.replaceState(null,'',`/nodes/${nodeId}/${location.search}${location.hash}`);}let token='';const hp=new URLSearchParams(location.hash.slice(1));if(hp.has('token')){token=hp.get('token')||'';hp.delete('token');const rest=hp.toString();history.replaceState(null,'',location.pathname+location.search+(rest?`#${rest}`:''));try{if(token)localStorage.setItem('mygo_token',token);}catch{}}else{try{token=localStorage.getItem('mygo_token')||'';}catch{}}const base=`/nodes/${nodeId}/api`;const headers=token?{Authorization:`Bearer ${token}`}:{};const readErr=async(res)=>{try{const j=await res.json();if(j&&typeof j.error==='string'&&j.error)return j.error;}catch{}return`HTTP ${res.status}`;};try{const[cssRes,jsRes]=await Promise.all([fetch(`${base}/ui/app.css`,{headers,cache:'no-cache'}),fetch(`${base}/ui/app.js`,{headers,cache:'no-cache'})]);if(cssRes.status===401||jsRes.status===401){try{localStorage.removeItem('mygo_token');sessionStorage.setItem('mygo_return_to',location.pathname+location.search);}catch{}location.replace('/');return;}if(!cssRes.ok){fail(zh?'无法打开远端节点界面':'Unable to open remote node UI',await readErr(cssRes));return;}if(!jsRes.ok){fail(zh?'无法打开远端节点界面':'Unable to open remote node UI',await readErr(jsRes));return;}const[cssText,jsText]=await Promise.all([cssRes.text(),jsRes.text()]);const st=document.createElement('style');st.textContent=cssText;document.head.appendChild(st);const bootCss=document.getElementById('mygo-boot-css');if(bootCss)bootCss.remove();const blobUrl=URL.createObjectURL(new Blob([jsText],{type:'text/javascript'}));const sc=document.createElement('script');sc.type='module';sc.src=blobUrl;sc.onload=()=>URL.revokeObjectURL(blobUrl);sc.onerror=()=>{URL.revokeObjectURL(blobUrl);fail(zh?'远端前端脚本加载失败':'Failed to initialize remote UI','');};document.body.appendChild(sc);}catch(e){fail(zh?'连接本机服务失败':'Failed to reach local daemon',e instanceof Error?e.message:String(e));}})();</script></body></html>"#;

static PROXY_BOOTSTRAP: Asset = Asset::new(
    "text/html; charset=utf-8",
    false,
    PROXY_BOOTSTRAP_HTML.as_bytes(),
);

pub fn asset_routes() -> Router {
    Router::new()
        .route(
            "/ui/app.js",
            get(|headers: HeaderMap| async move { APP_JS_GZ.serve(&headers) }),
        )
        .route(
            "/ui/app.css",
            get(|headers: HeaderMap| async move { APP_CSS_GZ.serve(&headers) }),
        )
        .route(
            "/ui/ext-sdk/preact.mjs",
            get(|headers: HeaderMap| async move { serve_ext_sdk_preact(&headers) }),
        )
        .route(
            "/ui/ext-sdk/sdk.mjs",
            get(|headers: HeaderMap| async move { serve_ext_sdk_host(&headers) }),
        )
}

pub fn routes() -> Router {
    Router::new()
        .route(
            "/",
            get(|headers: HeaderMap| async move { INDEX_HTML.serve(&headers) }),
        )
        .route(
            "/nodes/{node_id}",
            get(|headers: HeaderMap| async move { PROXY_BOOTSTRAP.serve(&headers) }),
        )
        .route(
            "/nodes/{node_id}/",
            get(|headers: HeaderMap| async move { PROXY_BOOTSTRAP.serve(&headers) }),
        )
        .merge(asset_routes())
}
