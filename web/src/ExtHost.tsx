import { useEffect, useRef, useState } from "preact/hooks";
import { PROXIED_NODE_ID, apiFetch, errorMessage } from "./api.ts";
import { useI18n } from "./i18n.ts";

export const SAFE_MODE: boolean =
  typeof location !== "undefined" &&
  new URLSearchParams(location.search).get("safe") === "1";

export function safeModeUrl(enable: boolean): string {
  if (typeof location === "undefined") return enable ? "/?safe=1" : "/";
  const u = new URL(location.href);
  if (enable) u.searchParams.set("safe", "1");
  else u.searchParams.delete("safe");
  return u.pathname + (u.search ? u.search : "") + u.hash;
}

export interface ExtFrameProps {
  extId: string;
  path: string;
  sessionId: string | null;
  theme: "light" | "dark";
  title?: string;
  className?: string;
  onToast?: (text: string, tone?: "default" | "ok" | "danger") => void;
}

function rewriteSdkImportMap(html: string, extId: string, sessionId: string | null, theme: "light" | "dark"): string {
  const origin = typeof location !== "undefined" ? location.origin : "";
  const preactUrl = `${origin}/ui/ext-sdk/preact.mjs`;
  const sdkUrl = `${origin}/ui/ext-sdk/sdk.mjs`;
  const apiBase = PROXIED_NODE_ID ? `/nodes/${PROXIED_NODE_ID}/api` : "";

  let patched = html
    .replaceAll("./__mygo_sdk/preact.mjs", preactUrl)
    .replaceAll("./__mygo_sdk/sdk.mjs", sdkUrl);

  const bootScript = `<script>window.__MYGO_EXT_ID__=${JSON.stringify(extId)};window.__MYGO_API_BASE__=${JSON.stringify(apiBase)};window.__MYGO_BRIDGE__=true;window.__MYGO_SESSION_ID__=${JSON.stringify(sessionId)};window.__MYGO_THEME__=${JSON.stringify(theme)};</script>`;
  if (patched.includes("<head>")) {
    patched = patched.replace("<head>", `<head>${bootScript}`);
  } else {
    patched = bootScript + patched;
  }
  return patched;
}

export function ExtFrame({
  extId,
  path,
  sessionId,
  theme,
  title,
  className = "ext-iframe",
  onToast,
}: ExtFrameProps) {
  const { t } = useI18n();
  const iframeRef = useRef<HTMLIFrameElement>(null);
  const [srcdoc, setSrcdoc] = useState<string>("");
  const [err, setErr] = useState<string>("");
  const [loading, setLoading] = useState<boolean>(true);
  const onToastRef = useRef(onToast);
  onToastRef.current = onToast;

  useEffect(() => {
    let alive = true;
    setLoading(true);
    setErr("");
    setSrcdoc("");
    const rel = path.replace(/^\/+/, "");
    apiFetch<string>(`/ext/${encodeURIComponent(extId)}/ui/${rel}`)
      .then((html) => {
        if (!alive) return;
        setSrcdoc(rewriteSdkImportMap(String(html || ""), extId, sessionId, theme));
        setLoading(false);
      })
      .catch((e) => {
        if (!alive) return;
        setErr(errorMessage(e));
        setLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [extId, path]);

  // Sync live theme & active session ID into sandboxed iframe
  useEffect(() => {
    iframeRef.current?.contentWindow?.postMessage({ type: "mygo:ext-theme", theme }, "*");
  }, [theme]);

  useEffect(() => {
    iframeRef.current?.contentWindow?.postMessage({ type: "mygo:ext-session", sessionId }, "*");
  }, [sessionId]);

  // Host RPC bridge: executes authenticated API requests on behalf of sandboxed iframe
  // without ever exposing raw Bearer tokens or DOM access to the extension.
  useEffect(() => {
    const onMessage = async (ev: MessageEvent) => {
      const win = iframeRef.current?.contentWindow;
      if (!win || ev.source !== win) return;
      const msg = ev.data;
      if (!msg || typeof msg !== "object") return;

      if (msg.type === "mygo:ext-ready") {
        win.postMessage({ type: "mygo:ext-theme", theme }, "*");
        win.postMessage({ type: "mygo:ext-session", sessionId }, "*");
        return;
      }
      if (msg.type === "mygo:ext-notify" && typeof msg.text === "string") {
        const tone = msg.tone === "ok" || msg.tone === "danger" ? msg.tone : "default";
        onToastRef.current?.(msg.text, tone);
        return;
      }
      if (msg.type === "mygo:ext-req" && typeof msg.reqId === "string" && typeof msg.path === "string") {
        try {
          const data = await apiFetch(msg.path, {
            method: typeof msg.method === "string" ? msg.method : "GET",
            headers: msg.headers && typeof msg.headers === "object" ? msg.headers : undefined,
            body: msg.body,
          });
          win.postMessage({ type: "mygo:ext-res", reqId: msg.reqId, ok: true, status: 200, data }, "*");
        } catch (e) {
          win.postMessage(
            {
              type: "mygo:ext-res",
              reqId: msg.reqId,
              ok: false,
              status: 500,
              error: errorMessage(e),
            },
            "*"
          );
        }
      }
    };
    window.addEventListener("message", onMessage);
    return () => window.removeEventListener("message", onMessage);
  }, [theme, sessionId]);

  if (loading) return <div class="muted" style="padding:16px">{t("Loading…")}</div>;
  if (err) return <div class="err-inline" style="margin:12px">{err}</div>;

  return (
    <iframe
      ref={iframeRef}
      title={title || extId}
      class={className}
      sandbox="allow-scripts allow-forms allow-downloads"
      srcDoc={srcdoc}
    />
  );
}
