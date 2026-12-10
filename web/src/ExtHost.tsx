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
  branchId: string | null;
  nodeId?: string | null;
  node?: unknown;
  theme: "light" | "dark";
  locale?: "zh" | "en";
  title?: string;
  className?: string;
  autoHeight?: boolean;
  onToast?: (text: string, tone?: "default" | "ok" | "danger") => void;
  onClose?: () => void;
}

function rewriteSdkImportMap(
  html: string,
  extId: string,
  branchId: string | null,
  nodeId: string | null,
  node: unknown,
  theme: "light" | "dark",
  locale: "zh" | "en"
): string {
  const origin = typeof location !== "undefined" ? location.origin : "";
  const preactUrl = `${origin}/ui/ext-sdk/preact.mjs`;
  const sdkUrl = `${origin}/ui/ext-sdk/sdk.mjs`;
  const apiBase = PROXIED_NODE_ID ? `/nodes/${PROXIED_NODE_ID}/api` : "";

  let patched = html
    .replaceAll("./__mygo_sdk/preact.mjs", preactUrl)
    .replaceAll("./__mygo_sdk/sdk.mjs", sdkUrl);

  const safeJson = (v: unknown) => JSON.stringify(v).replace(/<\/script/gi, "<\\/script");
  const bootScript = `<script>window.__MYGO_EXT_ID__=${safeJson(extId)};window.__MYGO_API_BASE__=${safeJson(apiBase)};window.__MYGO_BRIDGE__=true;window.__MYGO_BRANCH_ID__=${safeJson(branchId)};window.__MYGO_SESSION_ID__=${safeJson(branchId)};window.__MYGO_NODE_ID__=${safeJson(nodeId)};window.__MYGO_NODE__=${safeJson(node ?? null)};window.__MYGO_THEME__=${safeJson(theme)};window.__MYGO_LOCALE__=${safeJson(locale)};</script>`;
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
  branchId,
  nodeId = null,
  node = null,
  theme,
  locale = "zh",
  title,
  className = "ext-iframe",
  autoHeight = false,
  onToast,
  onClose,
}: ExtFrameProps) {
  const { t } = useI18n();
  const iframeRef = useRef<HTMLIFrameElement>(null);
  const [srcdoc, setSrcdoc] = useState<string>("");
  const [err, setErr] = useState<string>("");
  const [loading, setLoading] = useState<boolean>(true);
  const [frameHeight, setFrameHeight] = useState<number>(256);

  const liveRef = useRef({ extId, theme, branchId, nodeId, node, locale, autoHeight, onToast, onClose });
  liveRef.current = { extId, theme, branchId, nodeId, node, locale, autoHeight, onToast, onClose };

  useEffect(() => {
    let alive = true;
    setLoading(true);
    setErr("");
    setSrcdoc("");
    setFrameHeight(256);
    const rel = path.replace(/^\/+/, "");
    apiFetch<string>(`/ext/${encodeURIComponent(extId)}/ui/${rel}`)
      .then((html) => {
        if (!alive) return;
        const cur = liveRef.current;
        setSrcdoc(
          rewriteSdkImportMap(
            String(html || ""),
            extId,
            cur.branchId,
            cur.nodeId ?? null,
            cur.node ?? null,
            cur.theme,
            cur.locale
          )
        );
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

  // Sync live theme, locale, active branch & canvas node into sandboxed iframe
  useEffect(() => {
    iframeRef.current?.contentWindow?.postMessage({ type: "mygo:ext-theme", theme }, "*");
  }, [theme]);

  useEffect(() => {
    iframeRef.current?.contentWindow?.postMessage({ type: "mygo:ext-locale", locale }, "*");
  }, [locale]);

  useEffect(() => {
    iframeRef.current?.contentWindow?.postMessage({ type: "mygo:ext-branch", branchId }, "*");
    iframeRef.current?.contentWindow?.postMessage({ type: "mygo:ext-session", sessionId: branchId }, "*");
  }, [branchId]);

  useEffect(() => {
    if (nodeId !== null || node !== null) {
      iframeRef.current?.contentWindow?.postMessage({ type: "mygo:ext-node", nodeId, node }, "*");
    }
  }, [nodeId, node]);

  // Host RPC bridge: executes authenticated API requests on behalf of sandboxed iframe
  // without ever exposing raw Bearer tokens or DOM access to the extension.
  useEffect(() => {
    const onMessage = async (ev: MessageEvent) => {
      const win = iframeRef.current?.contentWindow;
      if (!win || ev.source !== win) return;
      const msg = ev.data;
      if (!msg || typeof msg !== "object") return;
      const cur = liveRef.current;

      if (msg.type === "mygo:ext-ready") {
        win.postMessage({ type: "mygo:ext-theme", theme: cur.theme }, "*");
        win.postMessage({ type: "mygo:ext-locale", locale: cur.locale }, "*");
        win.postMessage({ type: "mygo:ext-branch", branchId: cur.branchId }, "*");
        win.postMessage({ type: "mygo:ext-session", sessionId: cur.branchId }, "*");
        if (cur.nodeId !== null || cur.node !== null) {
          win.postMessage({ type: "mygo:ext-node", nodeId: cur.nodeId, node: cur.node }, "*");
        }
        return;
      }
      if (msg.type === "mygo:ext-resize" && cur.autoHeight && typeof msg.height === "number" && Number.isFinite(msg.height)) {
        const clamped = Math.max(140, Math.min(560, Math.ceil(msg.height)));
        setFrameHeight(clamped);
        return;
      }
      if (msg.type === "mygo:ext-close") {
        cur.onClose?.();
        return;
      }
      if (msg.type === "mygo:ext-notify" && typeof msg.text === "string") {
        const tone = msg.tone === "ok" || msg.tone === "danger" ? msg.tone : "default";
        cur.onToast?.(msg.text, tone);
        return;
      }
      if (msg.type === "mygo:ext-req" && typeof msg.reqId === "string" && typeof msg.path === "string") {
        const rawPath = msg.path.trim();
        const method = (typeof msg.method === "string" ? msg.method : "GET").toUpperCase();
        const pathname = rawPath.split(/[?#]/, 1)[0];
        const safeShape =
          rawPath.startsWith("/") &&
          !rawPath.startsWith("//") &&
          !pathname.includes("..") &&
          !pathname.includes("\\") &&
          !/[\s\x00-\x1f]/.test(rawPath);
        const ownApiPrefix = `/ext/${encodeURIComponent(cur.extId)}/api`;
        const isOwnApi = pathname === ownApiPrefix || pathname.startsWith(`${ownApiPrefix}/`);
        const mountedNodePrefix = cur.nodeId ? `/blocks/${encodeURIComponent(cur.nodeId)}` : "";
        const isOwnNodeAction =
          Boolean(mountedNodePrefix) &&
          ((method === "GET" && pathname === mountedNodePrefix) ||
            (method === "POST" &&
              (pathname === `${mountedNodePrefix}/action` ||
                pathname === `${mountedNodePrefix}/refresh`)));
        if (!safeShape || (!isOwnApi && !isOwnNodeAction)) {
          win.postMessage(
            {
              type: "mygo:ext-res",
              reqId: msg.reqId,
              ok: false,
              status: 403,
              error: `Extension iframe request not permitted: ${method} ${pathname}`,
            },
            "*"
          );
          return;
        }
        try {
          const data = await apiFetch(rawPath, {
            method,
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
  }, []);

  if (loading) return <div class="ext-frame-loading">{t("Loading…")}</div>;
  if (err) return <div class="err-inline ext-frame-err">{err}</div>;

  return (
    <iframe
      ref={iframeRef}
      title={title || extId}
      class={className}
      style={autoHeight ? { height: `${frameHeight}px`, flex: "none" } : undefined}
      sandbox="allow-scripts allow-forms allow-downloads"
      srcDoc={srcdoc}
    />
  );
}
