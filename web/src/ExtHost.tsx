import { useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import { API_BASE, ApiError, apiFetchWithHeaders, errorMessage } from "./api.ts";
import { extensionApiUrl, extensionPagePath, requestExtensionApi, watchExtensionFrame } from "./extensionSecurity.ts";
import { useI18n } from "./i18n.ts";

export { invalidateExtensionFrames } from "./extensionSecurity.ts";

export const SAFE_MODE: boolean =
  typeof location !== "undefined" &&
  new URLSearchParams(location.search).get("safe") === "1";

export function safeModeUrl(enable: boolean): string {
  if (typeof location === "undefined") return enable ? "/?safe=1" : "/";
  const u = new URL(location.href);
  if (enable) u.searchParams.set("safe", "1");
  else u.searchParams.delete("safe");
  return u.pathname + u.search + u.hash;
}

export interface ExtFrameProps {
  extId: string;
  contentHash: string;
  path: string;
  branchId: string | null;
  nodeId?: string | null;
  node?: { id: string; revision_id: string; kind: string; props: unknown } | null;
  theme: "light" | "dark";
  locale?: "zh" | "en";
  title?: string;
  className?: string;
  autoHeight?: boolean;
  onToast?: (text: string, tone?: "ok" | "danger") => void;
  onClose?: () => void;
}

function rewriteSdkImportMap(html: string, extId: string, proof: string, origin: string): string {
  const sdkRoot = `${origin}/ui/ext-sdk/`;
  const patched = html.replaceAll("./__mygo_sdk/", () => sdkRoot);
  const bootstrap = `<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; img-src data: blob:; base-uri 'none'; form-action 'none'; object-src 'none'; frame-src 'none'; connect-src 'none'; script-src 'unsafe-inline' ${sdkRoot}">
<script>window.__MYGO_EXT_BOOT__={extId:${JSON.stringify(extId)},apiBase:${JSON.stringify(API_BASE)},port:new Promise(resolve=>{
  function receive(event){
    if(event.source!==parent || event.origin!==${JSON.stringify(origin)} || event.data?.type!=='mygo:ext-port' || event.ports.length!==1)return;
    window.removeEventListener('message',receive);
    const port=event.ports[0];
    port.postMessage({type:'mygo:ext-bound',proof:${JSON.stringify(proof)}});
    const leave=()=>{port.postMessage({type:'mygo:ext-disconnect'});port.close()};
    for(const event of ['pagehide','hashchange','popstate'])window.addEventListener(event,leave,{once:true});
    window.navigation?.addEventListener('navigate',leave,{once:true});
    resolve(port);
  }
  window.addEventListener('message',receive);
})};</script>`;
  // Install the listener before any package script, including in documents with an implicit head.
  return patched.replace(/^(?:\s*<!doctype\s+html[^>]*>)?/i, doctype => (doctype || "<!doctype html>") + bootstrap);
}

export function ExtFrame(props: ExtFrameProps) {
  const [generation, setGeneration] = useState(0);
  const { t } = useI18n();
  if (SAFE_MODE || !/^[0-9a-f]{64}$/.test(props.contentHash)) {
    return <div class="err-inline ext-frame-err">{t("Extension awaiting approval")}</div>;
  }
  const binding = [API_BASE, props.extId, props.contentHash, props.path, props.branchId, props.nodeId, props.node?.id, generation];
  return <ExtensionDocument key={JSON.stringify(binding)} {...props} reload={() => setGeneration(n => n + 1)} />;
}

function ExtensionDocument(props: ExtFrameProps & { reload: () => void }) {
  const { t } = useI18n();
  const { extId, contentHash, path } = props;
  const current = useRef(props);
  current.current = props;
  const session = useMemo(() => ({
    controller: new AbortController(),
    port: null as MessagePort | null,
    bound: false,
    requests: 0,
    proof: crypto.getRandomValues(new Uint32Array(4)).join("-"),
    origin: location.origin,
  }), []);
  const [srcDoc, setSrcDoc] = useState("");
  const [err, setErr] = useState("");
  const [height, setHeight] = useState(256);

  function disconnect() {
    session.controller.abort();
    session.bound = false;
    if (session.port) {
      session.port.onmessage = null;
      session.port.postMessage({ type: "mygo:ext-disconnect" });
      session.port.close();
      session.port = null;
    }
  }

  useLayoutEffect(() => {
    const signal = session.controller.signal;
    const unwatch = watchExtensionFrame(extId, () => {
      disconnect();
      current.current.reload();
    });
    const resume = (e: PageTransitionEvent) => { if (e.persisted) current.current.reload(); };
    window.addEventListener("pagehide", disconnect);
    window.addEventListener("pageshow", resume);
    void (async () => {
      const pageUrl = extensionApiUrl(extensionPagePath(extId, path), API_BASE, session.origin);
      const { data, headers } = await apiFetchWithHeaders<string>(pageUrl, { scope: "host", redirect: "error", signal });
      // The server computes this ETag from the very package and file it served, including via a node proxy.
      const servedHash = /^"([0-9a-f]{64})-[0-9a-f]{64}"$/.exec(headers.get("ETag") || "")?.[1];
      if (servedHash !== contentHash) throw new ApiError("Extension version changed", 409);
      if (headers.get("Content-Type")?.split(";")[0].trim().toLowerCase() !== "text/html" || typeof data !== "string") {
        throw new ApiError("Expected an HTML extension panel", 415);
      }
      if (!signal.aborted) setSrcDoc(rewriteSdkImportMap(data, extId, session.proof, session.origin));
    })().catch(e => { if (!signal.aborted) setErr(errorMessage(e)); });
    return () => {
      window.removeEventListener("pagehide", disconnect);
      window.removeEventListener("pageshow", resume);
      unwatch();
      disconnect();
    };
  }, [session]);

  function sendContext() {
    if (!session.bound) return;
    const { branchId, nodeId, node, theme, locale } = current.current;
    session.port?.postMessage({
      type: "mygo:ext-context", theme, locale: locale ?? "zh", branchId,
      nodeId: node?.id ?? nodeId ?? null,
      node: node ? { id: node.id, revision_id: node.revision_id, kind: node.kind, props: node.props } : null,
    });
  }
  useLayoutEffect(sendContext, [props.node, props.theme, props.locale]);

  function endDocument() {
    disconnect();
    setErr(current.current.locale === "en" ? "Extension panel disconnected" : "扩展面板已断开");
  }

  function connect(frame: HTMLIFrameElement) {
    const signal = session.controller.signal;
    if (signal.aborted) return;
    if (session.port || !frame.contentWindow) { endDocument(); return; }
    const { port1, port2 } = new MessageChannel();
    session.port = port1;
    port1.onmessageerror = endDocument;
    port1.onmessage = async ({ data: m }) => {
      if (signal.aborted || !m || typeof m !== "object") return;
      if (!session.bound) {
        if (m.type !== "mygo:ext-bound" || m.proof !== session.proof) { endDocument(); return; }
        session.bound = true;
        sendContext();
        return;
      }
      const live = current.current;
      if (m.type === "mygo:ext-disconnect") endDocument();
      else if (m.type === "mygo:ext-resize" && live.autoHeight && Number.isFinite(m.height)) {
        setHeight(Math.max(140, Math.min(560, Math.ceil(m.height))));
      } else if (m.type === "mygo:ext-close") live.onClose?.();
      else if (m.type === "mygo:ext-notify" && typeof m.text === "string") {
        live.onToast?.(m.text, m.tone === "ok" || m.tone === "danger" ? m.tone : undefined);
      } else if (m.type === "mygo:ext-req" && typeof m.reqId === "string" && typeof m.path === "string") {
        const reply = { type: "mygo:ext-res", reqId: m.reqId };
        if (session.requests >= 16) {
          port1.postMessage({ ...reply, ok: false, status: 429, error: "Extension request limit reached" });
          return;
        }
        session.requests++;
        try {
          const deadline = AbortSignal.any([signal, AbortSignal.timeout(30_000)]);
          const { data, status } = await requestExtensionApi(m.path, API_BASE, session.origin, extId, contentHash, m, deadline);
          if (!signal.aborted) port1.postMessage({ ...reply, ok: true, status, data });
        } catch (e) {
          if (!signal.aborted) port1.postMessage({
            ...reply, ok: false, status: e instanceof ApiError ? e.status : 0,
            error: errorMessage(e), data: e instanceof ApiError ? e.data : undefined,
          });
        } finally {
          session.requests--;
        }
      }
    };
    // A sandbox without allow-same-origin has an opaque origin. Only the bootstrapped document knows the proof.
    frame.contentWindow.postMessage({ type: "mygo:ext-port" }, "*", [port2]);
  }

  if (err) return <div class="err-inline ext-frame-err">{err}</div>;
  if (!srcDoc) return <div class="ext-frame-loading">{t("Loading…")}</div>;
  return <iframe
    title={props.title || extId} class={props.className || "ext-iframe"}
    style={props.autoHeight ? { height: `${height}px`, flex: "none" } : undefined}
    sandbox="allow-scripts allow-forms" referrerPolicy="no-referrer"
    srcDoc={srcDoc} onLoad={e => connect(e.currentTarget)}
  />;
}
