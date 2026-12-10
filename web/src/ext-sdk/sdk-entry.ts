export interface ExtFetchOpts {
  method?: string;
  headers?: Record<string, string>;
  body?: unknown;
}

export type ExtLocale = "zh" | "en";
type Theme = "light" | "dark";
interface ExtNode { id: string; revision_id: string; kind: string; props: unknown }

export interface MyGoExtSdk {
  readonly extId: string;
  readonly apiBase: string;
  readonly branchId: string | null;
  readonly sessionId: string | null;
  readonly nodeId: string | null;
  readonly node: ExtNode | null;
  readonly theme: Theme;
  readonly locale: ExtLocale;
  api: <T = unknown>(path: string, opts?: ExtFetchOpts) => Promise<T>;
  mygo: <T = unknown>(path: string, opts?: ExtFetchOpts) => Promise<T>;
  subscribeTheme: (cb: (theme: Theme) => void) => () => void;
  subscribeBranch: (cb: (branchId: string | null) => void) => () => void;
  subscribeSession: (cb: (sessionId: string | null) => void) => () => void;
  subscribeNode: (cb: (node: ExtNode | null, nodeId: string | null) => void) => () => void;
  subscribeLocale: (cb: (locale: ExtLocale) => void) => () => void;
  notify: (text: string, tone?: "default" | "ok" | "danger") => void;
  close: () => void;
}

declare global {
  interface Window {
    __MYGO_EXT_BOOT__?: { extId: string; apiBase: string; port: Promise<MessagePort> };
  }
}

export class ApiError extends Error {
  readonly status: number;
  readonly data: unknown;

  constructor(message: string, status: number, data?: unknown) {
    super(message);
    this.status = status;
    this.data = data;
  }
}

let instance: MyGoExtSdk | undefined;

export function createMyGoExtSdk(opts?: { extId?: string }): MyGoExtSdk {
  const boot = window.__MYGO_EXT_BOOT__;
  if (!boot || window.parent === window || (opts?.extId && opts.extId !== boot.extId)) {
    throw new Error("Open this extension in a MyGo panel");
  }
  if (instance) return instance;
  const { extId, apiBase } = boot;
  let theme: Theme = matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";
  let locale: ExtLocale = navigator.language?.toLowerCase().startsWith("zh") ? "zh" : "en";
  let branchId: string | null = null;
  let nodeId: string | null = null;
  let node: ExtNode | null = null;
  const themeSubs = new Set<(theme: Theme) => void>();
  const localeSubs = new Set<(locale: ExtLocale) => void>();
  const branchSubs = new Set<(id: string | null) => void>();
  const nodeSubs = new Set<(node: ExtNode | null, id: string | null) => void>();
  const pending = new Map<string, { resolve: (data: unknown) => void; reject: (err: Error) => void; timer: number }>();
  let sequence = 0;
  let closed = false;
  let observer: ResizeObserver | undefined;
  let raf = 0;
  let port: MessagePort | undefined;

  function disconnect() {
    closed = true;
    observer?.disconnect();
    cancelAnimationFrame(raf);
    port?.close();
    for (const req of pending.values()) {
      clearTimeout(req.timer);
      req.reject(new Error("Extension panel disconnected"));
    }
    pending.clear();
  }

  function receive({ data: msg }: MessageEvent) {
    if (!msg || closed) return;
    if (msg.type === "mygo:ext-disconnect") { disconnect(); return; }
    if (msg.type === "mygo:ext-res") {
      const req = pending.get(msg.reqId);
      if (!req) return;
      pending.delete(msg.reqId);
      clearTimeout(req.timer);
      if (msg.ok) req.resolve(msg.data);
      else req.reject(new ApiError(msg.error || `HTTP ${msg.status}`, msg.status, msg.data));
      return;
    }
    if (msg.type !== "mygo:ext-context") return;
    const nextTheme: Theme = msg.theme === "dark" ? "dark" : "light";
    const nextLocale: ExtLocale = msg.locale === "zh" ? "zh" : "en";
    document.documentElement.dataset.theme = nextTheme === "dark" ? "dark" : "";
    document.documentElement.style.colorScheme = nextTheme;
    document.documentElement.lang = nextLocale === "zh" ? "zh-CN" : "en";
    if (theme !== nextTheme) { theme = nextTheme; themeSubs.forEach(fn => fn(theme)); }
    if (locale !== nextLocale) { locale = nextLocale; localeSubs.forEach(fn => fn(locale)); }
    if (branchId !== msg.branchId) { branchId = msg.branchId; branchSubs.forEach(fn => fn(branchId)); }
    if (nodeId !== msg.nodeId || node?.revision_id !== msg.node?.revision_id) {
      nodeId = msg.nodeId;
      node = msg.node;
      nodeSubs.forEach(fn => fn(node, nodeId));
    }
  }

  const ready = boot.port.then(p => {
    if (closed) { p.close(); throw new Error("Extension panel disconnected"); }
    port = p;
    p.onmessage = receive;
    p.onmessageerror = disconnect;
    p.addEventListener("close", disconnect);
    let lastHeight = 0;
    const reportHeight = () => {
      raf = 0;
      const height = document.body?.offsetHeight ?? 0;
      if (height > 0 && height !== lastHeight) {
        lastHeight = height;
        p.postMessage({ type: "mygo:ext-resize", height });
      }
    };
    reportHeight();
    if (typeof ResizeObserver === "function" && document.body) {
      observer = new ResizeObserver(() => { if (!raf) raf = requestAnimationFrame(reportHeight); });
      observer.observe(document.body);
    }
    return p;
  });
  window.addEventListener("pagehide", disconnect, { once: true });

  function request<T>(path: string, opts?: ExtFetchOpts): Promise<T> {
    if (closed) return Promise.reject(new Error("Extension panel disconnected"));
    const reqId = String(++sequence);
    return new Promise<T>((resolve, reject) => {
      const fail = (error: Error) => {
        const req = pending.get(reqId);
        if (!req) return;
        pending.delete(reqId);
        clearTimeout(req.timer);
        reject(error);
      };
      const timer = window.setTimeout(() => fail(new Error("Host request timed out")), 30_000);
      pending.set(reqId, { resolve: resolve as (v: unknown) => void, reject, timer });
      void ready.then(p => {
        if (pending.has(reqId)) p.postMessage({ type: "mygo:ext-req", reqId, path, method: opts?.method, headers: opts?.headers, body: opts?.body });
      }).catch(fail);
    });
  }

  const subscribeBranch: MyGoExtSdk["subscribeBranch"] = cb => {
    branchSubs.add(cb);
    cb(branchId);
    return () => branchSubs.delete(cb);
  };
  function post(message: unknown) {
    void ready.then(p => { if (!closed) p.postMessage(message); }).catch(() => {});
  }
  const relative = (path: string) => path.startsWith("/") ? path : `/${path}`;
  instance = {
    extId, apiBase,
    get branchId() { return branchId; },
    get sessionId() { return branchId; },
    get nodeId() { return nodeId; },
    get node() { return node; },
    get theme() { return theme; },
    get locale() { return locale; },
    api: (path, opts) => request(`/ext/${encodeURIComponent(extId)}/api${relative(path)}`, opts),
    mygo: (path, opts) => request(relative(path), opts),
    subscribeBranch,
    subscribeSession: subscribeBranch,
    subscribeNode(cb) { nodeSubs.add(cb); cb(node, nodeId); return () => nodeSubs.delete(cb); },
    subscribeTheme(cb) { themeSubs.add(cb); cb(theme); return () => themeSubs.delete(cb); },
    subscribeLocale(cb) { localeSubs.add(cb); cb(locale); return () => localeSubs.delete(cb); },
    notify: (text, tone = "default") => post({ type: "mygo:ext-notify", text, tone }),
    close: () => post({ type: "mygo:ext-close" }),
  };
  return instance;
}
