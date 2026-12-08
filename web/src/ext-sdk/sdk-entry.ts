export interface ExtFetchOpts {
  method?: string;
  headers?: Record<string, string>;
  body?: unknown;
}

export type ExtLocale = "zh" | "en";

export interface MyGoExtSdk {
  extId: string;
  apiBase: string;
  branchId: string | null;
  sessionId: string | null;
  nodeId: string | null;
  node: unknown;
  theme: "light" | "dark";
  locale: ExtLocale;
  api: <T = unknown>(path: string, opts?: ExtFetchOpts) => Promise<T>;
  mygo: <T = unknown>(path: string, opts?: ExtFetchOpts) => Promise<T>;
  subscribeTheme: (cb: (theme: "light" | "dark") => void) => () => void;
  subscribeBranch: (cb: (branchId: string | null) => void) => () => void;
  subscribeSession: (cb: (sessionId: string | null) => void) => () => void;
  subscribeNode: (cb: (node: unknown, nodeId: string | null) => void) => () => void;
  subscribeLocale: (cb: (locale: ExtLocale) => void) => () => void;
  notify: (text: string, tone?: "default" | "ok" | "danger") => void;
  close: () => void;
}

declare global {
  interface Window {
    __MYGO_EXT_ID__?: string;
    __MYGO_API_BASE__?: string;
    __MYGO_BRIDGE__?: boolean;
    __MYGO_BRANCH_ID__?: string | null;
    __MYGO_SESSION_ID__?: string | null;
    __MYGO_NODE_ID__?: string | null;
    __MYGO_NODE__?: unknown;
    __MYGO_THEME__?: "light" | "dark";
    __MYGO_LOCALE__?: ExtLocale;
  }
}

function detectExtId(): string {
  if (typeof window !== "undefined" && window.__MYGO_EXT_ID__) {
    return window.__MYGO_EXT_ID__;
  }
  if (typeof location !== "undefined") {
    const m = /\/ext\/([a-z0-9_-]+)\/ui(?:\/|$)/.exec(location.pathname);
    if (m) return m[1];
  }
  return "";
}

function detectApiBase(): string {
  if (typeof window !== "undefined" && typeof window.__MYGO_API_BASE__ === "string") {
    return window.__MYGO_API_BASE__;
  }
  if (typeof location !== "undefined") {
    const m = /^(\/nodes\/nod_[a-z0-9]+\/api)\//.exec(location.pathname);
    if (m) return m[1];
  }
  return "";
}

function initialTheme(): "light" | "dark" {
  if (typeof window !== "undefined" && (window.__MYGO_THEME__ === "dark" || window.__MYGO_THEME__ === "light")) {
    return window.__MYGO_THEME__;
  }
  if (typeof matchMedia === "function" && matchMedia("(prefers-color-scheme: dark)").matches) {
    return "dark";
  }
  return "light";
}

function initialLocale(): ExtLocale {
  if (typeof window !== "undefined" && (window.__MYGO_LOCALE__ === "zh" || window.__MYGO_LOCALE__ === "en")) {
    return window.__MYGO_LOCALE__;
  }
  if (typeof navigator !== "undefined" && navigator.language?.toLowerCase().startsWith("zh")) {
    return "zh";
  }
  return "en";
}

function applyThemeToDoc(theme: "light" | "dark"): void {
  if (typeof document === "undefined") return;
  document.documentElement.dataset.theme = theme === "dark" ? "dark" : "";
  let meta = document.querySelector<HTMLMetaElement>('meta[name="color-scheme"]');
  if (!meta && document.head) {
    meta = document.createElement("meta");
    meta.name = "color-scheme";
    document.head.appendChild(meta);
  }
  if (meta) meta.content = theme;
}

function applyLocaleToDoc(locale: ExtLocale): void {
  if (typeof document === "undefined") return;
  document.documentElement.lang = locale === "zh" ? "zh-CN" : "en";
}

export function createMyGoExtSdk(opts?: { extId?: string }): MyGoExtSdk {
  const extId = opts?.extId || detectExtId();
  const apiBase = detectApiBase();
  const useBridge = Boolean(
    typeof window !== "undefined" && window.__MYGO_BRIDGE__ && window.parent && window.parent !== window
  );

  let currentTheme: "light" | "dark" = initialTheme();
  let currentLocale: ExtLocale = initialLocale();
  let currentBranchId: string | null =
    typeof window !== "undefined"
      ? window.__MYGO_BRANCH_ID__ || window.__MYGO_SESSION_ID__ || null
      : null;
  let currentNodeId: string | null =
    typeof window !== "undefined" && typeof window.__MYGO_NODE_ID__ === "string"
      ? window.__MYGO_NODE_ID__
      : null;
  let currentNode: unknown = typeof window !== "undefined" ? (window.__MYGO_NODE__ ?? null) : null;
  applyThemeToDoc(currentTheme);
  applyLocaleToDoc(currentLocale);

  const themeSubs = new Set<(t: "light" | "dark") => void>();
  const branchSubs = new Set<(bid: string | null) => void>();
  const nodeSubs = new Set<(node: unknown, nodeId: string | null) => void>();
  const localeSubs = new Set<(l: ExtLocale) => void>();
  const pendingReqs = new Map<
    string,
    { resolve: (v: unknown) => void; reject: (e: Error) => void }
  >();
  let seq = 0;

  if (typeof window !== "undefined") {
    window.addEventListener("message", (ev: MessageEvent) => {
      const msg = ev.data;
      if (!msg || typeof msg !== "object") return;
      if (msg.type === "mygo:ext-res" && typeof msg.reqId === "string") {
        const p = pendingReqs.get(msg.reqId);
        if (!p) return;
        pendingReqs.delete(msg.reqId);
        if (msg.ok) p.resolve(msg.data);
        else p.reject(new Error(msg.error || `HTTP ${msg.status || 500}`));
      } else if (msg.type === "mygo:ext-theme" && (msg.theme === "dark" || msg.theme === "light")) {
        currentTheme = msg.theme;
        applyThemeToDoc(currentTheme);
        for (const fn of themeSubs) fn(currentTheme);
      } else if (msg.type === "mygo:ext-locale" && (msg.locale === "zh" || msg.locale === "en")) {
        currentLocale = msg.locale;
        applyLocaleToDoc(currentLocale);
        for (const fn of localeSubs) fn(currentLocale);
      } else if (msg.type === "mygo:ext-branch") {
        currentBranchId = typeof msg.branchId === "string" ? msg.branchId : null;
        for (const fn of branchSubs) fn(currentBranchId);
      } else if (msg.type === "mygo:ext-session") {
        const next = typeof msg.sessionId === "string" ? msg.sessionId : null;
        if (next !== currentBranchId) {
          currentBranchId = next;
          for (const fn of branchSubs) fn(currentBranchId);
        }
      } else if (msg.type === "mygo:ext-node") {
        currentNodeId = typeof msg.nodeId === "string" ? msg.nodeId : null;
        currentNode = msg.node ?? null;
        for (const fn of nodeSubs) fn(currentNode, currentNodeId);
      }
    });

    if (useBridge) {
      window.parent.postMessage({ type: "mygo:ext-ready", extId }, "*");

      // Report intrinsic body height to host so modal frames hug their content tightly.
      let lastSentHeight = 0;
      let rafId = 0;
      const reportHeight = () => {
        rafId = 0;
        if (!document.body) return;
        const h = Math.ceil(document.body.offsetHeight);
        if (h > 0 && h !== lastSentHeight) {
          lastSentHeight = h;
          window.parent.postMessage({ type: "mygo:ext-resize", height: h }, "*");
        }
      };
      const scheduleHeight = () => {
        if (!rafId) rafId = requestAnimationFrame(reportHeight);
      };
      const attachResizeObserver = () => {
        if (!document.body) return;
        scheduleHeight();
        if (typeof ResizeObserver === "function") {
          const ro = new ResizeObserver(scheduleHeight);
          ro.observe(document.body);
        }
      };
      if (document.body) attachResizeObserver();
      else window.addEventListener("DOMContentLoaded", attachResizeObserver, { once: true });
    }
  }

  async function requestViaBridge<T>(path: string, reqOpts?: ExtFetchOpts): Promise<T> {
    const reqId = `r_${++seq}_${Date.now()}`;
    return new Promise<T>((resolve, reject) => {
      pendingReqs.set(reqId, { resolve: resolve as (v: unknown) => void, reject });
      window.parent.postMessage(
        {
          type: "mygo:ext-req",
          reqId,
          path,
          method: reqOpts?.method || "GET",
          headers: reqOpts?.headers || {},
          body: reqOpts?.body,
        },
        "*"
      );
      setTimeout(() => {
        if (pendingReqs.has(reqId)) {
          pendingReqs.delete(reqId);
          reject(new Error("host bridge request timed out"));
        }
      }, 30_000);
    });
  }

  async function requestDirect<T>(path: string, reqOpts?: ExtFetchOpts): Promise<T> {
    const headers = new Headers(reqOpts?.headers || {});
    try {
      const tok = localStorage.getItem("mygo_token");
      if (tok && !headers.has("Authorization")) headers.set("Authorization", `Bearer ${tok}`);
    } catch {}
    let body: BodyInit | undefined;
    if (reqOpts?.body !== undefined && reqOpts?.body !== null) {
      if (typeof reqOpts.body === "string") {
        body = reqOpts.body;
      } else {
        if (!headers.has("Content-Type")) headers.set("Content-Type", "application/json");
        body = JSON.stringify(reqOpts.body);
      }
    }
    const url = apiBase ? `${apiBase}${path.startsWith("/") ? path : `/${path}`}` : path;
    const res = await fetch(url, { method: reqOpts?.method || "GET", headers, body });
    const txt = res.status === 204 ? "" : await res.text();
    let data: unknown = null;
    if (txt) {
      try {
        data = JSON.parse(txt);
      } catch {
        data = txt;
      }
    }
    if (!res.ok) {
      const errMsg =
        data && typeof data === "object" && "error" in data && typeof (data as { error?: unknown }).error === "string"
          ? String((data as { error: string }).error)
          : `HTTP ${res.status}`;
      throw new Error(errMsg);
    }
    return data as T;
  }

  const doReq = <T>(path: string, reqOpts?: ExtFetchOpts): Promise<T> =>
    useBridge ? requestViaBridge<T>(path, reqOpts) : requestDirect<T>(path, reqOpts);

  return {
    extId,
    apiBase,
    get branchId() {
      return currentBranchId;
    },
    get sessionId() {
      return currentBranchId;
    },
    get nodeId() {
      return currentNodeId;
    },
    get node() {
      return currentNode;
    },
    get theme() {
      return currentTheme;
    },
    get locale() {
      return currentLocale;
    },
    api<T = unknown>(path: string, reqOpts?: ExtFetchOpts): Promise<T> {
      const norm = path.startsWith("/") ? path : `/${path}`;
      return doReq<T>(`/ext/${encodeURIComponent(extId)}/api${norm}`, reqOpts);
    },
    mygo<T = unknown>(path: string, reqOpts?: ExtFetchOpts): Promise<T> {
      const norm = path.startsWith("/") ? path : `/${path}`;
      return doReq<T>(norm, reqOpts);
    },
    subscribeTheme(cb: (theme: "light" | "dark") => void): () => void {
      themeSubs.add(cb);
      cb(currentTheme);
      return () => themeSubs.delete(cb);
    },
    subscribeBranch(cb: (branchId: string | null) => void): () => void {
      branchSubs.add(cb);
      cb(currentBranchId);
      return () => branchSubs.delete(cb);
    },
    subscribeSession(cb: (sessionId: string | null) => void): () => void {
      branchSubs.add(cb);
      cb(currentBranchId);
      return () => branchSubs.delete(cb);
    },
    subscribeNode(cb: (node: unknown, nodeId: string | null) => void): () => void {
      nodeSubs.add(cb);
      cb(currentNode, currentNodeId);
      return () => nodeSubs.delete(cb);
    },
    subscribeLocale(cb: (locale: ExtLocale) => void): () => void {
      localeSubs.add(cb);
      cb(currentLocale);
      return () => localeSubs.delete(cb);
    },
    notify(text: string, tone: "default" | "ok" | "danger" = "default"): void {
      if (useBridge) {
        window.parent.postMessage({ type: "mygo:ext-notify", text, tone }, "*");
      }
    },
    close(): void {
      if (useBridge) {
        window.parent.postMessage({ type: "mygo:ext-close" }, "*");
      }
    },
  };
}
