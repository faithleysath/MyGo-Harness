import type { BranchDiagnostics, ContextPreviewResp, RuntimeSnapshot, SseStatus, VfsEntryInfo } from "./types.ts";

const TOKEN_KEY = "mygo_token";
let hashToken: string | undefined;
let onUnauthorized: () => void = () => {};

const PROXY_PATH_MATCH =
  typeof location !== "undefined"
    ? /^\/nodes\/(nod_[a-z0-9]+)(?:\/|$)/.exec(location.pathname)
    : null;
export const PROXIED_NODE_ID: string | null = PROXY_PATH_MATCH ? PROXY_PATH_MATCH[1] : null;
export const API_BASE = PROXIED_NODE_ID ? `/nodes/${PROXIED_NODE_ID}/api` : "";

export function resolveApiPath(path: string, scope: "view" | "host" = "view"): string {
  if (scope === "host" || !API_BASE) return path;
  return path.startsWith("/") ? `${API_BASE}${path}` : `${API_BASE}/${path}`;
}

export function nodeWebuiUrl(nodeId: string | null): string {
  return nodeId ? `/nodes/${nodeId}/` : "/";
}

export function scopedStorageKey(base: string): string {
  return PROXIED_NODE_ID ? `${base}:${PROXIED_NODE_ID}` : base;
}

export class ApiError extends Error {
  status: number;

  constructor(message: string, status: number) {
    super(message);
    this.status = status;
  }
}

export function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

export function setUnauthorizedHandler(fn: () => void): void {
  onUnauthorized = fn;
}

export function getToken(): string {
  if (hashToken !== undefined) return hashToken;
  try {
    return localStorage.getItem(TOKEN_KEY) || "";
  } catch {
    return "";
  }
}

export function setToken(token: string): void {
  hashToken = undefined;
  try {
    if (token) localStorage.setItem(TOKEN_KEY, token);
    else localStorage.removeItem(TOKEN_KEY);
  } catch {
    if (token) hashToken = token;
  }
}

export function consumeHashToken(): void {
  const params = new URLSearchParams(location.hash.slice(1));
  if (!params.has("token")) return;
  hashToken = params.get("token") || "";
  params.delete("token");
  const rest = params.toString();
  history.replaceState(null, "", location.pathname + location.search + (rest ? `#${rest}` : ""));
}

export function persistHashToken(): void {
  if (hashToken) setToken(hashToken);
}

export function discardHashToken(): boolean {
  if (hashToken === undefined) return false;
  hashToken = "";
  return true;
}

export function makeIdempotencyKey(): string {
  return crypto.randomUUID?.() || `${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}

export interface ApiFetchOptions {
  method?: string;
  headers?: HeadersInit;
  body?: unknown;
  token?: string;
  signal?: AbortSignal;
  scope?: "view" | "host";
}

export async function apiFetchWithHeaders<T = unknown>(
  path: string,
  opts: ApiFetchOptions = {}
): Promise<{ data: T; headers: Headers }> {
  const headers = new Headers(opts.headers || {});
  const token = opts.token !== undefined ? opts.token : getToken();
  if (token) headers.set("Authorization", `Bearer ${token}`);

  let body: BodyInit | undefined;
  const rawBody = opts.body;
  if (rawBody !== undefined && rawBody !== null) {
    if (
      typeof rawBody === "string" ||
      rawBody instanceof Uint8Array ||
      rawBody instanceof Blob ||
      rawBody instanceof ArrayBuffer
    ) {
      body = rawBody as BodyInit;
    } else {
      if (!headers.has("Content-Type")) headers.set("Content-Type", "application/json");
      body = JSON.stringify(rawBody);
    }
  }

  const url = resolveApiPath(path, opts.scope || "view");
  const res = await fetch(url, {
    method: opts.method || "GET",
    headers,
    body,
    signal: opts.signal,
  });

  if (res.status === 401 && opts.token === undefined) {
    setToken("");
    onUnauthorized();
  }

  const text = res.status === 204 ? "" : await res.text();
  let data: unknown = null;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = text;
    }
  }

  if (!res.ok) {
    const obj = data && typeof data === "object" ? (data as { error?: unknown }) : null;
    const msg =
      (typeof obj?.error === "string" && obj.error) ||
      (typeof data === "string" && data) ||
      `HTTP ${res.status}`;
    throw new ApiError(msg, res.status);
  }
  return { data: data as T, headers: res.headers };
}

export async function apiFetch<T = unknown>(path: string, opts: ApiFetchOptions = {}): Promise<T> {
  const { data } = await apiFetchWithHeaders<T>(path, opts);
  return data;
}

export interface SseOptions {
  onOpen?: (view: string) => void;
  onEvent?: (name: string, data: unknown) => void;
  onStatus?: (status: SseStatus) => void;
  signal?: AbortSignal;
}

export function connectSse(path: string, { onOpen, onEvent, onStatus, signal }: SseOptions = {}): () => void {
  let active = true;
  let backoff = 500;
  let currentAbort: AbortController | null = null;

  const stop = () => {
    active = false;
    currentAbort?.abort();
  };
  if (signal) {
    if (signal.aborted) return stop;
    signal.addEventListener("abort", stop, { once: true });
  }

  void (async () => {
    while (active) {
      currentAbort = new AbortController();
      try {
        const headers = new Headers({ Accept: "text/event-stream" });
        const token = getToken();
        if (token) headers.set("Authorization", `Bearer ${token}`);
        const res = await fetch(resolveApiPath(path, "view"), { headers, signal: currentAbort.signal });
        if (res.status === 401) {
          setToken("");
          onUnauthorized();
          return;
        }
        if (!res.ok || !res.body) {
          throw new Error(`SSE HTTP ${res.status}`);
        }
        onOpen?.(res.headers.get("X-History-View") || "");
        onStatus?.("open");
        backoff = 500;

        const reader = res.body.getReader();
        const decoder = new TextDecoder();
        let buffer = "";
        let eventName = "";
        let dataLines: string[] = [];

        const dispatch = () => {
          if (!eventName && dataLines.length === 0) return;
          const raw = dataLines.join("\n");
          let parsed: unknown = raw;
          if (raw) {
            try {
              parsed = JSON.parse(raw);
            } catch {}
          }
          onEvent?.(eventName || "message", parsed);
          eventName = "";
          dataLines = [];
        };

        while (active) {
          const { value, done } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });
          let nl: number;
          while ((nl = buffer.indexOf("\n")) !== -1) {
            const line = buffer.slice(0, nl).replace(/\r$/, "");
            buffer = buffer.slice(nl + 1);
            if (line === "") {
              dispatch();
            } else if (line.startsWith(":")) {
              continue;
            } else if (line.startsWith("event:")) {
              eventName = line.slice(6).trim();
            } else if (line.startsWith("data:")) {
              dataLines.push(line.slice(5).replace(/^ /, ""));
            }
          }
        }
      } catch (err) {
        if (!active || (err instanceof Error && err.name === "AbortError")) break;
        onStatus?.("reconnecting");
      }
      if (!active) break;
      await new Promise((r) => setTimeout(r, backoff));
      backoff = Math.min(backoff * 2, 8000);
    }
  })();

  return stop;
}

interface MediaEntry {
  url: string;
  mimeType: string;
  refs: number;
  evicted: boolean;
}

const mediaCache = new Map<string, MediaEntry>();
const evictedMedia = new Map<string, MediaEntry>();
const mediaInFlight = new Map<string, Promise<MediaEntry>>();
const MAX_MEDIA_CACHE = 64;

function evictMediaIfNeeded(): void {
  while (mediaCache.size > MAX_MEDIA_CACHE) {
    const firstKey = mediaCache.keys().next().value;
    if (firstKey === undefined) break;
    const entry = mediaCache.get(firstKey);
    mediaCache.delete(firstKey);
    if (!entry) continue;
    entry.evicted = true;
    if (entry.refs <= 0) {
      URL.revokeObjectURL(entry.url);
    } else {
      evictedMedia.set(firstKey, entry);
    }
  }
}

function retainMediaEntry(
  id: string,
  entry: MediaEntry
): { url: string; mimeType: string; release: () => void } {
  entry.refs += 1;
  let released = false;
  return {
    url: entry.url,
    mimeType: entry.mimeType,
    release: () => {
      if (released) return;
      released = true;
      entry.refs -= 1;
      if (entry.refs <= 0 && entry.evicted) {
        if (evictedMedia.get(id) === entry) evictedMedia.delete(id);
        URL.revokeObjectURL(entry.url);
      }
    },
  };
}

export function invalidateMediaUrl(id: string, url?: string): void {
  const cached = mediaCache.get(id);
  if (cached && (!url || cached.url === url)) {
    mediaCache.delete(id);
    cached.evicted = true;
    if (cached.refs <= 0) URL.revokeObjectURL(cached.url);
    else evictedMedia.set(id, cached);
  }
  const evicted = evictedMedia.get(id);
  if (evicted && (!url || evicted.url === url) && evicted.refs <= 0) {
    evictedMedia.delete(id);
    URL.revokeObjectURL(evicted.url);
  }
}

export async function acquireAuthObjectUrl(
  cacheKey: string,
  apiPath: string
): Promise<{ url: string; mimeType: string; release: () => void }> {
  const cached = mediaCache.get(cacheKey);
  if (cached) {
    mediaCache.delete(cacheKey);
    mediaCache.set(cacheKey, cached);
    return retainMediaEntry(cacheKey, cached);
  }
  const liveEvicted = evictedMedia.get(cacheKey);
  if (liveEvicted) {
    evictedMedia.delete(cacheKey);
    liveEvicted.evicted = false;
    mediaCache.set(cacheKey, liveEvicted);
    evictMediaIfNeeded();
    return retainMediaEntry(cacheKey, liveEvicted);
  }
  let pending = mediaInFlight.get(cacheKey);
  if (!pending) {
    pending = (async () => {
      const headers = new Headers();
      const token = getToken();
      if (token) headers.set("Authorization", `Bearer ${token}`);
      const res = await fetch(resolveApiPath(apiPath, "view"), { headers });
      if (res.status === 401) {
        setToken("");
        onUnauthorized();
      }
      if (!res.ok) {
        let detail = `HTTP ${res.status}`;
        try {
          const ct = res.headers.get("Content-Type") || "";
          if (ct.includes("application/json")) {
            const j = (await res.json()) as { error?: string; message?: string };
            if (j?.error || j?.message) detail = j.error || j.message || detail;
          } else {
            const txt = (await res.text()).trim();
            if (txt && txt.length < 240) detail = txt;
          }
        } catch {}
        throw new ApiError(detail, res.status);
      }
      const mimeType = (res.headers.get("Content-Type") || "").split(";")[0].trim();
      const blob = await res.blob();
      const entry: MediaEntry = {
        url: URL.createObjectURL(blob),
        mimeType: mimeType || blob.type || "application/octet-stream",
        refs: 0,
        evicted: false,
      };
      mediaCache.set(cacheKey, entry);
      evictMediaIfNeeded();
      return entry;
    })();
    mediaInFlight.set(cacheKey, pending);
    void pending.finally(() => {
      if (mediaInFlight.get(cacheKey) === pending) mediaInFlight.delete(cacheKey);
    });
  }
  const entry = await pending;
  if (entry.evicted && !evictedMedia.has(cacheKey)) {
    return acquireAuthObjectUrl(cacheKey, apiPath);
  }
  return retainMediaEntry(cacheKey, entry);
}

export async function acquireMediaUrl(id: string): Promise<{ url: string; mimeType: string; release: () => void }> {
  return acquireAuthObjectUrl(`att:${id}`, `/attachments/${encodeURIComponent(id)}`);
}

export async function acquireBlobUrl(hash: string): Promise<{ url: string; mimeType: string; release: () => void }> {
  const clean = hash.replace(/^blake3_/, "");
  return acquireAuthObjectUrl(`blob:${clean}`, `/blobs/${encodeURIComponent(clean)}`);
}

export async function acquireVfsUrl(vfsPath: string): Promise<{ url: string; mimeType: string; release: () => void }> {
  const encoded = encodeVfsRawPath(vfsPath);
  return acquireAuthObjectUrl(`vfs:${vfsPath}`, `/vfs/raw/${encoded}`);
}

export async function acquireBlockFileUrl(
  blockId: string,
  cacheTag = ""
): Promise<{ url: string; mimeType: string; release: () => void }> {
  return acquireAuthObjectUrl(
    `blkfile:${blockId}:${cacheTag}`,
    `/blocks/${encodeURIComponent(blockId)}/file`
  );
}

export async function acquireNodeFsUrl(
  node: string,
  absPath: string
): Promise<{ url: string; mimeType: string; release: () => void }> {
  const q = new URLSearchParams({ path: absPath }).toString();
  return acquireAuthObjectUrl(
    `nodefs:${node}:${absPath}`,
    `/nodes/${encodeURIComponent(node)}/fs/raw?${q}`
  );
}

export async function importNodeFsToVfs(
  node: string,
  sourcePath: string,
  vfsPath?: string
): Promise<VfsEntryInfo> {
  return apiFetch<VfsEntryInfo>("/vfs/import-nodefs", {
    method: "POST",
    body: {
      node,
      source_path: sourcePath,
      ...(vfsPath ? { vfs_path: vfsPath } : {}),
    },
  });
}

/** Save a live non-VFS `file` block into `/files/<filename>` (zero-copy via backend blob_hash). */
export async function saveBlockToVfs(blockId: string, filename: string): Promise<string> {
  const stripped = (filename || blockId).trim().replace(/^\/?files\//, "");
  const safe = stripped.replace(/[/\\]+/g, "_").trim() || `${blockId}.bin`;
  const target = `/files/${safe}`;
  await apiFetch(`/blocks/${encodeURIComponent(blockId)}`, {
    method: "PATCH",
    body: { vfs_path: target },
  });
  return target;
}

/** Save an embedded `blob://` hash into VFS `/files/<filename>` (or restore to an explicit VFS path). */
export async function saveBlobToVfs(
  hash: string,
  filename: string,
  targetVfsPath?: string
): Promise<string> {
  const clean = hash.replace(/^blake3_/, "").trim();
  const safe = (filename || `blob_${clean.slice(0, 8)}.bin`).replace(/[/\\]+/g, "_").trim();
  const dest = targetVfsPath || `/files/${safe}`;
  const { url, mimeType, release } = await acquireBlobUrl(clean);
  try {
    const resp = await fetch(url);
    const buf = new Uint8Array(await resp.arrayBuffer());
    let bin = "";
    const CHUNK = 0x8000;
    for (let i = 0; i < buf.length; i += CHUNK) {
      bin += String.fromCharCode(...buf.subarray(i, i + CHUNK));
    }
    const b64 = btoa(bin);
    await apiFetch(`/vfs/file`, {
      method: "PUT",
      body: { path: dest, content_base64: b64, mime_type: mimeType || "application/octet-stream" },
    });
    return dest;
  } finally {
    release();
  }
}

export async function downloadAuthPath(apiPath: string, fileName: string): Promise<void> {
  const headers = new Headers();
  const token = getToken();
  if (token) headers.set("Authorization", `Bearer ${token}`);
  const res = await fetch(resolveApiPath(apiPath, "view"), { headers });
  if (res.status === 401) {
    setToken("");
    onUnauthorized();
  }
  if (!res.ok) throw new ApiError(`HTTP ${res.status}`, res.status);
  const blob = await res.blob();
  const url = URL.createObjectURL(blob);
  try {
    const a = document.createElement("a");
    a.href = url;
    a.download = fileName || "download";
    a.rel = "noopener";
    document.body.appendChild(a);
    a.click();
    a.remove();
  } finally {
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
}

export function formatCost(nanoUsd: number | null | undefined): string {
  if (nanoUsd == null) return "—";
  const usd = nanoUsd / 1e9;
  if (usd === 0) return "$0.00";
  if (usd < 0.0001) return `$${usd.toFixed(6)}`;
  if (usd < 0.1) return `$${usd.toFixed(4)}`;
  return `$${usd.toFixed(3)}`;
}

export function formatTokens(n: number | null | undefined): string {
  if (n == null) return "0";
  if (n >= 1e6) return `${(n / 1e6).toFixed(2)}M`;
  if (n >= 1e3) return `${(n / 1e3).toFixed(1)}k`;
  return String(n);
}

export interface TokenUsageFields {
  input_uncached_tokens?: number | null;
  cache_read_tokens?: number | null;
  cache_write_tokens?: number | null;
  output_tokens?: number | null;
}

export function totalInputTokens(u: TokenUsageFields | null | undefined): number {
  if (!u) return 0;
  return (u.input_uncached_tokens || 0) + (u.cache_read_tokens || 0) + (u.cache_write_tokens || 0);
}

export function totalCallTokens(u: TokenUsageFields | null | undefined): number {
  if (!u) return 0;
  return totalInputTokens(u) + (u.output_tokens || 0);
}

export function formatDuration(ms: number | null | undefined): string {
  if (ms == null || ms < 0) return "";
  if (ms < 1000) return `${Math.round(ms)}ms`;
  const sec = ms / 1000;
  if (sec < 60) return `${sec.toFixed(sec < 10 ? 1 : 0)}s`;
  const mins = Math.floor(sec / 60);
  const rem = Math.round(sec % 60);
  return rem ? `${mins}m ${rem}s` : `${mins}m`;
}

export function formatUptime(ms: number | null | undefined): string {
  if (ms == null || ms < 0) return "—";
  const sec = Math.floor(ms / 1000);
  if (sec < 60) return `${sec}s`;
  const min = Math.floor(sec / 60);
  if (min < 60) return `${min}m ${sec % 60}s`;
  const hrs = Math.floor(min / 60);
  if (hrs < 24) return `${hrs}h ${min % 60}m`;
  const days = Math.floor(hrs / 24);
  return `${days}d ${hrs % 24}h`;
}

export function formatBytesCompact(bytes: number | null | undefined): string {
  if (bytes == null || !Number.isFinite(bytes)) return "—";
  const abs = Math.abs(bytes);
  if (abs < 1024) return `${Math.round(bytes)} B`;
  if (abs < 1024 * 1024) return `${(bytes / 1024).toFixed(abs < 10 * 1024 ? 1 : 0)} KB`;
  if (abs < 1024 * 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(abs < 100 * 1024 * 1024 ? 1 : 0)} MB`;
  return `${(bytes / (1024 * 1024 * 1024)).toFixed(2)} GB`;
}

export function formatRate(bytesPerSec: number | null | undefined): string {
  if (bytesPerSec == null || !Number.isFinite(bytesPerSec) || bytesPerSec <= 0) return "—";
  return `${formatBytesCompact(bytesPerSec)}/s`;
}

export function formatTps(tps: number | null | undefined): string {
  if (tps == null || !Number.isFinite(tps) || tps <= 0) return "—";
  return `${tps >= 100 ? Math.round(tps) : tps.toFixed(1)} tok/s`;
}

export function getRuntime(signal?: AbortSignal): Promise<RuntimeSnapshot> {
  return apiFetch<RuntimeSnapshot>("/runtime", { signal });
}

export function getBranchDiagnostics(bid: string, signal?: AbortSignal): Promise<BranchDiagnostics> {
  return apiFetch<BranchDiagnostics>(`/branches/${encodeURIComponent(bid)}/diagnostics`, { signal });
}

export function getContextPreview(bid: string, signal?: AbortSignal): Promise<ContextPreviewResp> {
  return apiFetch<ContextPreviewResp>(`/branches/${encodeURIComponent(bid)}/context-preview`, { signal });
}

export function formatAbsTime(ms: number | null | undefined): string {
  if (!ms) return "";
  try {
    return new Date(ms).toLocaleString();
  } catch {
    return "";
  }
}

export async function copyText(text: string): Promise<boolean> {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    return false;
  }
}

export function encodeVfsRawPath(vfsPath: string): string {
  return vfsPath
    .replace(/^\/+/, "")
    .split("/")
    .filter(Boolean)
    .map(encodeURIComponent)
    .join("/");
}

export async function fetchVfsBlob(vfsPath: string, signal?: AbortSignal): Promise<Blob> {
  const encoded = encodeVfsRawPath(vfsPath);
  const headers = new Headers();
  const token = getToken();
  if (token) headers.set("Authorization", `Bearer ${token}`);
  const res = await fetch(resolveApiPath(`/vfs/raw/${encoded}`, "view"), { headers, signal });
  if (res.status === 401) {
    setToken("");
    onUnauthorized();
  }
  if (!res.ok) throw new ApiError(`HTTP ${res.status}`, res.status);
  return res.blob();
}

export async function fetchVfsBlobUrl(vfsPath: string, signal?: AbortSignal): Promise<string> {
  const blob = await fetchVfsBlob(vfsPath, signal);
  return URL.createObjectURL(blob);
}

export async function downloadVfsFile(vfsPath: string, fileName?: string): Promise<void> {
  const url = await fetchVfsBlobUrl(vfsPath);
  try {
    const a = document.createElement("a");
    a.href = url;
    a.download = fileName || vfsPath.split("/").filter(Boolean).pop() || "download";
    a.rel = "noopener";
    document.body.appendChild(a);
    a.click();
    a.remove();
  } finally {
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
}
