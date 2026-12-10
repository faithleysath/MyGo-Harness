import { ApiError, getToken } from "./api.ts";
import type { ExtFetchOpts } from "./ext-sdk/sdk-entry.ts";

/** The proxy receives the final absolute URL so fetch never reinterprets a normalized path. */
export function extensionApiUrl(path: string, apiBase: string, origin: string): string {
  const invalid = () => new ApiError("Expected a path within this node's API", 400);
  if (!path.startsWith("/") || path.startsWith("//") || /[\\\s\x00-\x1f\x7f#]/.test(path)) throw invalid();
  let url: URL;
  try {
    const pathname = decodeURIComponent(path.split("?", 1)[0]);
    if (pathname.startsWith("//") || /[\\\x00-\x1f\x7f]/.test(pathname) || pathname.split("/").includes("..")) throw invalid();
    url = new URL(apiBase + path, origin);
  } catch {
    throw invalid();
  }
  if (url.origin !== origin || !url.pathname.startsWith(`${apiBase}/`)) throw invalid();
  return url.href;
}

export function extensionPagePath(id: string, path: string): string {
  if (!/^[a-z0-9][a-z0-9_-]{0,63}$/.test(id)) throw new ApiError("Invalid extension ID", 400);
  const segments = path.split("/");
  if (segments.some(s => !s || s === "." || s === ".." || /[\\\x00-\x1f\x7f]/.test(s))) {
    throw new ApiError("Invalid extension file path", 400);
  }
  return `/ext/${id}/ui/${segments.map(encodeURIComponent).join("/")}`;
}

export function extensionHeaders(input: HeadersInit | undefined, id: string, hash: string): Headers {
  let headers: Headers;
  try {
    headers = new Headers(input);
  } catch {
    throw new ApiError("Invalid request headers", 400);
  }
  headers.delete("Authorization");
  headers.delete("Proxy-Authorization");
  headers.delete("Cookie");
  headers.set("X-MyGo-Extension-Id", id);
  headers.set("X-MyGo-Extension-Hash", hash);
  return headers;
}

const MAX_RESPONSE_BYTES = 4 * 1024 * 1024;

async function extensionResponseBody(response: Response): Promise<unknown> {
  const mime = (response.headers.get("Content-Type") || "").split(";", 1)[0].trim().toLowerCase();
  if (!response.body) return null;
  const reader = response.body.getReader();
  const chunks: Uint8Array<ArrayBuffer>[] = [];
  try {
    if (mime === "text/event-stream") throw new ApiError("Extension requests cannot consume event streams", 415);
    if (Number(response.headers.get("Content-Length")) > MAX_RESPONSE_BYTES) throw new ApiError("Extension response exceeds 4 MiB", 413);
    let length = 0;
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      length += value.byteLength;
      if (length > MAX_RESPONSE_BYTES) throw new ApiError("Extension response exceeds 4 MiB", 413);
      chunks.push(value);
    }
  } catch (e) {
    void reader.cancel().catch(() => {});
    throw e;
  } finally {
    reader.releaseLock();
  }
  const blob = new Blob(chunks);
  if (!blob.size) return null;
  if (mime === "application/json" || mime.endsWith("+json")) {
    const text = await blob.text();
    try { return JSON.parse(text); } catch { return text; }
  }
  if (!mime || mime.startsWith("text/") || mime.endsWith("xml") || mime === "application/javascript") return blob.text();
  return blob.arrayBuffer();
}

export async function requestExtensionApi(path: string, apiBase: string, origin: string, id: string, hash: string, opts: ExtFetchOpts, signal: AbortSignal) {
  const url = extensionApiUrl(path, apiBase, origin);
  const headers = extensionHeaders(opts.headers, id, hash);
  const token = getToken();
  if (token) headers.set("Authorization", `Bearer ${token}`);
  let body: BodyInit | undefined;
  if (opts.body != null) {
    if (opts.body instanceof Uint8Array) {
      if (!(opts.body.buffer instanceof ArrayBuffer)) throw new ApiError("Expected an unshared byte buffer", 400);
      body = new Uint8Array(opts.body.buffer, opts.body.byteOffset, opts.body.byteLength);
    } else if (typeof opts.body === "string" || opts.body instanceof Blob || opts.body instanceof ArrayBuffer) {
      body = opts.body;
    } else {
      if (!headers.has("Content-Type")) headers.set("Content-Type", "application/json");
      body = JSON.stringify(opts.body);
    }
  }
  const response = await fetch(url, {
    method: opts.method || "GET", headers, body, signal, redirect: "error",
    mode: "same-origin", credentials: "omit", cache: "no-store", referrerPolicy: "no-referrer",
  });
  const data = await extensionResponseBody(response);
  if (!response.ok) {
    const detail = data && typeof data === "object" && "error" in data ? data.error : data;
    throw new ApiError(typeof detail === "string" && detail || `HTTP ${response.status}`, response.status, data);
  }
  return { status: response.status, data };
}

const frames = new Map<string, Set<() => void>>();

export function watchExtensionFrame(id: string, revoke: () => void): () => void {
  const listeners = frames.get(id) ?? new Set();
  frames.set(id, listeners);
  listeners.add(revoke);
  return () => {
    listeners.delete(revoke);
    if (!listeners.size) frames.delete(id);
  };
}

export function invalidateExtensionFrames(id?: string): void {
  const groups = id ? [frames.get(id)] : frames.values();
  for (const group of groups) group?.forEach(revoke => revoke());
}
