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
  readonly status: number;
  readonly data?: unknown;

  constructor(message: string, status: number, data?: unknown) {
    super(message);
    this.status = status;
    this.data = data;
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
    return sessionStorage.getItem(TOKEN_KEY) || "";
  } catch {
    return "";
  }
}

export function setToken(token: string): void {
  hashToken = undefined;
  try {
    if (token) sessionStorage.setItem(TOKEN_KEY, token);
    else sessionStorage.removeItem(TOKEN_KEY);
  } catch {
    hashToken = token;
  }
}

export function consumeHashToken(): void {
  try { localStorage.removeItem(TOKEN_KEY); } catch {}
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

export function handleUnauthorized(response: Response, explicitToken?: string): boolean {
  if (response.status !== 401 || explicitToken !== undefined) return false;
  setToken("");
  onUnauthorized();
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
  redirect?: RequestRedirect;
}

export async function apiFetchWithHeaders<T = unknown>(
  path: string,
  opts: ApiFetchOptions = {}
): Promise<{ data: T; headers: Headers; status: number }> {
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
    redirect: opts.redirect,
  });

  handleUnauthorized(res, opts.token);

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
    throw new ApiError(msg, res.status, data);
  }
  return { data: data as T, headers: res.headers, status: res.status };
}

export async function apiFetch<T = unknown>(path: string, opts: ApiFetchOptions = {}): Promise<T> {
  const { data } = await apiFetchWithHeaders<T>(path, opts);
  return data;
}

export type RequestOptions = Omit<ApiFetchOptions, "method" | "body">;
