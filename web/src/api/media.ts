import type { SavedMediaFile } from "../shared/types.ts";
import { apiFetch, ApiError, getToken, handleUnauthorized, resolveApiPath } from "./http.ts";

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
      handleUnauthorized(res);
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
    const clear = () => {
      if (mediaInFlight.get(cacheKey) === pending) mediaInFlight.delete(cacheKey);
    };
    void pending.then(clear, clear);
  }
  const entry = await pending;
  if (entry.evicted && !evictedMedia.has(cacheKey)) {
    return acquireAuthObjectUrl(cacheKey, apiPath);
  }
  return retainMediaEntry(cacheKey, entry);
}

export function acquireUploadUrl(id: string) {
  const path = `/uploads/${encodeURIComponent(id)}/raw`;
  return acquireAuthObjectUrl(path, path);
}

export function acquireMessagePartUrl(messageId: string, index: number) {
  const path = `/messages/${encodeURIComponent(messageId)}/parts/${index}/raw`;
  return acquireAuthObjectUrl(path, path);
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

export async function downloadAuthPath(apiPath: string, fileName: string): Promise<void> {
  const headers = new Headers();
  const token = getToken();
  if (token) headers.set("Authorization", `Bearer ${token}`);
  const res = await fetch(resolveApiPath(apiPath, "view"), { headers });
  handleUnauthorized(res);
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

export function uploadFile(file: File, mime: string) {
  const query = new URLSearchParams({ filename: file.name || "upload.bin" });
  return apiFetch<{ upload_id: string; filename: string; mime_type: string; byte_len: number; expires_at: number }>(`/uploads?${query}`, {
    method: "POST", headers: { "Content-Type": mime }, body: file,
  });
}

export function saveMediaPart(partPath: string, destination: string) {
  return apiFetch<{ entry: SavedMediaFile }>(`${partPath}/save`, { method: "POST", body: { path: destination } });
}
