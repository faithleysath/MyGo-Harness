import { acquireEntryUrl, acquireVfsUrl, downloadVfsFile, entryRawPath } from "../api/vfs.ts";
import { acquireMessagePartUrl, acquireNodeFsUrl, acquireUploadUrl, downloadAuthPath } from "../api/media.ts";
import { API_BASE } from "../api/http.ts";

type Resource =
  | { kind: "entry"; id: string; revision?: string; raw: boolean }
  | { kind: "upload"; id: string }
  | { kind: "part"; id: string; index: number }
  | { kind: "vfs"; path: string }
  | { kind: "nodefs"; node: string; path: string };

export function parseMarkdownResource(uri: string): Resource | null {
  let path = uri;
  const entry = /^entry:\/\/(ent_[a-z0-9]+)(?:\?rev=(rev_[a-z0-9]+))?$/.exec(uri);
  if (entry) return { kind: "entry", id: entry[1], revision: entry[2], raw: false };
  try {
    if (uri.startsWith("vfs://")) {
      const decoded = decodeURIComponent(uri.slice(6).split(/[?#]/, 1)[0]);
      return decoded ? { kind: "vfs", path: "/" + decoded.replace(/^\/+/, "") } : null;
    }
    if (uri.startsWith("nodefs://")) {
      const parts = /^nodefs:\/\/([^/?#]+)(\/[^?#]*)(?:[?#].*)?$/.exec(uri);
      return parts ? { kind: "nodefs", node: decodeURIComponent(parts[1]), path: decodeURIComponent(parts[2]) } : null;
    }
    if (/^https?:\/\//i.test(uri)) {
      const url = new URL(uri);
      if (typeof location === "undefined" || url.origin !== location.origin || url.username || url.password || !url.pathname.startsWith(`${API_BASE}/`)) return null;
      path = url.pathname + url.search;
    }
  } catch { return null; }
  if (API_BASE && path.startsWith(`${API_BASE}/`)) path = path.slice(API_BASE.length);
  const rawEntry = /^\/entries\/(ent_[a-z0-9]+)\/raw(?:\?rev=(rev_[a-z0-9]+))?$/.exec(path);
  if (rawEntry) return { kind: "entry", id: rawEntry[1], revision: rawEntry[2], raw: true };
  const upload = /^\/uploads\/(upl_[a-z0-9]+)\/raw$/.exec(path);
  if (upload) return { kind: "upload", id: upload[1] };
  const part = /^\/messages\/(msg_[a-z0-9]+)\/parts\/(\d+)\/raw$/.exec(path);
  if (part && Number.isSafeInteger(Number(part[2]))) return { kind: "part", id: part[1], index: Number(part[2]) };
  return null;
}

export function acquireMarkdownResource(resource: Resource) {
  switch (resource.kind) {
    case "entry": return acquireEntryUrl(resource.id, resource.revision);
    case "upload": return acquireUploadUrl(resource.id);
    case "part": return acquireMessagePartUrl(resource.id, resource.index);
    case "nodefs": return acquireNodeFsUrl(resource.node, resource.path);
    case "vfs": return acquireVfsUrl(resource.path);
  }
}

export function downloadMarkdownResource(resource: Resource, filename: string) {
  switch (resource.kind) {
    case "entry": return downloadAuthPath(entryRawPath(resource.id, resource.revision), filename);
    case "upload": return downloadAuthPath(`/uploads/${resource.id}/raw`, filename);
    case "part": return downloadAuthPath(`/messages/${resource.id}/parts/${resource.index}/raw`, filename);
    case "nodefs": return downloadAuthPath(`/nodes/${encodeURIComponent(resource.node)}/fs/raw?${new URLSearchParams({ path: resource.path })}`, filename);
    case "vfs": return downloadVfsFile(resource.path, filename);
  }
}
