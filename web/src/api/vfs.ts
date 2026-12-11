import type {
  ExtNode,
  EntryQuery,
  FileWriteReceipt,
  MergeResult,
  VfsListing,
  VfsReadResp,
  VfsSnapshotView,
  VfsEntryInfo,
} from "../types.ts";
import type { RequestOptions } from "./http.ts";
import { apiFetch, ApiError } from "./http.ts";
import { acquireAuthObjectUrl, downloadAuthPath } from "./media.ts";

export function entryRawPath(id: string, revision?: string | null): string {
  const path = `/entries/${encodeURIComponent(id)}/raw`;
  return revision ? `${path}?rev=${encodeURIComponent(revision)}` : path;
}

export async function acquireEntryUrl(id: string, revision?: string | null) {
  const rev = revision || (await getVfsEntry(id)).revision_id;
  if (!rev) throw new ApiError("Select a single file revision", 409);
  const path = entryRawPath(id, rev);
  return acquireAuthObjectUrl(path, path);
}

export async function resolveVfsFile(path: string, signal?: AbortSignal) {
  const parent = path.slice(0, path.lastIndexOf("/")) || "/";
  const { entries } = await listVfsEntries({ path: parent }, { signal });
  const file = entries.find((entry) => entry.path === path && entry.entry_type === "file");
  if (!file?.entry_id) throw new ApiError("File not found", 404);
  if (!file.revision_id) throw new ApiError("Select a single file revision", 409);
  return { id: file.entry_id, revision: file.revision_id };
}

export async function acquireVfsUrl(path: string) {
  const { id, revision } = await resolveVfsFile(path);
  return acquireEntryUrl(id, revision);
}

export async function importNodeFsToVfs(
  node: string,
  sourcePath: string,
  vfsPath?: string,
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

export async function downloadVfsFile(vfsPath: string, fileName?: string): Promise<void> {
  const { id, revision } = await resolveVfsFile(vfsPath);
  await downloadAuthPath(entryRawPath(id, revision), fileName || vfsPath.split("/").pop() || "download");
}

export function listVfsEntries(
  query: { path?: string; directory_id?: string; recursive?: boolean },
  options: RequestOptions = {},
) {
  const params = new URLSearchParams();
  if (query.directory_id) params.set("directory_id", query.directory_id);
  if (query.path) params.set("path", query.path);
  if (query.recursive) params.set("recursive", "true");
  return apiFetch<VfsListing>(`/vfs?${params}`, options);
}

export function previewVfsFile(path: string, maxBytes: number, options: RequestOptions = {}) {
  const query = new URLSearchParams({ path, max_bytes: String(maxBytes) });
  return apiFetch<VfsReadResp>(`/vfs/file?${query}`, options);
}

export function moveVfsTree(body: { from: string; to: string }) {
  return apiFetch<{ moved: number }>("/vfs/move", { method: "POST", body });
}

export function makeVfsDirectory(body: { path: string }) {
  return apiFetch<VfsEntryInfo>("/vfs/mkdir", { method: "POST", body });
}

export function createResourceExtNode(body: {
  parent_id?: string | null;
  name: string;
  ext_kind: string;
  title?: string | null;
  props: Record<string, unknown>;
}) {
  return apiFetch<ExtNode>("/entries/ext", { method: "POST", body });
}

type WriteVfsFileInput = {
  path?: string | null;
  content?: string | null;
  content_base64?: string | null;
  mime_type?: string | null;
  base_revision?: string | null;
  parent_ids?: Array<string> | null;
  blob_hash?: string | null;
  entry_id?: string | null;
  command_id?: string | null;
};

export function writeVfsFile(body: WriteVfsFileInput) {
  return apiFetch<FileWriteReceipt>("/vfs/file", { method: "PUT", body });
}

export function deleteVfsEntry(path: string, recursive: boolean) {
  const query = new URLSearchParams({ path, recursive: String(recursive) });
  return apiFetch<{ removed: number }>(`/vfs/file?${query}`, { method: "DELETE" });
}

export function mergeEntryText(id: string, body: { allow_conflicts?: boolean; parent_ids: [string, string] }) {
  return apiFetch<MergeResult>(`/entries/${encodeURIComponent(id)}/merge`, { method: "POST", body });
}

export function copyVfsTree(body: { from: string; to: string }) {
  return apiFetch<{ copied: number }>("/vfs/copy", { method: "POST", body });
}

export function getVfsEntry(id: string, options: RequestOptions = {}) {
  return apiFetch<EntryQuery>(`/entries/${encodeURIComponent(id)}`, options);
}

export function getResourceExtNode(id: string, revision: string, options: RequestOptions = {}) {
  return apiFetch<ExtNode>(
    `/entries/${encodeURIComponent(id)}/ext?rev=${encodeURIComponent(revision)}`,
    options,
  );
}

export function listVfsSnapshots(entryId: string, options: RequestOptions = {}) {
  return apiFetch<{ snapshots: VfsSnapshotView[]; commit_cursor: number }>(
    `/snapshots?entry_id=${encodeURIComponent(entryId)}`,
    options,
  );
}

export function restoreVfsSnapshot(id: string) {
  return apiFetch<VfsSnapshotView>(`/snapshots/${encodeURIComponent(id)}/restore`, { method: "POST" });
}

export function createVfsSnapshot(body: { path: string; branch_id?: string | null; label?: string }) {
  return apiFetch<VfsSnapshotView>("/snapshots", { method: "POST", body });
}

export function directoryIndex(after: string | null) {
  const query = new URLSearchParams({ directory_index: "true" });
  if (after) query.set("after", after);
  return apiFetch<VfsListing & { next: string | null }>(`/vfs?${query}`);
}

export function refreshExtNode(id: string, baseRevision: string) {
  return apiFetch(`/entries/${encodeURIComponent(id)}/actions/refresh`, {
    method: "POST",
    body: { base_revision: baseRevision },
  });
}
