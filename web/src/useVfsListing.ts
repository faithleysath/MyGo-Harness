import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import { apiFetch, errorMessage } from "./api.ts";
import type { VfsEntryInfo } from "./types.ts";
import { parentVfsDir } from "./vfsUtils.ts";

export interface WorkspaceChange {
  commit_cursor?: number;
  comment_entry_ids?: string[];
  entry_ids?: string[];
  directory_ids?: string[];
  canvas_directory_ids?: string[];
  branch_ids?: string[];
  snapshot_entry_ids?: string[];
  snapshot_paths?: string[];
}

export function listenWorkspace(handler: (name: string, data: WorkspaceChange) => void) {
  const listener = (event: Event) => {
    const detail = (event as CustomEvent).detail;
    if (detail?.name) handler(detail.name, detail.data || {});
  };
  window.addEventListener("mygo:workspace", listener);
  return () => window.removeEventListener("mygo:workspace", listener);
}

interface Listing {
  commit_cursor: number;
  directory_id: string | null;
  entries: VfsEntryInfo[];
}
interface Query { path: string; recursive: boolean }
const queryKey = (q: Query) => `${q.recursive ? "tree" : "dir"}:${q.path}`;

export function useVfsListing(currentDir: string, expanded: Set<string>, treeOpen: boolean, fullTree: boolean, inspected: Set<string> | null) {
  const cached = useRef(new Map<string, Listing>());
  const [allEntries, setAllEntries] = useState<VfsEntryInfo[]>([]);
  const [loading, setLoading] = useState(true);
  const [loadError, setLoadError] = useState("");
  const request = useRef<AbortController | null>(null);
  const ids = useMemo(() => new Map(allEntries.filter(e => e.entry_type === "dir").map(e => [e.path, e.entry_id])), [allEntries]);
  const plan = useMemo<Query[]>(() => {
    if (fullTree) return [{ path: "/", recursive: true }];
    const dirs = new Set<string>(["/", currentDir]);
    for (let p = currentDir; p !== "/"; p = parentVfsDir(p)) dirs.add(parentVfsDir(p));
    if (treeOpen) for (const p of expanded) if (p === "/" || expanded.has(parentVfsDir(p))) dirs.add(p);
    const deep = new Set(Array.from(inspected || []).filter(path => ids.has(path)));
    return Array.from(new Set([...dirs, ...deep]), path => ({ path, recursive: deep.has(path) }));
  }, [currentDir, expanded, treeOpen, fullTree, inspected, ids]);
  const current = useRef({ plan, ids });
  current.current = { plan, ids };
  const planKey = JSON.stringify(plan);

  const load = useCallback(async (silent = false, change?: WorkspaceChange, missingOnly = false) => {
    const { plan, ids } = current.current;
    const keys = new Set(plan.map(queryKey));
    for (const key of cached.current.keys()) if (!keys.has(key)) cached.current.delete(key);
    const dirIds = new Set(change?.directory_ids);
    const entryIds = new Set(change?.entry_ids);
    const changed = (q: Query) => {
      const old = cached.current.get(queryKey(q));
      if (!old) return true;
      if (missingOnly) return false;
      if (!change) return true;
      if (change.commit_cursor !== undefined && change.commit_cursor <= old.commit_cursor) return false;
      if (q.path === "/_recovered" && dirIds.size) return true;
      const id = old.directory_id ?? ids.get(q.path) ?? "";
      if (dirIds.has(id) || entryIds.has(id)) return true;
      if (q.recursive && q.path === "/") return dirIds.size > 0 || entryIds.size > 0;
      return old.entries.some(e => e.entry_id && (entryIds.has(e.entry_id) || (q.recursive && dirIds.has(e.entry_id))));
    };
    const selected = plan.filter(changed);
    if (change && !selected.length) return;
    // A later invalidation includes all pending queries. A canceled read must never
    // turn a second, unrelated directory change into a lost first invalidation.
    for (const q of selected) cached.current.delete(queryKey(q));
    const needed = plan.filter(q => !cached.current.has(queryKey(q)));
    request.current?.abort();
    const controller = new AbortController();
    request.current = controller;
    if (!silent) setLoading(true);
    setLoadError("");
    try {
      // Limit parallel traversal when several folders are expanded in the tree.
      for (let i = 0; i < needed.length; i += 4) {
        const batch = await Promise.all(needed.slice(i, i + 4).map(async q => {
          const id = ids.get(q.path);
          const params = new URLSearchParams(id ? { directory_id: id } : { path: q.path });
          if (q.recursive) params.set("recursive", "true");
          return [queryKey(q), await apiFetch<Listing>(`/vfs?${params}`, { signal: controller.signal })] as const;
        }));
        if (controller.signal.aborted) return;
        for (const [key, listing] of batch) cached.current.set(key, listing);
      }
      const entries = new Map<string, VfsEntryInfo>();
      for (const q of plan) for (const entry of cached.current.get(queryKey(q))?.entries || []) entries.set(entry.path, entry);
      if (!controller.signal.aborted) setAllEntries(Array.from(entries.values()));
    } catch (error) {
      if (!controller.signal.aborted) setLoadError(errorMessage(error));
    } finally {
      if (!controller.signal.aborted) setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load(false, undefined, true);
    return () => request.current?.abort();
  }, [planKey, load]);
  useEffect(() => listenWorkspace((name, data) => {
    if (name === "workspace.changed") void load(true, data);
    else if (name === "ready" || name === "resync") void load(true);
  }), [load]);
  return { allEntries, loading, loadError, load, fullTree, lists: cached.current };
}
