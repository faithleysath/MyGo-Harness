import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import { errorMessage } from "../shared/errors.ts";
import type { VfsEntryInfo } from "../shared/types.ts";
import { parentVfsDir } from "./vfsUtils.ts";
import type { WorkspaceChange } from "../shared/eventsBus.ts";
import { directoryInvalidated, listenDirectories, readDirectory } from "./useDirectoryEntries.ts";

interface Query { path: string; recursive: boolean }
const queryKey = (q: Query) => `${q.recursive ? "tree" : "dir"}:${q.path}`;

export function useVfsListing(currentDir: string, expanded: Set<string>, treeOpen: boolean, fullTree: boolean, inspected: Set<string> | null) {
  const cached = useRef(new Map<string, Awaited<ReturnType<typeof readDirectory>>>());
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
    const selected = plan.filter(q => {
      const old = cached.current.get(queryKey(q));
      return !old || (!missingOnly && (!change || directoryInvalidated(old, q.path, q.recursive, change, ids.get(q.path) ?? "")));
    });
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
          const params = id ? { directory_id: id, recursive: q.recursive } : q;
          return [queryKey(q), await readDirectory(params, controller.signal)] as const;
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
  useEffect(() => listenDirectories(change => void load(true, change)), [load]);
  return { allEntries, loading, loadError, load, fullTree, lists: cached.current };
}
