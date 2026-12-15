import { useEffect, useState } from "preact/hooks";
import { errorMessage } from "../shared/errors.ts";
import type { VfsEntryInfo } from "../shared/types.ts";
import { listenWorkspace, type WorkspaceChange } from "../shared/eventsBus.ts";
import { listVfsEntries } from "../api/vfs.ts";

export async function readDirectory(query: Parameters<typeof listVfsEntries>[0], signal: AbortSignal) {
  const listing = await listVfsEntries(query, { signal });
  signal.throwIfAborted();
  return { ...listing, members: new Set(listing.entries.map(entry => entry.entry_id)) };
}
type DirectoryPage = Awaited<ReturnType<typeof readDirectory>>;

// Both the single directory reader and the expanded tree ignore events already
// reflected in a listing. A recovered directory has no physical directory id.
export function directoryInvalidated(list: DirectoryPage, path: string, recursive: boolean, change: WorkspaceChange, fallbackId?: string | null) {
  if (change.commit_cursor <= list.commit_cursor) return false;
  const dirs = change.directory_ids ?? [];
  const entries = change.entry_ids ?? [];
  if (!dirs.length && !entries.length) return false;
  if ((recursive && path === "/") || (path === "/_recovered" && dirs.length)) return true;
  const id = list.directory_id ?? fallbackId;
  if (id == null || dirs.includes(id) || entries.includes(id)) return true;
  return entries.some(key => list.members.has(key)) || (recursive && dirs.some(key => list.members.has(key)));
}

export function listenDirectories(refresh: (change?: WorkspaceChange) => void) {
  return listenWorkspace((name, change) => {
    if (name === "workspace.changed") refresh(change);
    else if (name === "resync" || name === "ready") refresh();
  });
}

const empty: VfsEntryInfo[] = [];

/** One directory query. Only changes affecting its membership or returned entries invalidate it. */
export function useDirectoryEntries(path: string | null, recursive = false, delay = 0) {
  const [result, setResult] = useState<{ path: string; recursive: boolean; entries: VfsEntryInfo[]; cursor: number; error: string } | null>(null);
  useEffect(() => {
    if (path === null) { setResult(null); return; }
    const ctrl = new AbortController();
    const params = { path, recursive };
    let last: DirectoryPage | undefined;
    let busy = false;
    let pending = false;
    let timer: number | undefined;

    const load = async () => {
      timer = undefined;
      busy = true;
      pending = false;
      try {
        last = await readDirectory(params, ctrl.signal);
        if (ctrl.signal.aborted) return;
        if (!pending) setResult({ path, recursive, entries: last.entries, cursor: last.commit_cursor, error: "" });
      } catch (e) {
        if (!ctrl.signal.aborted && !pending) setResult({ path, recursive, entries: empty, cursor: last?.commit_cursor ?? -1, error: errorMessage(e) });
      } finally {
        busy = false;
        if (pending && !ctrl.signal.aborted) timer = window.setTimeout(load, 0);
      }
    };
    timer = window.setTimeout(load, delay);
    const stop = listenDirectories(change => {
      if (change && last && !directoryInvalidated(last, path, recursive, change)) return;
      if (busy) pending = true;
      else if (timer === undefined) timer = window.setTimeout(load, 20);
    });
    return () => { stop(); window.clearTimeout(timer); ctrl.abort(); };
  }, [path, recursive, delay]);

  const current = result && result.path === path && result.recursive === recursive ? result : null;
  return { entries: current?.entries ?? empty, cursor: current?.cursor ?? 0, error: current?.error || "", loading: path !== null && current === null };
}
