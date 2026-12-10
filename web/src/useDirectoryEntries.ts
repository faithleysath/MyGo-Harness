import { useEffect, useState } from "preact/hooks";
import { apiFetch, errorMessage } from "./api.ts";
import type { VfsEntryInfo } from "./types.ts";
import { listenWorkspace } from "./useVfsListing.ts";

interface Listing {
  directory_id: string | null;
  commit_cursor: number;
  entries: VfsEntryInfo[];
}

const empty: VfsEntryInfo[] = [];

/** One directory query. Only changes affecting its membership or returned entries invalidate it. */
export function useDirectoryEntries(path: string | null, recursive = false, delay = 0) {
  const [result, setResult] = useState<{ path: string; recursive: boolean; entries: VfsEntryInfo[]; cursor: number; error: string } | null>(null);
  useEffect(() => {
    if (path === null) { setResult(null); return; }
    const ctrl = new AbortController();
    const params = new URLSearchParams({ path, recursive: String(recursive) });
    let ids = new Set<string>();
    let directoryId: string | null = path === "/" ? "" : null;
    let cursor = -1;
    let busy = false;
    let pending = false;
    let timer: number | undefined;

    const load = async () => {
      timer = undefined;
      busy = true;
      pending = false;
      try {
        const listing = await apiFetch<Listing>(`/vfs?${params}`, { signal: ctrl.signal });
        if (ctrl.signal.aborted) return;
        ids = new Set(listing.entries.flatMap((entry) => entry.entry_id ? [entry.entry_id] : []));
        directoryId = listing.directory_id;
        cursor = listing.commit_cursor;
        if (!pending) setResult({ path, recursive, entries: listing.entries, cursor, error: "" });
      } catch (e) {
        if (!ctrl.signal.aborted && !pending) setResult({ path, recursive, entries: empty, cursor, error: errorMessage(e) });
      } finally {
        busy = false;
        if (pending && !ctrl.signal.aborted) timer = window.setTimeout(load, 0);
      }
    };
    timer = window.setTimeout(load, delay);
    const stop = listenWorkspace((name, change) => {
      if (name === "workspace.changed") {
        if ("commit_cursor" in change && typeof change.commit_cursor === "number" && change.commit_cursor <= cursor) return;
        const dirs = change.directory_ids || [];
        const entries = change.entry_ids || [];
        if (!dirs.length && !entries.length) return;
        if (cursor >= 0 && directoryId !== null && !(recursive && path === "/") &&
          !dirs.some((id) => id === directoryId || (recursive && ids.has(id))) &&
          !entries.some((id) => id === directoryId || ids.has(id))) return;
      } else if (name !== "resync" && name !== "ready") return;
      if (busy) pending = true;
      else if (timer === undefined) timer = window.setTimeout(load, 20);
    });
    return () => { stop(); window.clearTimeout(timer); ctrl.abort(); };
  }, [path, recursive, delay]);

  const current = result && result.path === path && result.recursive === recursive ? result : null;
  return { entries: current?.entries ?? empty, cursor: current?.cursor ?? 0, error: current?.error || "", loading: path !== null && current === null };
}
