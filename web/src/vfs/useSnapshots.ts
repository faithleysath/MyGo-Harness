import { useCallback, useEffect, useRef, useState } from "preact/hooks";
import { errorMessage } from "../shared/errors.ts";
import { listenWorkspace } from "../shared/eventsBus.ts";
import type { VfsEntryInfo, VfsSnapshotView } from "../shared/types.ts";
import type { VfsPreviewPaneProps } from "./previewTypes.ts";

import * as vfsApi from "../api/vfs.ts";

export function useSnapshots(singleEntry: VfsEntryInfo | null, zh: boolean,
  life: { current: AbortController }, mutation: { current: boolean },
  onSaved: VfsPreviewPaneProps["onSaved"], onToast: VfsPreviewPaneProps["onToast"]) {
  const isSingleDir = singleEntry?.entry_type === "dir";
  // Manual VFS snapshots for any file or folder
  const [snapshots, setSnapshots] = useState<VfsSnapshotView[]>([]);
  const [snapBusy, setSnapBusy] = useState(false);
  const [snapsOpen, setSnapsOpen] = useState(false);

  const snapshotRead = useRef<AbortController | null>(null);
  const snapshotSeq = useRef(0);
  const targetId = singleEntry?.entry_id;
  const [snapError, setSnapError] = useState("");
  const loadSnapshots = useCallback(async () => {
    snapshotRead.current?.abort();
    const ac = new AbortController();
    snapshotRead.current = ac;
    const seq = ++snapshotSeq.current;
    if (!targetId || life.current.signal.aborted) return;
    setSnapError("");
    try {
      const result = await vfsApi.listVfsSnapshots(targetId, { signal: ac.signal });
      if (!ac.signal.aborted && seq === snapshotSeq.current) setSnapshots(result.snapshots.filter(s => s.root_entry_id === targetId));
    } catch (e) {
      if (!ac.signal.aborted && seq === snapshotSeq.current) setSnapError(errorMessage(e));
    }
  }, [targetId]);
  useEffect(() => {
    if (!targetId || (!isSingleDir && !snapsOpen)) return;
    void loadSnapshots();
    const off = listenWorkspace((name, data) => {
      if (name === "ready" || name === "resync" || (name === "workspace.changed" && (data.snapshot_entry_ids?.includes(targetId) || data.snapshot_paths?.includes(singleEntry!.path)))) void loadSnapshots();
    });
    return () => { off(); snapshotRead.current?.abort(); };
  }, [targetId, singleEntry?.path, isSingleDir, snapsOpen, loadSnapshots]);

  const changeSnapshot = async (snap?: VfsSnapshotView) => {
    if (mutation.current || !singleEntry || !targetId || (snap && snap.root_entry_id !== targetId)) return;
    mutation.current = true;
    setSnapBusy(true);
    try {
      if (snap) {
        await vfsApi.restoreVfsSnapshot(snap.id);
        if (!life.current.signal.aborted) onSaved(singleEntry);
      } else {
        const created = await vfsApi.createVfsSnapshot({ path: singleEntry.path, label: `Snapshot #${snapshots.length + 1}` });
        if (created.root_entry_id !== targetId) throw new Error("The selected entry changed");
      }
      if (!life.current.signal.aborted) { setSnapsOpen(true); await loadSnapshots(); }
      onToast(snap ? (zh ? "快照已恢复" : "Snapshot restored") : (zh ? "快照已保存" : "Snapshot saved"), "ok");
    } catch (e) { onToast(errorMessage(e), "danger"); }
    finally { mutation.current = false; if (!life.current.signal.aborted) setSnapBusy(false); }
  };

  return { snapshots, snapBusy, snapsOpen, setSnapsOpen, snapError, changeSnapshot };
}
