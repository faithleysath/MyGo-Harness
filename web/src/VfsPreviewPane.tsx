import type { TargetedKeyboardEvent } from "preact";
import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import {
  apiFetch,
  copyText,
  downloadAuthPath,
  entryRawPath,
  makeIdempotencyKey,
  errorMessage,
  formatAbsTime,
  formatBytesCompact,
} from "./api.ts";
import { SafePdfPreview } from "./SafePdfPreview.tsx";
import { applyEditorInput, editorText } from "./documentText.ts";
import { listenWorkspace } from "./useVfsListing.ts";
import { HighlightedCode } from "./highlight.tsx";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { Markdown } from "./markdown.tsx";
import type { VfsEntryInfo, VfsReadResp, VfsSnapshotView } from "./types.ts";
import { ActionMenu, EmptyState, SkeletonLines, Spinner, useImeGuard } from "./ui.tsx";
import type { ActionMenuItem } from "./ui.tsx";
import {
  arrayBufferToBase64,
  classifyVfsEntry,
  fetchEntryMedia,
  formatVfsTime,
  isTabularFile,
  MAX_INLINE_TEXT_BYTES,
  MAX_VFS_FILE_BYTES,
  parseCsv,
  tabularFormatMeta,
} from "./vfsUtils.ts";

export interface FolderStats {
  directCount: number;
  totalFiles: number;
  totalDirs: number;
  totalBytes: number;
}

export interface VfsPreviewPaneProps {
  selectedEntries: VfsEntryInfo[];
  activeEntry: VfsEntryInfo | null;
  folderStatsByPath: Map<string, FolderStats>;
  initialEditMode?: boolean;
  expanded: boolean;
  width: number;
  onToggleExpand: () => void;
  onStartResize: (e: PointerEvent) => void;
  onClose: () => void;
  onOpenFolder: (path: string) => void;
  onOpenDoc?: (entryId: string) => void;
  onNewFileInFolder: (dirPath: string) => void;
  onRename: (entry: VfsEntryInfo) => void;
  onDuplicate: (entry: VfsEntryInfo) => void;
  onMoveEntries: (entries: VfsEntryInfo[]) => void;
  onDeleteEntries: (entries: VfsEntryInfo[]) => void;
  onSaved: (entry: VfsEntryInfo) => void;
  onDirtyChange: (dirty: boolean) => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}

type PreviewMode = "preview" | "edit" | "web";

export function VfsPreviewPane(props: VfsPreviewPaneProps) {
  const single = props.selectedEntries.length > 1 ? null : props.activeEntry || props.selectedEntries[0];
  return <EntryInspector key={single?.entry_id || single?.path || "selection"} {...props} />;
}

function EntryInspector({
  selectedEntries,
  activeEntry,
  folderStatsByPath,
  initialEditMode = false,
  expanded,
  width,
  onToggleExpand,
  onStartResize,
  onClose,
  onOpenFolder,
  onOpenDoc,
  onNewFileInFolder,
  onRename,
  onDuplicate,
  onMoveEntries,
  onDeleteEntries,
  onSaved,
  onDirtyChange,
  onToast,
}: VfsPreviewPaneProps) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const ime = useImeGuard();

  const [loading, setLoading] = useState(false);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [tooLarge, setTooLarge] = useState(false);
  const [forceLoadLarge, setForceLoadLarge] = useState(false);

  const [isBinary, setIsBinary] = useState(false);
  const [content, setContent] = useState("");
  const [origContent, setOrigContent] = useState("");
  const [fileMeta, setFileMeta] = useState<VfsEntryInfo | null>(null);
  const [media, setMedia] = useState<{ url: string; mimeType: string; revision: string | null } | null>(null);
  const [truncated, setTruncated] = useState(false);
  const [imgSize, setImgSize] = useState<{ w: number; h: number } | null>(null);
  const [imgZoomFull, setImgZoomFull] = useState(false);

  const [mode, setMode] = useState<PreviewMode>("preview");
  const [wrapLines, setWrapLines] = useState(true);
  const [saving, setSaving] = useState(false);
  const [replacing, setReplacing] = useState(false);

  // Manual VFS snapshots for any file or folder
  const [snapshots, setSnapshots] = useState<VfsSnapshotView[]>([]);
  const [snapBusy, setSnapBusy] = useState(false);
  const [snapsOpen, setSnapsOpen] = useState(false);

  const replaceInputRef = useRef<HTMLInputElement>(null);
  const editorRef = useRef<HTMLTextAreaElement>(null);

  const isMulti = selectedEntries.length > 1;
  const singleEntry = !isMulti ? activeEntry || selectedEntries[0] || null : null;
  const isSingleFile = Boolean(singleEntry && singleEntry.entry_type === "file");
  const isSingleDir = Boolean(singleEntry && singleEntry.entry_type === "dir");

  const info = useMemo(
    () => (singleEntry ? classifyVfsEntry(singleEntry) : null),
    [singleEntry?.name, singleEntry?.entry_type, singleEntry?.mime_type]
  );

  const isDoc = info?.category === "markdown" && !!onOpenDoc;
  const blobUrl = media && media.revision === singleEntry?.revision_id ? media.url : null;
  const canTextEdit = isSingleFile && !isDoc && !truncated && !tooLarge && !isBinary && !!fileMeta?.revision_id && !loadError && !loading;
  const isDirty = content !== origContent;
  const dirty = useRef(isDirty);
  dirty.current = isDirty;
  const life = useRef(new AbortController());
  const readSeq = useRef(0);
  const snapshotRead = useRef<AbortController | null>(null);
  const snapshotSeq = useRef(0);
  const mutation = useRef(false);
  const retry = useRef<{ id: string; base: string; content: string } | null>(null);
  useEffect(() => () => { life.current.abort(); snapshotRead.current?.abort(); }, []);
  useEffect(() => {
    onDirtyChange(isDirty);
    return () => onDirtyChange(false);
  }, [isDirty, onDirtyChange]);
  useEffect(() => {
    if (!singleEntry) return;
    setMode(!isDoc && (initialEditMode || !singleEntry.byte_len) && info?.isTextPreferred ? "edit" : "preview");
  }, [singleEntry?.entry_id, initialEditMode]);

  useEffect(() => {
    if (!singleEntry || !isSingleFile || !info || dirty.current) return;
    const ac = new AbortController();
    const sequence = ++readSeq.current;
    const current = () => !ac.signal.aborted && sequence === readSeq.current && !life.current.signal.aborted;
    let url: string | undefined;
    setFileMeta(null);
    setLoadError(null);
    setTruncated(false);
    setMedia(null);
    setContent("");
    setOrigContent("");
    setIsBinary(false);
    setTooLarge(false);
    setLoading(true);
    async function read(entry: VfsEntryInfo, kind: NonNullable<typeof info>) {
      if (!entry.revision_id) throw new Error(zh ? "请选择要查看的版本" : "Choose a revision to preview");
      if (kind.isMedia) {
        if (entry.byte_len > MAX_INLINE_TEXT_BYTES && !forceLoadLarge) { setTooLarge(true); return; }
        const blob = await fetchEntryMedia(entry, ac.signal);
        if (!current()) return;
        url = URL.createObjectURL(blob);
        setMedia({ url, mimeType: blob.type, revision: entry.revision_id });
        setIsBinary(true);
      } else if (kind.category === "binary" || kind.category === "archive") {
        setIsBinary(true);
      } else {
        const limit = forceLoadLarge && entry.byte_len <= 8 * 1024 * 1024 ? entry.byte_len : 64 * 1024;
        const query = new URLSearchParams({ path: entry.path, max_bytes: String(limit) });
        const result = await apiFetch<VfsReadResp>(`/vfs/file?${query}`, { signal: ac.signal });
        if (!current() || dirty.current) return;
        if (result.entry.entry_id !== entry.entry_id || result.entry.revision_id !== entry.revision_id) {
          throw new Error(zh ? "文件版本已变化，请刷新" : "File revision changed. Refresh to read it.");
        }
        setTruncated(result.truncated);
        setIsBinary(result.is_binary);
        setContent(result.content ?? "");
        setOrigContent(result.content ?? "");
        if (result.truncated) setMode("preview");
      }
      if (current()) setFileMeta(entry);
    }
    void read(singleEntry, info).catch(e => { if (current()) setLoadError(errorMessage(e)); })
      .finally(() => { if (current()) setLoading(false); });
    return () => { ac.abort(); if (url) URL.revokeObjectURL(url); };
  }, [singleEntry?.entry_id, singleEntry?.path, singleEntry?.revision_id, forceLoadLarge]);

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
      const result = await apiFetch<{ snapshots: VfsSnapshotView[] }>(`/snapshots?entry_id=${encodeURIComponent(targetId)}`, { signal: ac.signal });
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
        await apiFetch(`/snapshots/${encodeURIComponent(snap.id)}/restore`, { method: "POST" });
        if (!life.current.signal.aborted) onSaved(singleEntry);
      } else {
        const created = await apiFetch<VfsSnapshotView>("/snapshots", { method: "POST", body: { path: singleEntry.path, label: `Snapshot #${snapshots.length + 1}` } });
        if (created.root_entry_id !== targetId) throw new Error("The selected entry changed");
      }
      if (!life.current.signal.aborted) { setSnapsOpen(true); await loadSnapshots(); }
      onToast(snap ? (zh ? "快照已恢复" : "Snapshot restored") : (zh ? "快照已保存" : "Snapshot saved"), "ok");
    } catch (e) { onToast(errorMessage(e), "danger"); }
    finally { mutation.current = false; if (!life.current.signal.aborted) setSnapBusy(false); }
  };

  const handleSave = async () => {
    if (!singleEntry?.entry_id || !fileMeta?.revision_id || !isDirty || !canTextEdit || mutation.current) return;
    mutation.current = true;
    const base = fileMeta.revision_id;
    if (retry.current?.base !== base || retry.current?.content !== content) retry.current = { id: makeIdempotencyKey(), base, content };
    setSaving(true);
    try {
      const updated = await apiFetch<VfsEntryInfo>("/vfs/file", {
        method: "PUT",
        body: { command_id: retry.current.id, entry_id: singleEntry.entry_id, base_revision: base, mime_type: fileMeta.mime_type, content },
      });
      if (life.current.signal.aborted) return;
      retry.current = null;
      setFileMeta(updated);
      setOrigContent(content);
      onSaved(updated);
      onToast(t("VFS file saved"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      mutation.current = false;
      if (!life.current.signal.aborted) setSaving(false);
    }
  };

  const handleReplaceFile = async (file: File) => {
    if (!singleEntry?.entry_id || !singleEntry.revision_id || mutation.current || isDirty) return;
    if (file.size > MAX_VFS_FILE_BYTES) {
      onToast(
        `${file.name}: ${zh ? "超过 50 MiB" : "exceeds 50 MiB"} (${formatBytesCompact(file.size)})`,
        "danger"
      );
      return;
    }
    mutation.current = true;
    setReplacing(true);
    try {
      const buf = await file.arrayBuffer();
      const b64 = arrayBufferToBase64(buf);
      const updated = await apiFetch<VfsEntryInfo>("/vfs/file", {
        method: "PUT",
        body: {
          entry_id: singleEntry.entry_id,
          command_id: makeIdempotencyKey(),
          base_revision: singleEntry.revision_id,
          content_base64: b64,
          mime_type: file.type || undefined,
        },
      });
      if (life.current.signal.aborted) return;
      setFileMeta(updated);
      onSaved(updated);
      onToast(t("File replaced"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      mutation.current = false;
      if (!life.current.signal.aborted) setReplacing(false);
    }
  };

  const handleDownload = async (entry: VfsEntryInfo) => {
    try {
      if (entry.entry_id && entry.revision_id) await downloadAuthPath(entryRawPath(entry.entry_id, entry.revision_id), entry.name);
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const onEditorKeyDown = (e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
    if (ime.isImeEnter(e)) return;
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "s") {
      e.preventDefault();
      if (isDirty) void handleSave();
      return;
    }
    if (e.key === "Tab" && !e.metaKey && !e.ctrlKey && !e.altKey) {
      e.preventDefault();
      const el = e.currentTarget;
      const start = el.selectionStart;
      const end = el.selectionEnd;
      const next = `${el.value.slice(0, start)}  ${el.value.slice(end)}`;
      setContent(applyEditorInput(content, next));
      requestAnimationFrame(() => {
        el.selectionStart = el.selectionEnd = start + 2;
      });
    }
  };

  function openEditor() {
    if (isDoc && singleEntry?.entry_id) { onOpenDoc!(singleEntry.entry_id); return; }
    if (canTextEdit) { setMode("edit"); requestAnimationFrame(() => editorRef.current?.focus()); }
  }

  const lineCount = useMemo(() => {
    let lines = content.length ? 1 : 0;
    for (let i = content.indexOf("\n"); i !== -1; i = content.indexOf("\n", i + 1)) lines++;
    return lines;
  }, [content]);

  const table = useMemo(() => mode === "preview" && singleEntry && isTabularFile(singleEntry.name, singleEntry.mime_type) && content.trim()
    ? parseCsv(content, tabularFormatMeta(singleEntry.name, singleEntry.mime_type).delimiter) : null,
    [mode, singleEntry?.name, singleEntry?.mime_type, content]);
  const paneStyle = expanded ? undefined : `width:${width}px`;

  // Multi-selection inspector
  if (isMulti) {
    let dirCount = 0;
    let fileCount = 0;
    let totalBytes = 0;
    for (const ent of selectedEntries) {
      if (ent.entry_type === "dir") {
        dirCount += 1;
        totalBytes += folderStatsByPath.get(ent.path)?.totalBytes ?? 0;
      } else {
        fileCount += 1;
        totalBytes += ent.byte_len;
      }
    }
    return (
      <aside class={`vfs-inspector ${expanded ? "is-expanded" : ""}`} style={paneStyle}>
        {!expanded && (
          <div
            class="vfs-resizer"
            role="separator"
            aria-orientation="vertical"
            aria-label={t("Resize preview panel")}
            onPointerDown={onStartResize}
          />
        )}
        <div class="vfs-insp-head">
          <div class="vfs-insp-title-wrap">
            <span class="vfs-insp-title">
              {zh ? `已选 ${selectedEntries.length} 项` : `${selectedEntries.length} items selected`}
            </span>
          </div>
          <button
            type="button"
            class="btn-icon btn-xs"
            title={t("Close")}
            aria-label={t("Close")}
            onClick={onClose}
          >
            <Icon n="x" s={14} />
          </button>
        </div>
        <div class="vfs-insp-summary">
          <div class="vfs-insp-hero-icon cat-dir" aria-hidden="true">
            <Icon n="layers" s={24} />
          </div>
          <div class="vfs-insp-hero-name">
            {zh ? `${selectedEntries.length} 个项目` : `${selectedEntries.length} items`}
          </div>
          <div class="vfs-meta-grid">
            <div class="vfs-meta-row">
              <span class="muted">{t("Contents")}</span>
              <span class="mono tnum">
                {[
                  dirCount > 0 ? (zh ? `${dirCount} 个文件夹` : `${dirCount} folders`) : "",
                  fileCount > 0 ? (zh ? `${fileCount} 个文件` : `${fileCount} files`) : "",
                ]
                  .filter(Boolean)
                  .join(" · ")}
              </span>
            </div>
            <div class="vfs-meta-row">
              <span class="muted">{t("Total size")}</span>
              <span class="mono tnum">{formatBytesCompact(totalBytes)}</span>
            </div>
          </div>
          <div class="vfs-insp-actions-stack">
            <button
              type="button"
              class="btn-ghost btn-sm"
              onClick={() => onMoveEntries(selectedEntries)}
            >
              <Icon n="folderInput" s={13} />
              <span>{t("Move to…")}</span>
            </button>
            {fileCount > 0 && (
              <button
                type="button"
                class="btn-ghost btn-sm"
                onClick={() => {
                  const files = selectedEntries.filter((e) => e.entry_type === "file");
                  void Promise.all(files.map((f) => handleDownload(f)));
                }}
              >
                <Icon n="download" s={13} />
                <span>{zh ? `下载 ${fileCount} 个文件` : `Download ${fileCount} files`}</span>
              </button>
            )}
            <button
              type="button"
              class="btn-danger-muted btn-sm"
              onClick={() => onDeleteEntries(selectedEntries)}
            >
              <Icon n="trash" s={13} />
              <span>{t("Delete")}</span>
            </button>
          </div>
        </div>
      </aside>
    );
  }

  // Single folder inspector
  if (isSingleDir && singleEntry) {
    const stats = folderStatsByPath.get(singleEntry.path) || {
      directCount: 0,
      totalFiles: 0,
      totalDirs: 0,
      totalBytes: 0,
    };
    return (
      <aside class={`vfs-inspector ${expanded ? "is-expanded" : ""}`} style={paneStyle}>
        {!expanded && (
          <div
            class="vfs-resizer"
            role="separator"
            aria-orientation="vertical"
            aria-label={t("Resize preview panel")}
            onPointerDown={onStartResize}
          />
        )}
        <div class="vfs-insp-head">
          <div class="vfs-insp-title-wrap">
            <span class="vfs-type-badge cat-dir" aria-hidden="true">
              <Icon n="folder" s={13} />
            </span>
            <span class="vfs-insp-title truncate">{singleEntry.name}</span>
          </div>
          <button
            type="button"
            class="btn-icon btn-xs"
            title={t("Close")}
            aria-label={t("Close")}
            onClick={onClose}
          >
            <Icon n="x" s={14} />
          </button>
        </div>
        <div class="vfs-insp-summary">
          <div class="vfs-insp-hero-icon cat-dir" aria-hidden="true">
            <Icon n="folderOpen" s={26} />
          </div>
          <div class="vfs-insp-hero-name truncate" title={singleEntry.name}>
            {singleEntry.name}
          </div>
          <button
            type="button"
            class="vfs-insp-path-pill mono xs"
            title={t("Copy path")}
            onClick={() =>
              void copyText(singleEntry.path).then((ok) => {
                if (ok) onToast(t("Copied to clipboard"), "ok");
              })
            }
          >
            <span class="truncate">{singleEntry.path}</span>
            <Icon n="copy" s={11} />
          </button>

          <div class="vfs-meta-grid">
            <div class="vfs-meta-row">
              <span class="muted">{t("Kind")}</span>
              <span>{zh ? "文件夹" : "Folder"}</span>
            </div>
            <div class="vfs-meta-row">
              <span class="muted">{t("Direct items")}</span>
              <span class="mono tnum">{stats.directCount}</span>
            </div>
            <div class="vfs-meta-row">
              <span class="muted">{t("Total files")}</span>
              <span class="mono tnum">{stats.totalFiles}</span>
            </div>
            <div class="vfs-meta-row">
              <span class="muted">{t("Total size")}</span>
              <span class="mono tnum">{formatBytesCompact(stats.totalBytes)}</span>
            </div>
            <div class="vfs-meta-row">
              <span class="muted">{t("Modified")}</span>
              <span class="mono tnum" title={formatAbsTime(singleEntry.updated_at)}>
                {formatVfsTime(singleEntry.updated_at, locale)}
              </span>
            </div>
          </div>

          <div class="vfs-insp-actions-stack">
            <button
              type="button"
              class="btn-primary btn-sm"
              onClick={() => onOpenFolder(singleEntry.path)}
            >
              <Icon n="folderOpen" s={13} />
              <span>{t("Open folder")}</span>
            </button>
            <div class="row gap-2">
              <button
                type="button"
                class="btn-ghost btn-sm"
                style="flex:1"
                onClick={() => onNewFileInFolder(singleEntry.path)}
              >
                <Icon n="filePlus" s={13} />
                <span>{t("New file")}</span>
              </button>
              <button
                type="button"
                class="btn-ghost btn-sm"
                style="flex:1"
                onClick={() => onRename(singleEntry)}
              >
                <Icon n="pencil" s={13} />
                <span>{t("Rename")}</span>
              </button>
            </div>
            <button
              type="button"
              class="btn-ghost btn-sm"
              disabled={snapBusy || !targetId}
              onClick={() => void changeSnapshot()}
            >
              <Icon n="history" s={13} />
              <span>{zh ? `打目录快照 (${snapshots.length})` : `Snapshot folder (${snapshots.length})`}</span>
            </button>
            {snapError && <p class="xs muted" role="status">{snapError}</p>}
            {snapshots.length > 0 && (
              <div class="vfs-snap-list">
                {snapshots.slice(0, 6).map((s) => (
                  <div key={s.id} class="vfs-snap-row">
                    <div class="truncate" style="min-width:0;flex:1">
                      <div class="xs truncate">{s.label || s.id.slice(0, 12)}</div>
                      <div class="xs muted mono">{formatAbsTime(s.created_at)} · {s.file_count} files</div>
                    </div>
                    <button
                      type="button"
                      class="btn-ghost btn-xs"
                      disabled={snapBusy}
                      onClick={() => void changeSnapshot(s)}
                    >
                      {zh ? "恢复" : "Restore"}
                    </button>
                  </div>
                ))}
              </div>
            )}
            <button
              type="button"
              class="btn-danger-muted btn-sm"
              onClick={() => onDeleteEntries([singleEntry])}
            >
              <Icon n="trash" s={13} />
              <span>{t("Delete")}</span>
            </button>
          </div>
        </div>
      </aside>
    );
  }

  // Empty inspector state
  if (!singleEntry || !info) {
    return (
      <aside class={`vfs-inspector ${expanded ? "is-expanded" : ""}`} style={paneStyle}>
        {!expanded && (
          <div
            class="vfs-resizer"
            role="separator"
            aria-orientation="vertical"
            aria-label={t("Resize preview panel")}
            onPointerDown={onStartResize}
          />
        )}
        <div class="vfs-insp-head">
          <span class="vfs-insp-title">{t("Preview")}</span>
          <button
            type="button"
            class="btn-icon btn-xs"
            title={t("Close")}
            aria-label={t("Close")}
            onClick={onClose}
          >
            <Icon n="x" s={14} />
          </button>
        </div>
        <EmptyState
          compact
          icon="info"
          title={t("No file selected")}
          description={t("Select any file or folder to inspect details, or press Space to quick preview.")}
        />
      </aside>
    );
  }

  // Single file preview & editor
  const meta = fileMeta || singleEntry;
  const showModeTabs =
    !tooLarge &&
    !loadError && !loading &&
    (info.category === "markdown" ||
      info.category === "html" ||
      (!info.isMedia && !isBinary));

  const menuItems: ActionMenuItem[] = [
    {
      label: t("Copy path"),
      icon: "copy",
      onClick: () =>
        void copyText(meta.path).then((ok) => {
          if (ok) onToast(t("Copied to clipboard"), "ok");
        }),
    },
    ...(mode !== "edit" && !isBinary && content
      ? [
          {
            label: t("Copy content"),
            icon: "fileText" as const,
            onClick: () =>
              void copyText(content).then((ok) => {
                if (ok) onToast(t("Copied to clipboard"), "ok");
              }),
          },
        ]
      : []),
    {
      label: t("Replace file…"),
      icon: "upload",
      disabled: replacing || isDirty || !singleEntry.revision_id,
      onClick: () => replaceInputRef.current?.click(),
    },
    { type: "separator" },
    {
      label: t("Rename"),
      icon: "pencil",
      shortcut: "F2",
      onClick: () => onRename(singleEntry),
    },
    {
      label: t("Duplicate"),
      icon: "copy",
      shortcut: "⌘D",
      onClick: () => onDuplicate(singleEntry),
    },
    {
      label: t("Move to…"),
      icon: "folderInput",
      onClick: () => onMoveEntries([singleEntry]),
    },
    { type: "separator" },
    {
      label: t("Delete"),
      icon: "trash",
      danger: true,
      onClick: () => onDeleteEntries([singleEntry]),
    },
  ];

  return (
    <aside class={`vfs-inspector ${expanded ? "is-expanded" : ""}`} style={paneStyle}>
      {!expanded && (
        <div
          class="vfs-resizer"
          role="separator"
          aria-orientation="vertical"
          aria-label={t("Resize preview panel")}
          onPointerDown={onStartResize}
        />
      )}
      <input
        ref={replaceInputRef}
        type="file"
        style="display:none"
        onChange={(e) => {
          const f = e.currentTarget.files?.[0];
          e.currentTarget.value = "";
          if (f) void handleReplaceFile(f);
        }}
      />

      <div class="vfs-insp-head">
        <div class="vfs-insp-title-wrap">
          <span class={`vfs-type-badge cat-${info.category}`} aria-hidden="true">
            <Icon n={info.icon} s={13} />
          </span>
          <span class="vfs-insp-title mono truncate" title={meta.name}>
            {meta.name}
          </span>
          {isDirty && <span class="ext-dirty-dot" title={t("Unsaved")} />}
        </div>

        <div class="row gap-1" style="flex-shrink:0">
          {isDirty && (
            <button
              type="button"
              class="btn-primary btn-xs"
              disabled={saving}
              onClick={() => void handleSave()}
            >
              {saving && <Spinner size={11} />}
              <span>{saving ? t("Saving…") : `${t("Save")} (⌘S)`}</span>
            </button>
          )}
          <button
            type="button"
            class={`btn-icon btn-xs ${snapsOpen ? "is-active-toggle" : ""}`}
            title={zh ? `快照 (${snapshots.length})` : `Snapshots (${snapshots.length})`}
            aria-label={zh ? "快照" : "Snapshots"}
            onClick={() => setSnapsOpen((v) => !v)}
          >
            <Icon n="history" s={13} />
          </button>
          <button
            type="button"
            class="btn-icon btn-xs"
            title={t("Download")}
            aria-label={t("Download")}
            onClick={() => void handleDownload(meta)}
          >
            <Icon n="download" s={13} />
          </button>
          <button
            type="button"
            class="btn-icon btn-xs"
            title={expanded ? t("Restore panel") : t("Expand editor")}
            aria-label={expanded ? t("Restore panel") : t("Expand editor")}
            onClick={onToggleExpand}
          >
            <Icon n={expanded ? "minimize" : "expand"} s={13} />
          </button>
          <ActionMenu items={menuItems} ariaLabel={t("File actions")} align="right" iconSize={13} />
          <button
            type="button"
            class="btn-icon btn-xs"
            title={`${t("Close")} (Esc)`}
            aria-label={t("Close")}
            onClick={onClose}
          >
            <Icon n="x" s={14} />
          </button>
        </div>
      </div>

      {showModeTabs && (
        <div class="vfs-insp-subbar">
          <div class="segmented" role="tablist" aria-label={t("View mode")}>
            <button
              type="button"
              role="tab"
              aria-selected={mode === "preview"}
              class={`seg-btn ${mode === "preview" ? "active" : ""}`}
              onClick={() => setMode("preview")}
            >
              {info.category === "markdown" ? t("Preview") : t("Code")}
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={mode === "edit"}
              disabled={!isDoc && !canTextEdit}
              class={`seg-btn ${mode === "edit" ? "active" : ""}`}
              onClick={openEditor}
            >
              {t("Edit")}
            </button>
            {info.category === "html" && (
              <button
                type="button"
                role="tab"
                aria-selected={mode === "web"}
                class={`seg-btn ${mode === "web" ? "active" : ""}`}
                onClick={() => setMode("web")}
              >
                {t("Web preview")}
              </button>
            )}
          </div>
          <div class="row gap-1">
            {mode !== "web" && info.category !== "markdown" && (
              <button
                type="button"
                class={`btn-icon btn-xs ${wrapLines ? "is-active-toggle" : ""}`}
                title={t("Toggle line wrap")}
                aria-label={t("Toggle line wrap")}
                aria-pressed={wrapLines}
                onClick={() => setWrapLines((v) => !v)}
              >
                <Icon n="wrap" s={13} />
              </button>
            )}
            <span class="xs muted mono tnum">
              {formatBytesCompact(meta.byte_len)}
              {meta.content_hash ? ` · ${meta.content_hash.slice(0, 8)}` : ""}
            </span>
          </div>
        </div>
      )}

      {snapsOpen && (
        <div class="vfs-snap-drawer">
          <div class="row" style="justify-content:space-between;align-items:center;margin-bottom:6px">
            <span class="xs muted">{zh ? `手动快照 (${snapshots.length})` : `Manual Snapshots (${snapshots.length})`}</span>
            <button
              type="button"
              class="btn-primary btn-xs"
              disabled={snapBusy}
              onClick={() => void changeSnapshot()}
            >
              <Icon n="plus" s={11} />
              <span>{zh ? "打快照" : "Save Snapshot"}</span>
            </button>
          </div>
          {snapshots.length === 0 ? (
            <div class="xs muted">{zh ? "暂无快照，点击右上角创建不可变快照。" : "No snapshots yet."}</div>
          ) : (
            <div class="vfs-snap-list">
              {snapshots.slice(0, 8).map((s) => (
                <div key={s.id} class="vfs-snap-row">
                  <div class="truncate" style="min-width:0;flex:1">
                    <div class="xs truncate">{s.label || s.id.slice(0, 12)}</div>
                    <div class="xs muted mono">{formatAbsTime(s.created_at)}</div>
                  </div>
                  <button
                    type="button"
                    class="btn-ghost btn-xs"
                    disabled={snapBusy}
                    onClick={() => void changeSnapshot(s)}
                  >
                    {zh ? "恢复" : "Restore"}
                  </button>
                </div>
              ))}
            </div>
          )}
        </div>
      )}

      <div class="vfs-insp-body">
        {snapError && <p class="xs muted" role="status">{snapError}</p>}
        {truncated && <div class="row gap-2" style="padding:8px">
          <span class="xs muted">{zh ? "仅显示文件前缀" : "Showing a file prefix"}</span>
          {!isDoc && meta.byte_len <= 8 * 1024 * 1024 && <button class="btn-ghost btn-xs" onClick={() => setForceLoadLarge(true)}>{t("Load anyway")}</button>}
        </div>}
        {loading ? (
          <div style="padding:16px">
            <SkeletonLines rows={6} />
          </div>
        ) : loadError ? (
          <EmptyState
            compact
            icon="alert"
            title={t("Failed to load file")}
            description={loadError}
          />
        ) : tooLarge ? (
          <EmptyState
            compact
            icon="fileText"
            title={t("Large file preview paused")}
            description={
              zh
                ? `当前文件大小 ${formatBytesCompact(meta.byte_len)}，直接打开可能影响流畅度。`
                : `This file is ${formatBytesCompact(meta.byte_len)}. Download it or load anyway.`
            }
            actions={
              <div class="row gap-2">
                <button
                  type="button"
                  class="btn-primary btn-xs"
                  onClick={() => void handleDownload(meta)}
                >
                  <Icon n="download" s={12} />
                  <span>{t("Download")}</span>
                </button>
                <button
                  type="button"
                  class="btn-ghost btn-xs"
                  onClick={() => setForceLoadLarge(true)}
                >
                  <span>{t("Load anyway")}</span>
                </button>
              </div>
            }
          />
        ) : info.isImage && mode !== "edit" && blobUrl ? (
          <div class="vfs-media-stage">
            <div class={`vfs-img-frame ${imgZoomFull ? "is-zoom-full" : ""}`}>
              <img
                src={blobUrl}
                alt={meta.name}
                class="media-img"
                onClick={() => setImgZoomFull((v) => !v)}
                onLoad={(e) => {
                  const el = e.currentTarget;
                  if (el.naturalWidth && el.naturalHeight) {
                    setImgSize({ w: el.naturalWidth, h: el.naturalHeight });
                  }
                }}
              />
            </div>
            <div class="vfs-media-meta xs muted mono tnum">
              <span>{zh ? info.labelZh : info.labelEn}</span>
              {imgSize && (
                <span>
                  {imgSize.w} × {imgSize.h}
                </span>
              )}
              <span>{formatBytesCompact(meta.byte_len)}</span>
              <button
                type="button"
                class="btn-ghost btn-xs"
                onClick={() => setImgZoomFull((v) => !v)}
              >
                {imgZoomFull ? t("Fit") : "100%"}
              </button>
            </div>
          </div>
        ) : info.category === "video" && blobUrl ? (
          <div class="vfs-media-stage">
            <video class="vfs-video" controls src={blobUrl} />
            <div class="vfs-media-meta xs muted mono tnum">
              <span>{zh ? info.labelZh : info.labelEn}</span>
              <span>{formatBytesCompact(meta.byte_len)}</span>
            </div>
          </div>
        ) : info.category === "audio" && blobUrl ? (
          <div class="vfs-insp-summary">
            <div class="vfs-insp-hero-icon cat-audio" aria-hidden="true">
              <Icon n="music" s={26} />
            </div>
            <div class="vfs-insp-hero-name truncate">{meta.name}</div>
            <audio class="vfs-audio" controls src={blobUrl} />
            <div class="xs muted mono tnum">{formatBytesCompact(meta.byte_len)}</div>
          </div>
        ) : info.category === "pdf" && blobUrl ? (
          <div class="vfs-pdf-stage">
            <SafePdfPreview url={blobUrl} mimeType={media!.mimeType} title={meta.name} className="vfs-pdf-frame" />
          </div>
        ) : isBinary ? (
          <div class="vfs-insp-summary">
            <div class={`vfs-insp-hero-icon cat-${info.category}`} aria-hidden="true">
              <Icon n={info.icon} s={26} />
            </div>
            <div class="vfs-insp-hero-name truncate">{meta.name}</div>
            <div class="vfs-meta-grid">
              <div class="vfs-meta-row">
                <span class="muted">{t("Kind")}</span>
                <span>{zh ? info.labelZh : info.labelEn}</span>
              </div>
              <div class="vfs-meta-row">
                <span class="muted">MIME</span>
                <span class="mono xs truncate">{meta.mime_type}</span>
              </div>
              <div class="vfs-meta-row">
                <span class="muted">{t("Size")}</span>
                <span class="mono tnum">{formatBytesCompact(meta.byte_len)}</span>
              </div>
              {meta.content_hash && (
                <div class="vfs-meta-row">
                  <span class="muted">BLAKE3</span>
                  <span class="mono xs">{meta.content_hash.slice(0, 12)}</span>
                </div>
              )}
              <div class="vfs-meta-row">
                <span class="muted">{t("Modified")}</span>
                <span class="mono tnum" title={formatAbsTime(meta.updated_at)}>
                  {formatVfsTime(meta.updated_at, locale)}
                </span>
              </div>
            </div>
            <div class="vfs-insp-actions-stack">
              <button
                type="button"
                class="btn-primary btn-sm"
                onClick={() => void handleDownload(meta)}
              >
                <Icon n="download" s={13} />
                <span>{t("Download")}</span>
              </button>
              <button
                type="button"
                class="btn-ghost btn-sm"
                disabled={replacing || isDirty || !singleEntry.revision_id}
                onClick={() => replaceInputRef.current?.click()}
              >
                {replacing ? <Spinner size={12} /> : <Icon n="upload" s={13} />}
                <span>{t("Replace file…")}</span>
              </button>
            </div>
          </div>
        ) : mode === "web" && info.category === "html" ? (
          <iframe
            class="vfs-html-frame"
            sandbox=""
            srcDoc={content}
            title={meta.name}
          />
        ) : mode === "edit" && canTextEdit ? (
          <textarea
            ref={editorRef}
            class={`wb-code-textarea mono vfs-editor ${wrapLines ? "" : "is-nowrap"}`}
            spellcheck={false}
            value={editorText(content)}
            onCompositionStart={ime.onCompositionStart}
            onCompositionEnd={ime.onCompositionEnd}
            onInput={(e) => setContent(applyEditorInput(content, e.currentTarget.value))}
            onKeyDown={onEditorKeyDown}
          />
        ) : info.category === "markdown" ? (
          <div class="vfs-md-preview">
            {content.trim() ? (
              <Markdown text={content} />
            ) : (
              <EmptyState
                compact
                icon="bookOpen"
                title={t("Empty file")}
                actions={
                  <button
                    type="button"
                    class="btn-primary btn-xs"
                    onClick={openEditor}
                  >
                    <Icon n="pencil" s={12} />
                    <span>{t("Start editing")}</span>
                  </button>
                }
              />
            )}
          </div>
        ) : table ? (
          <div class="vfs-md-preview">
            <div class="md-table-wrap"><table>
              <thead><tr>{table.headers.map((h, i) => <th key={i}>{h}</th>)}</tr></thead>
              <tbody>{table.rows.map((row, i) => <tr key={i}>{table.headers.map((_, j) => <td key={j}>{row[j] ?? ""}</td>)}</tr>)}</tbody>
            </table></div>
            {table.truncated && <p class="xs muted">{zh ? "表格预览已截取，源码保留全部行和列。" : "Table preview shortened. Open the source to see every row and column."}</p>}
          </div>
        ) : (
          <div class="vfs-code-preview">
            {content ? (
              <pre class={`vfs-code-pre mono ${wrapLines ? "is-wrap" : ""}`}>
                <code>
                  {content.length <= 64 * 1024 ? <HighlightedCode code={content} lang={info.lang} /> : content}
                </code>
              </pre>
            ) : (
              <EmptyState
                compact
                icon="fileText"
                title={t("Empty file")}
                actions={
                  <button
                    type="button"
                    class="btn-primary btn-xs"
                    onClick={() => setMode("edit")}
                  >
                    <Icon n="pencil" s={12} />
                    <span>{t("Start editing")}</span>
                  </button>
                }
              />
            )}
          </div>
        )}
      </div>

      <div class="vfs-insp-foot xs muted">
        <button
          type="button"
          class="vfs-foot-path mono truncate"
          title={`${meta.path} (${t("Copy path")})`}
          onClick={() =>
            void copyText(meta.path).then((ok) => {
              if (ok) onToast(t("Copied to clipboard"), "ok");
            })
          }
        >
          {meta.path}
        </button>
        <span class="mono tnum" style="flex-shrink:0">
          {!isBinary && !info.isMedia
            ? `${lineCount} ${zh ? "行" : "ln"} · ${isDirty ? t("Unsaved") : t("Saved")}`
            : formatVfsTime(meta.updated_at, locale)}
        </span>
      </div>
    </aside>
  );
}
