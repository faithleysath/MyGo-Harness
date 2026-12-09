import type { TargetedKeyboardEvent } from "preact";
import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import {
  apiFetch,
  copyText,
  downloadVfsFile,
  errorMessage,
  fetchVfsBlobUrl,
  formatAbsTime,
  formatBytesCompact,
} from "./api.ts";
import { HighlightedCode } from "./highlight.tsx";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { Markdown } from "./markdown.tsx";
import type { VfsEntryInfo, VfsReadResp, VfsSnapshotView } from "./types.ts";
import { ActionMenu, EmptyState, SkeletonLines, Spinner } from "./ui.tsx";
import type { ActionMenuItem } from "./ui.tsx";
import {
  arrayBufferToBase64,
  classifyVfsEntry,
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

export function VfsPreviewPane({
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

  const [loading, setLoading] = useState(false);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [tooLarge, setTooLarge] = useState(false);
  const [forceLoadLarge, setForceLoadLarge] = useState(false);

  const [isBinary, setIsBinary] = useState(false);
  const [content, setContent] = useState("");
  const [origContent, setOrigContent] = useState("");
  const [fileMeta, setFileMeta] = useState<VfsEntryInfo | null>(null);
  const [blobUrl, setBlobUrl] = useState<string | null>(null);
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

  const isSvg = Boolean(singleEntry && singleEntry.name.toLowerCase().endsWith(".svg"));
  const canTextEdit = Boolean(
    isSingleFile &&
      !tooLarge &&
      (!isBinary || isSvg) &&
      (info?.isTextPreferred || isSvg || !info?.isMedia)
  );
  const isDirty = Boolean(isSingleFile && canTextEdit && !isBinary && content !== origContent);

  useEffect(() => {
    onDirtyChange(isDirty);
    return () => onDirtyChange(false);
  }, [isDirty, onDirtyChange]);

  // Reset per-file toggles when path changes
  useEffect(() => {
    setForceLoadLarge(false);
    setImgSize(null);
    setImgZoomFull(false);
    if (!singleEntry || singleEntry.entry_type !== "file") {
      setMode("preview");
      return;
    }
    const cls = classifyVfsEntry(singleEntry);
    if (initialEditMode && (cls.isTextPreferred || singleEntry.name.toLowerCase().endsWith(".svg"))) {
      setMode("edit");
    } else if (cls.category === "markdown" || cls.category === "html" || cls.isMedia) {
      setMode("preview");
    } else if (cls.isTextPreferred && singleEntry.byte_len === 0) {
      setMode("edit");
    } else {
      setMode("preview");
    }
  }, [singleEntry?.path, initialEditMode]);

  // Load file payload (stream raw blob for media/PDF; JSON UTF-8 for text/code)
  useEffect(() => {
    if (!singleEntry || singleEntry.entry_type !== "file") {
      setFileMeta(null);
      setContent("");
      setOrigContent("");
      setIsBinary(false);
      setLoadError(null);
      setTooLarge(false);
      setLoading(false);
      setBlobUrl((prev) => {
        if (prev) URL.revokeObjectURL(prev);
        return null;
      });
      return;
    }

    const cls = classifyVfsEntry(singleEntry);
    const svg = singleEntry.name.toLowerCase().endsWith(".svg");
    const wantRawMedia = cls.isMedia && !svg;
    const ac = new AbortController();
    let revoked = false;
    let activeUrl: string | null = null;

    setFileMeta(singleEntry);
    setLoadError(null);

    if (wantRawMedia) {
      setTooLarge(false);
      setIsBinary(!svg);
      setLoading(true);
      void fetchVfsBlobUrl(singleEntry.path, ac.signal)
        .then((url) => {
          if (ac.signal.aborted) {
            URL.revokeObjectURL(url);
            return;
          }
          activeUrl = url;
          setBlobUrl((prev) => {
            if (prev && prev !== url) URL.revokeObjectURL(prev);
            return url;
          });
          setLoading(false);
        })
        .catch((err) => {
          if (ac.signal.aborted) return;
          setLoadError(errorMessage(err));
          setLoading(false);
        });
      return () => {
        ac.abort();
        if (activeUrl && !revoked) {
          revoked = true;
          URL.revokeObjectURL(activeUrl);
        }
      };
    }

    // Revoke any previous media blob URL when reading text/binary metadata
    setBlobUrl((prev) => {
      if (prev) URL.revokeObjectURL(prev);
      return null;
    });

    if (cls.category === "binary" || cls.category === "archive") {
      setIsBinary(true);
      setTooLarge(false);
      setContent("");
      setOrigContent("");
      setLoading(false);
      return;
    }

    if (singleEntry.byte_len > MAX_INLINE_TEXT_BYTES && !forceLoadLarge) {
      setTooLarge(true);
      setIsBinary(false);
      setContent("");
      setOrigContent("");
      setLoading(false);
      return;
    }

    setTooLarge(false);
    setLoading(true);
    void apiFetch<VfsReadResp>(`/vfs/file?path=${encodeURIComponent(singleEntry.path)}`, {
      signal: ac.signal,
    })
      .then((res) => {
        if (ac.signal.aborted) return;
        setFileMeta(res.entry);
        setIsBinary(Boolean(res.is_binary));
        const txt = res.content ?? "";
        setContent(txt);
        setOrigContent(txt);
        setLoading(false);
        if (initialEditMode || (txt === "" && cls.isTextPreferred)) {
          requestAnimationFrame(() => editorRef.current?.focus());
        }
      })
      .catch((err) => {
        if (ac.signal.aborted) return;
        setLoadError(errorMessage(err));
        setLoading(false);
      });

    return () => ac.abort();
  }, [
    singleEntry?.path,
    singleEntry?.content_hash,
    singleEntry?.updated_at,
    singleEntry?.entry_type,
    forceLoadLarge,
  ]);

  const loadSnapshots = async (targetPath: string) => {
    try {
      const res = await apiFetch<{ snapshots: VfsSnapshotView[] }>(
        `/vfs/snapshots?path=${encodeURIComponent(targetPath)}`
      );
      setSnapshots(res.snapshots || []);
    } catch {
      setSnapshots([]);
    }
  };

  useEffect(() => {
    if (!singleEntry) {
      setSnapshots([]);
      setSnapsOpen(false);
      return;
    }
    void loadSnapshots(singleEntry.path);
  }, [singleEntry?.path, singleEntry?.updated_at]);

  const handleCreateVfsSnapshot = async (targetPath: string) => {
    if (snapBusy) return;
    setSnapBusy(true);
    try {
      const label = `Snapshot #${snapshots.length + 1}`;
      await apiFetch("/vfs/snapshots", { method: "POST", body: { path: targetPath, label } });
      await loadSnapshots(targetPath);
      setSnapsOpen(true);
      onToast(zh ? `已为 ${targetPath} 创建快照` : `Snapshot saved for ${targetPath}`, "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setSnapBusy(false);
    }
  };

  const handleRestoreVfsSnapshot = async (snap: VfsSnapshotView, targetPath: string) => {
    if (snapBusy) return;
    setSnapBusy(true);
    try {
      await apiFetch(`/vfs/snapshots/${encodeURIComponent(snap.id)}/restore`, {
        method: "POST",
        body: { path: targetPath },
      });
      await loadSnapshots(targetPath);
      if (singleEntry) onSaved({ ...singleEntry, updated_at: Date.now() });
      onToast(zh ? `已恢复快照：${snap.label || snap.id}` : `Restored snapshot: ${snap.label || snap.id}`, "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setSnapBusy(false);
    }
  };

  // Live safe SVG image preview from UTF-8 content (never executes scripts inside <img>)
  const svgPreviewUrl = useMemo(() => {
    if (!isSvg || isBinary || !content) return null;
    return URL.createObjectURL(new Blob([content], { type: "image/svg+xml" }));
  }, [isSvg, isBinary, content]);

  useEffect(() => {
    return () => {
      if (svgPreviewUrl) URL.revokeObjectURL(svgPreviewUrl);
    };
  }, [svgPreviewUrl]);

  const effectiveMediaUrl = isSvg ? svgPreviewUrl : blobUrl;

  const handleSave = async () => {
    if (!singleEntry || !isDirty || saving) return;
    setSaving(true);
    try {
      const updated = await apiFetch<VfsEntryInfo>("/vfs/file", {
        method: "PUT",
        body: { path: singleEntry.path, content },
      });
      setFileMeta(updated);
      setOrigContent(content);
      onSaved(updated);
      onToast(t("VFS file saved"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setSaving(false);
    }
  };

  const handleReplaceFile = async (file: File) => {
    if (!singleEntry) return;
    if (file.size > MAX_VFS_FILE_BYTES) {
      onToast(
        `${file.name}: ${t("File exceeds 16 MB limit")} (${formatBytesCompact(file.size)})`,
        "danger"
      );
      return;
    }
    setReplacing(true);
    try {
      const buf = await file.arrayBuffer();
      const b64 = arrayBufferToBase64(buf);
      const updated = await apiFetch<VfsEntryInfo>("/vfs/file", {
        method: "PUT",
        body: {
          path: singleEntry.path,
          content_base64: b64,
          mime_type: file.type || undefined,
        },
      });
      setFileMeta(updated);
      onSaved(updated);
      onToast(t("File replaced"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setReplacing(false);
    }
  };

  const handleDownload = async (entry: VfsEntryInfo) => {
    try {
      await downloadVfsFile(entry.path, entry.name);
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const onEditorKeyDown = (e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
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
      const next = `${content.slice(0, start)}  ${content.slice(end)}`;
      setContent(next);
      requestAnimationFrame(() => {
        el.selectionStart = el.selectionEnd = start + 2;
      });
    }
  };

  const lineCount = useMemo(() => (content ? content.split("\n").length : 0), [content]);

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
              disabled={snapBusy}
              onClick={() => void handleCreateVfsSnapshot(singleEntry.path)}
            >
              <Icon n="history" s={13} />
              <span>{zh ? `打目录快照 (${snapshots.length})` : `Snapshot folder (${snapshots.length})`}</span>
            </button>
            {snapshots.length > 0 && (
              <div class="vfs-snap-list">
                {snapshots.slice(0, 6).map((s) => (
                  <div key={s.id} class="vfs-snap-row">
                    <div class="truncate" style="min-width:0;flex:1">
                      <div class="xs truncate">{s.label || s.id.slice(0, 12)}</div>
                      <div class="xs muted mono">{formatAbsTime(s.created_at)} · {s.files.length} files</div>
                    </div>
                    <button
                      type="button"
                      class="btn-ghost btn-xs"
                      disabled={snapBusy}
                      onClick={() => void handleRestoreVfsSnapshot(s, singleEntry.path)}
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
    !loadError &&
    (info.category === "markdown" ||
      info.category === "html" ||
      isSvg ||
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
      disabled: replacing,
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
              {info.category === "markdown" || isSvg ? t("Preview") : t("Code")}
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={mode === "edit"}
              class={`seg-btn ${mode === "edit" ? "active" : ""}`}
              onClick={() => {
                setMode("edit");
                requestAnimationFrame(() => editorRef.current?.focus());
              }}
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
            {mode !== "web" && !isSvg && info.category !== "markdown" && (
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
              onClick={() => void handleCreateVfsSnapshot(meta.path)}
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
                    onClick={() => void handleRestoreVfsSnapshot(s, meta.path)}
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
        ) : info.isImage && mode !== "edit" && effectiveMediaUrl ? (
          <div class="vfs-media-stage">
            <div class={`vfs-img-frame ${imgZoomFull ? "is-zoom-full" : ""}`}>
              <img
                src={effectiveMediaUrl}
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
            <iframe class="vfs-pdf-frame" src={blobUrl} title={meta.name} />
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
                disabled={replacing}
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
        ) : mode === "edit" ? (
          <textarea
            ref={editorRef}
            class={`wb-code-textarea mono vfs-editor ${wrapLines ? "" : "is-nowrap"}`}
            spellcheck={false}
            value={content}
            onInput={(e) => setContent(e.currentTarget.value)}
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
                    onClick={() => setMode("edit")}
                  >
                    <Icon n="pencil" s={12} />
                    <span>{t("Start editing")}</span>
                  </button>
                }
              />
            )}
          </div>
        ) : isTabularFile(meta.name, meta.mime_type) && content.trim() ? (
          (() => {
            const fmt = tabularFormatMeta(meta.name, meta.mime_type);
            const parsed = parseCsv(content, fmt.delimiter);
            return (
              <div class="vfs-md-preview">
                <div class="md-table-wrap">
                  <table>
                    <thead>
                      <tr>
                        {parsed.headers.map((h, i) => (
                          <th key={i}>{h}</th>
                        ))}
                      </tr>
                    </thead>
                    <tbody>
                      {parsed.rows.slice(0, 200).map((r, ri) => (
                        <tr key={ri}>
                          {parsed.headers.map((_, ci) => (
                            <td key={ci}>{r[ci] ?? ""}</td>
                          ))}
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            );
          })()
        ) : (
          <div class="vfs-code-preview">
            {content ? (
              <pre class={`vfs-code-pre mono ${wrapLines ? "is-wrap" : ""}`}>
                <code>
                  <HighlightedCode code={content} lang={info.lang} />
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
