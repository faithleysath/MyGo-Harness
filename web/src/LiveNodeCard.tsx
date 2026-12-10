import type { TargetedDragEvent, TargetedKeyboardEvent } from "preact";
import { useEffect, useRef, useState } from "preact/hooks";
import {
  acquireBlockFileUrl,
  apiFetch,
  downloadAuthPath,
  errorMessage,
  formatBytesCompact,
  saveBlockToVfs,
} from "./api.ts";
import { ArtifactPreview } from "./ArtifactPreview.tsx";
import { ExtFrame, SAFE_MODE } from "./ExtHost.tsx";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type { IconName } from "./Icons.tsx";
import { Markdown } from "./markdown.tsx";
import type { BlockKindDescriptor, BlockView } from "./types.ts";
import { shouldAllowNativeContextMenu, useImeGuard } from "./ui.tsx";
import { isTabularFile, parseCsv, serializeCsv, tabularFormatMeta } from "./vfsUtils.ts";

export interface LiveNodeCardProps {
  node: BlockView;
  descriptor?: BlockKindDescriptor;
  pos: { x: number; y: number };
  size: { w: number; h: number };
  activeBranchId: string | null;
  theme: "light" | "dark";
  isLod: boolean;
  isSelected: boolean;
  isDragging: boolean;
  isFlashing: boolean;
  dropCls: string;
  onMeasure: (el: HTMLDivElement | null) => void;
  onSelect: () => void;
  onContextMenu: (e: MouseEvent) => void;
  onStartDrag: (e: PointerEvent) => void;
  onStartResize: (e: PointerEvent) => void;
  onStartWire: (e: PointerEvent) => void;
  onAskAi: (node: BlockView) => void;
  onOpenWorkbench: (nodeId: string) => void;
  onOpenDoc?: (nodeId: string) => void;
  onOpenComments: (node: BlockView) => void;
  onEnterCanvas?: (canvasId: string) => void;
  onForkArtifact: (node: BlockView) => void;
  onDelete: (node: BlockView) => void;
  onRefreshGraph: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}

function kindIconName(kind: string, iconStr?: string, isCsv = false): IconName {
  if (iconStr === "git-pull-request") return "gitPr";
  if (iconStr === "circle-dot") return "circleDot";
  if (kind === "canvas") return "network";
  if (kind === "doc") return "fileText";
  if (kind === "artifact") return "spark";
  if (kind === "file") return isCsv ? "table" : "paperclip";
  return "box";
}

function CsvFileBody({
  node,
  onSaved,
  onToast,
}: {
  node: BlockView;
  onSaved: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}) {
  const { locale, t } = useI18n();
  const fileName = typeof node.props?.filename === "string" ? node.props.filename : node.title;
  const fileMime = typeof node.props?.mime_type === "string" ? node.props.mime_type : "";
  const fmt = tabularFormatMeta(fileName, fileMime);
  const [cols, setCols] = useState<string[]>(locale === "zh" ? ["列 1", "列 2"] : ["Column 1", "Column 2"]);
  const [rows, setRows] = useState<string[][]>([["", ""]]);
  const [dirty, setDirty] = useState(false);
  const [loading, setLoading] = useState(false);
  const [savingVfs, setSavingVfs] = useState(false);

  useEffect(() => {
    if (!node.blob_hash && !node.vfs_path) return;
    let alive = true;
    let releaseFn: (() => void) | null = null;
    setLoading(true);
    acquireBlockFileUrl(node.id, node.content_hash)
      .then(async ({ url, release }) => {
        if (!alive) {
          release();
          return;
        }
        releaseFn = release;
        const text = await fetch(url).then((r) => r.text());
        if (!alive) return;
        const parsed = parseCsv(text, fmt.delimiter);
        setCols(parsed.headers);
        setRows(parsed.rows.length > 0 ? parsed.rows : [parsed.headers.map(() => "")]);
        setDirty(false);
      })
      .catch(() => {})
      .finally(() => {
        if (alive) setLoading(false);
      });
    return () => {
      alive = false;
      releaseFn?.();
    };
  }, [node.id, node.content_hash, fmt.delimiter]);

  const saveCsv = async (nextCols: string[], nextRows: string[][]) => {
    try {
      const serialized = serializeCsv(nextCols, nextRows, fmt.delimiter);
      await apiFetch(`/blocks/${encodeURIComponent(node.id)}`, {
        method: "PATCH",
        body: { content: serialized, mime_type: fmt.mimeType },
      });
      setDirty(false);
      onSaved();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  if (loading && !dirty) {
    return <div class="muted xs" style="padding:10px">{t("Loading…")}</div>;
  }

  return (
    <div class="canvas-card-body is-interactive live-table-body" onPointerDown={(e) => e.stopPropagation()}>
      <div class="live-table-scroll no-scrollbar">
        <table class="live-table">
          <thead>
            <tr>
              {cols.map((col, ci) => (
                <th key={ci}>
                  <input
                    type="text"
                    class="live-table-cell is-head"
                    value={col}
                    onInput={(e) => {
                      const next = [...cols];
                      next[ci] = e.currentTarget.value;
                      setCols(next);
                      setDirty(true);
                    }}
                    onBlur={() => {
                      if (dirty) void saveCsv(cols, rows);
                    }}
                  />
                </th>
              ))}
              {rows.length > 1 && <th class="live-table-del-head" />}
            </tr>
          </thead>
          <tbody>
            {rows.map((row, ri) => (
              <tr key={ri}>
                {cols.map((_, ci) => (
                  <td key={ci}>
                    <input
                      type="text"
                      class="live-table-cell"
                      value={row[ci] ?? ""}
                      onInput={(e) => {
                        const next = rows.map((r) => [...r]);
                        while (next[ri].length < cols.length) next[ri].push("");
                        next[ri][ci] = e.currentTarget.value;
                        setRows(next);
                        setDirty(true);
                      }}
                      onBlur={() => {
                        if (dirty) void saveCsv(cols, rows);
                      }}
                    />
                  </td>
                ))}
                {rows.length > 1 && (
                  <td class="live-table-row-del">
                    <button
                      type="button"
                      title={t("Delete row")}
                      aria-label={t("Delete row")}
                      onClick={() => {
                        const nextRows = rows.filter((_, idx) => idx !== ri);
                        setRows(nextRows);
                        void saveCsv(cols, nextRows);
                      }}
                    >
                      <Icon n="x" s={11} />
                    </button>
                  </td>
                )}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div class="row" style="justify-content:space-between;gap:6px">
        <div class="row gap-1">
          <button
            type="button"
            class="btn-ghost btn-xs"
            onClick={() => {
              const nextRows = [...rows, cols.map(() => "")];
              setRows(nextRows);
              void saveCsv(cols, nextRows);
            }}
          >
            <Icon n="plus" s={11} />
            <span>{t("Row")}</span>
          </button>
          <button
            type="button"
            class="btn-ghost btn-xs"
            onClick={() => {
              const colPrefix = locale === "zh" ? "列" : "Col";
              const nextCols = [...cols, `${colPrefix} ${cols.length + 1}`];
              const nextRows = rows.map((r) => [...r, ""]);
              setCols(nextCols);
              setRows(nextRows);
              void saveCsv(nextCols, nextRows);
            }}
          >
            <Icon n="plus" s={11} />
            <span>{t("Col")}</span>
          </button>
        </div>
        <div class="row gap-1">
          {node.blob_hash && !node.vfs_path && (
            <button
              type="button"
              class="btn-ghost btn-xs"
              disabled={savingVfs}
              title={locale === "zh" ? "保存到 VFS（自动集群同步）" : "Save to VFS (cluster-synced)"}
              onClick={async (e) => {
                e.stopPropagation();
                if (savingVfs) return;
                const cleanName = (fileName || `table-${node.id.slice(-6)}.${fmt.label.toLowerCase()}`).replace(/[/\\]/g, "_");
                setSavingVfs(true);
                try {
                  const dest = await saveBlockToVfs(node.id, cleanName);
                  onSaved();
                  onToast(locale === "zh" ? `已保存到 VFS: ${dest}` : `Saved to VFS: ${dest}`, "ok");
                } catch (err) {
                  onToast(errorMessage(err), "danger");
                } finally {
                  setSavingVfs(false);
                }
              }}
            >
              <Icon n="folderPlus" s={11} />
              <span>{savingVfs ? (locale === "zh" ? "保存中…" : "Saving…") : (locale === "zh" ? "存到 VFS" : "VFS")}</span>
            </button>
          )}
          <button
            type="button"
            class="btn-ghost btn-xs"
            title={locale === "zh" ? "下载表格文件" : "Download table file"}
            onClick={(e) => {
              e.stopPropagation();
              void downloadAuthPath(
                `/blocks/${encodeURIComponent(node.id)}/file`,
                fileName || `table.${fmt.label.toLowerCase()}`
              ).catch((err) => onToast(errorMessage(err), "danger"));
            }}
          >
            <Icon n="download" s={11} />
          </button>
          {dirty && (
            <button type="button" class="btn-primary btn-xs" onClick={() => void saveCsv(cols, rows)}>
              {t("Save")}
            </button>
          )}
        </div>
      </div>
    </div>
  );
}

function FileBlockBody({
  node,
  onUploaded,
  onToast,
}: {
  node: BlockView;
  onUploaded: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}) {
  const { locale, t } = useI18n();
  const fileInputRef = useRef<HTMLInputElement>(null);
  const [uploading, setUploading] = useState(false);
  const [savingVfs, setSavingVfs] = useState(false);
  const [dragOver, setDragOver] = useState(false);
  const [mediaUrl, setMediaUrl] = useState<string | null>(null);

  const filename = typeof node.props?.filename === "string" ? node.props.filename : node.title || "";
  const mime = typeof node.props?.mime_type === "string" ? node.props.mime_type : "";
  const sizeBytes = typeof node.props?.byte_len === "number" ? node.props.byte_len : null;
  const hasContent = Boolean(node.blob_hash || node.vfs_path);
  const isImg = mime.startsWith("image/");
  const isAudio = mime.startsWith("audio/");
  const isVideo = mime.startsWith("video/");

  useEffect(() => {
    if (!hasContent || (!isImg && !isAudio && !isVideo)) {
      setMediaUrl(null);
      return;
    }
    let alive = true;
    let releaseFn: (() => void) | null = null;
    acquireBlockFileUrl(node.id, node.content_hash)
      .then(({ url, release }) => {
        if (!alive) {
          release();
          return;
        }
        releaseFn = release;
        setMediaUrl(url);
      })
      .catch(() => {});
    return () => {
      alive = false;
      releaseFn?.();
    };
  }, [node.id, node.content_hash, hasContent, isImg, isAudio, isVideo]);

  const handleFile = async (file: File) => {
    setUploading(true);
    try {
      const ct = file.type || "application/octet-stream";
      const q = new URLSearchParams({ filename: file.name || "file.bin" }).toString();
      const uploaded = await apiFetch<{
        id: string;
        mime_type: string;
        filename: string;
        byte_len: number;
        content_hash: string;
      }>(`/attachments?${q}`, {
        method: "POST",
        headers: { "Content-Type": ct },
        body: file,
      });
      const isDefaultTitle =
        !node.title || node.title === "File" || node.title === "Attachment" || node.title === "文件" || node.title === "附件";
      await apiFetch(`/blocks/${encodeURIComponent(node.id)}`, {
        method: "PATCH",
        body: {
          title: isDefaultTitle ? uploaded.filename || file.name : node.title,
          blob_hash: uploaded.content_hash,
          mime_type: uploaded.mime_type || ct,
          props: {
            filename: uploaded.filename || file.name,
            mime_type: uploaded.mime_type || ct,
            byte_len: uploaded.byte_len ?? file.size,
          },
        },
      });
      onUploaded();
      onToast(t("Attachment uploaded"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setUploading(false);
    }
  };

  const onDragOver = (e: TargetedDragEvent<HTMLDivElement>) => {
    if (!e.dataTransfer?.types?.includes("Files")) return;
    e.preventDefault();
    e.stopPropagation();
    setDragOver(true);
  };

  const onDragLeave = (e: TargetedDragEvent<HTMLDivElement>) => {
    e.preventDefault();
    e.stopPropagation();
    setDragOver(false);
  };

  const onDrop = (e: TargetedDragEvent<HTMLDivElement>) => {
    e.preventDefault();
    e.stopPropagation();
    setDragOver(false);
    const f = e.dataTransfer?.files?.[0];
    if (f) void handleFile(f);
  };

  return (
    <div class="live-att-body" onDragOver={onDragOver} onDragLeave={onDragLeave} onDrop={onDrop}>
      <input
        ref={fileInputRef}
        type="file"
        style="display:none"
        onChange={(e) => {
          const f = e.currentTarget.files?.[0];
          if (f) void handleFile(f);
          e.currentTarget.value = "";
        }}
      />
      {hasContent ? (
        <div class="live-att-preview">
          {mediaUrl && isImg ? (
            <img src={mediaUrl} alt={filename || node.title} class="live-att-img" />
          ) : mediaUrl && isVideo ? (
            <video src={mediaUrl} controls class="live-att-img" />
          ) : mediaUrl && isAudio ? (
            <audio src={mediaUrl} controls style="width:100%" />
          ) : (
            <div class="live-att-file-card">
              <Icon n="paperclip" s={18} />
              <div class="truncate" style="min-width:0;flex:1">
                <div class="small truncate" style="font-weight:600">{filename || node.title}</div>
                <div class="meta-inline xs muted mono">
                  {mime && <span>{mime}</span>}
                  {sizeBytes != null && <span>{formatBytesCompact(sizeBytes)}</span>}
                </div>
                {node.vfs_path && <div class="xs muted mono truncate">{node.vfs_path}</div>}
              </div>
              <button
                type="button"
                class="btn-icon btn-xs"
                title={locale === "zh" ? "下载" : "Download"}
                onClick={(e) => {
                  e.stopPropagation();
                  void downloadAuthPath(
                    `/blocks/${encodeURIComponent(node.id)}/file`,
                    filename || node.title || "file"
                  );
                }}
              >
                <Icon n="download" s={13} />
              </button>
            </div>
          )}
          <div class="row gap-1" style="margin-top:4px;flex-wrap:wrap">
            <button
              type="button"
              class="btn-ghost btn-xs live-att-replace"
              disabled={uploading}
              onClick={(e) => {
                e.stopPropagation();
                fileInputRef.current?.click();
              }}
            >
              {uploading ? t("Uploading…") : t("Replace")}
            </button>
            {node.blob_hash && !node.vfs_path && (
              <button
                type="button"
                class="btn-ghost btn-xs"
                disabled={savingVfs}
                title={locale === "zh" ? "将此文件落盘到 VFS 工作区目录（自动集群同步）" : "Save a zero-copy VFS file entry (cluster-synced)"}
                onClick={async (e) => {
                  e.stopPropagation();
                  if (savingVfs) return;
                  const cleanName = (filename || node.title || `file-${node.id.slice(-6)}`).replace(/[/\\]/g, "_");
                  setSavingVfs(true);
                  try {
                    const dest = await saveBlockToVfs(node.id, cleanName);
                    onUploaded();
                    onToast(locale === "zh" ? `已保存到 VFS: ${dest}` : `Saved to VFS: ${dest}`, "ok");
                  } catch (err) {
                    onToast(errorMessage(err), "danger");
                  } finally {
                    setSavingVfs(false);
                  }
                }}
              >
                <Icon n="folderPlus" s={12} />
                <span>{savingVfs ? (locale === "zh" ? "保存中…" : "Saving…") : (locale === "zh" ? "存到 VFS" : "Save to VFS")}</span>
              </button>
            )}
          </div>
        </div>
      ) : (
        <button
          type="button"
          class={`live-att-dropzone ${dragOver ? "is-dragover" : ""}`}
          disabled={uploading}
          onClick={(e) => {
            e.stopPropagation();
            fileInputRef.current?.click();
          }}
        >
          <Icon n="paperclip" s={18} />
          <span class="small">{uploading ? t("Uploading…") : t("Click to attach image or file")}</span>
        </button>
      )}
    </div>
  );
}

export function LiveNodeCard({
  node,
  descriptor,
  pos,
  size,
  activeBranchId,
  theme,
  isLod,
  isSelected,
  isDragging,
  isFlashing,
  dropCls,
  onMeasure,
  onSelect,
  onContextMenu,
  onStartDrag,
  onStartResize,
  onStartWire,
  onAskAi,
  onOpenWorkbench,
  onOpenDoc,
  onOpenComments,
  onEnterCanvas,
  onForkArtifact,
  onDelete,
  onRefreshGraph,
  onToast,
}: LiveNodeCardProps) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const ime = useImeGuard();

  const [editingTitle, setEditingTitle] = useState(false);
  const [titleDraft, setTitleDraft] = useState(node.title);

  // Doc inline Markdown editing
  const [editingDoc, setEditingDoc] = useState(false);
  const docMarkdown = typeof node.props?.markdown === "string" ? node.props.markdown : "";
  const [docDraft, setDocDraft] = useState(docMarkdown);
  const [savingDoc, setSavingDoc] = useState(false);

  // Plugin refresh state
  const [refreshingPlugin, setRefreshingPlugin] = useState(false);

  useEffect(() => {
    setTitleDraft(node.title);
  }, [node.title]);

  useEffect(() => {
    if (!editingDoc && node.kind === "doc") {
      setDocDraft(docMarkdown);
    }
  }, [node.content_hash, docMarkdown, node.kind, editingDoc]);

  const commitTitle = async () => {
    setEditingTitle(false);
    const trimmed = titleDraft.trim();
    if (!trimmed || trimmed === node.title) {
      setTitleDraft(node.title);
      return;
    }
    try {
      await apiFetch(`/blocks/${encodeURIComponent(node.id)}`, {
        method: "PATCH",
        body: { title: trimmed },
      });
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const commitDoc = async () => {
    if (savingDoc) return;
    setSavingDoc(true);
    try {
      await apiFetch(`/blocks/${encodeURIComponent(node.id)}`, {
        method: "PATCH",
        body: { markdown: docDraft },
      });
      setEditingDoc(false);
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setSavingDoc(false);
    }
  };

  const handleRefreshPlugin = async () => {
    if (refreshingPlugin) return;
    setRefreshingPlugin(true);
    try {
      await apiFetch(`/blocks/${encodeURIComponent(node.id)}/refresh`, { method: "POST" });
      onRefreshGraph();
      onToast(t("Refreshed live node"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setRefreshingPlugin(false);
    }
  };

  const isPlugin = node.kind.startsWith("ext:");
  const fileName = typeof node.props?.filename === "string" ? node.props.filename : node.title;
  const fileMime = typeof node.props?.mime_type === "string" ? node.props.mime_type : "";
  const isCsv = node.kind === "file" && isTabularFile(fileName, fileMime);
  const tabularLabel = isCsv ? tabularFormatMeta(fileName, fileMime).label : null;

  const kindLabel =
    descriptor?.label ||
    (node.kind === "canvas"
      ? zh
        ? "子画布"
        : "Sub-Canvas"
      : node.kind === "doc"
        ? zh
          ? "文档"
          : "Doc"
        : node.kind === "artifact"
          ? t("Artifact")
          : node.kind === "file"
            ? tabularLabel || (zh ? "文件" : "File")
            : node.kind);

  const vfsDir =
    node.vfs_path ||
    (typeof node.props?.vfs_dir === "string" && node.props.vfs_dir) ||
    `/artifacts/${node.id}`;
  const artifactType =
    (typeof node.props?.artifact_type === "string" && node.props.artifact_type) || "html";
  const entryFile =
    (typeof node.props?.entry === "string" && node.props.entry) || "index.html";

  const artifactTypeLabel =
    artifactType === "slides"
      ? t("Slides")
      : artifactType === "markdown"
        ? t("Doc")
        : artifactType === "svg"
          ? t("SVG")
          : t("Web");

  return (
    <div
      ref={onMeasure}
      data-card-id={node.id}
      data-live-node="1"
      class={`canvas-card live-node-card live-kind-${node.kind.replace(/[^a-z0-9_-]/gi, "-")} ${isSelected ? "is-selected" : ""} ${isDragging ? "is-dragging" : ""} ${dropCls} ${isLod ? "is-lod" : ""} ${isFlashing ? "is-flash" : ""}`}
      style={`width:${size.w}px;${node.kind === "artifact" || isPlugin ? `height:${size.h}px;` : `min-height:${Math.max(136, size.h)}px;`}transform:translate3d(${pos.x}px,${pos.y}px,0);`}
      onPointerDown={(e) => {
        onSelect();
        onStartDrag(e);
      }}
      onContextMenu={(e) => {
        if (shouldAllowNativeContextMenu(e)) return;
        e.preventDefault();
        e.stopPropagation();
        onSelect();
        onContextMenu(e);
      }}
    >
      {/* Floating Selection Quick Action Bar */}
      {isSelected && !isDragging && !isLod && (
        <div
          class="canvas-sel-bar"
          onPointerDown={(e) => e.stopPropagation()}
          onClick={(e) => e.stopPropagation()}
        >
          {node.kind === "canvas" && onEnterCanvas && (
            <button
              type="button"
              class="canvas-sel-btn is-primary"
              onClick={() => onEnterCanvas(node.id)}
            >
              <Icon n="arrowRight" s={12} />
              <span>{zh ? "进入画布" : "Enter"}</span>
            </button>
          )}
          {node.kind === "doc" && (
            <>
              {onOpenDoc && (
                <button
                  type="button"
                  class="canvas-sel-btn is-primary"
                  onClick={() => onOpenDoc(node.id)}
                >
                  <Icon n="expand" s={12} />
                  <span>{zh ? "全页编辑" : "Open Page"}</span>
                </button>
              )}
              <button
                type="button"
                class={`canvas-sel-btn ${onOpenDoc ? "" : "is-primary"}`}
                onClick={() => setEditingDoc((v) => !v)}
              >
                <Icon n="pencil" s={12} />
                <span>{zh ? "快捷编辑" : t("Edit")}</span>
              </button>
            </>
          )}
          {node.kind === "artifact" && (
            <>
              <button
                type="button"
                class="canvas-sel-btn is-primary"
                onClick={() => onOpenWorkbench(node.id)}
              >
                <Icon n="expand" s={12} />
                <span>{t("Open Workbench")}</span>
              </button>
              <button
                type="button"
                class="canvas-sel-btn"
                onClick={() => onForkArtifact(node)}
              >
                <Icon n="gitBranch" s={12} />
                <span>{t("Duplicate")}</span>
              </button>
            </>
          )}
          {isPlugin && (
            <button
              type="button"
              class="canvas-sel-btn"
              disabled={refreshingPlugin}
              onClick={() => void handleRefreshPlugin()}
            >
              <Icon n="refresh" s={12} cls={refreshingPlugin ? "spin" : ""} />
              <span>{t("Refresh")}</span>
            </button>
          )}
          {node.kind !== "canvas" && (
            <>
              <button
                type="button"
                class="canvas-sel-btn"
                onClick={() => {
                  if (node.kind === "artifact") onOpenWorkbench(node.id);
                  else onOpenComments(node);
                }}
              >
                <Icon n="message" s={12} />
                <span>{t("Comments")}</span>
              </button>
              <button
                type="button"
                class="canvas-sel-btn"
                onClick={() => onAskAi(node)}
              >
                <Icon n="spark" s={12} />
                <span>{t("Ask AI with this")}</span>
              </button>
            </>
          )}
          <span class="canvas-sel-sep" aria-hidden="true" />
          <button
            type="button"
            class="canvas-sel-btn is-danger"
            title={t("Delete node")}
            aria-label={t("Delete node")}
            onClick={() => onDelete(node)}
          >
            <Icon n="trash" s={12} />
          </button>
        </div>
      )}

      <span class={`canvas-port canvas-port-in ${dropCls === "is-drop-valid" ? "is-hot" : ""}`} aria-hidden="true" />

      {/* Header */}
      <div class="canvas-card-head live-node-head" data-drag-handle="1">
        <div class="canvas-card-head-left">
          <span class="live-kind-icon" aria-hidden="true">
            <Icon n={kindIconName(node.kind, descriptor?.icon, isCsv)} s={13} />
          </span>
          {editingTitle ? (
            <input
              type="text"
              class="live-title-inline"
              value={titleDraft}
              autoFocus
              onPointerDown={(e) => e.stopPropagation()}
              onInput={(e) => setTitleDraft(e.currentTarget.value)}
              onBlur={() => void commitTitle()}
              onKeyDown={(e) => {
                if (e.key === "Enter" && !ime.isImeEnter(e)) e.currentTarget.blur();
                else if (e.key === "Escape") {
                  setEditingTitle(false);
                  setTitleDraft(node.title);
                }
              }}
            />
          ) : (
            <span
              class="canvas-card-title truncate"
              title={t("Double-click to rename")}
              onDblClick={(e) => {
                e.stopPropagation();
                setEditingTitle(true);
              }}
            >
              {node.title || kindLabel}
            </span>
          )}
        </div>
        <div class="canvas-card-head-actions">
          {node.kind === "artifact" && <span class="live-kind-badge">{artifactTypeLabel}</span>}
          {tabularLabel && <span class="live-kind-badge">{tabularLabel}</span>}
          {node.kind === "canvas" && (
            <span class="live-kind-badge">{node.child_count} {zh ? "项" : "items"}</span>
          )}
          {isPlugin && (
            <button
              type="button"
              class="btn-icon btn-xs hover-reveal"
              title={t("Refresh live data")}
              aria-label={t("Refresh live data")}
              disabled={refreshingPlugin}
              onClick={(e) => {
                e.stopPropagation();
                void handleRefreshPlugin();
              }}
            >
              <Icon n="refresh" s={12} cls={refreshingPlugin ? "spin" : ""} />
            </button>
          )}
          {node.kind !== "canvas" && (
            <button
              type="button"
              class={`btn-icon btn-xs live-cmt-btn ${node.open_comment_count > 0 ? "has-comments" : "hover-reveal"}`}
              title={t("Comments")}
              aria-label={t("Comments")}
              onClick={(e) => {
                e.stopPropagation();
                if (node.kind === "artifact") onOpenWorkbench(node.id);
                else onOpenComments(node);
              }}
            >
              <Icon n="message" s={12} />
              {node.open_comment_count > 0 && <span class="mono xs">{node.open_comment_count}</span>}
            </button>
          )}
          <button
            type="button"
            class="btn-icon btn-xs hover-reveal"
            title={t("Delete node")}
            aria-label={t("Delete node")}
            onClick={(e) => {
              e.stopPropagation();
              onDelete(node);
            }}
          >
            <Icon n="x" s={12} />
          </button>
        </div>
      </div>

      {/* Body */}
      {!isLod && (
        <>
          {node.kind === "canvas" && (
            <div
              class="canvas-card-body live-portal-body"
              onDblClick={(e) => {
                e.stopPropagation();
                onEnterCanvas?.(node.id);
              }}
            >
              <div class="live-portal-inner">
                <Icon n="network" s={22} />
                <div class="muted xs">
                  {zh ? "双击或点击下方进入嵌套子画布" : "Double-click to open nested sub-canvas"}
                </div>
                {onEnterCanvas && (
                  <button
                    type="button"
                    class="btn-ghost btn-xs"
                    onClick={(e) => {
                      e.stopPropagation();
                      onEnterCanvas(node.id);
                    }}
                  >
                    <span>{zh ? "进入画布" : "Enter Canvas"}</span>
                    <Icon n="arrowRight" s={12} />
                  </button>
                )}
              </div>
            </div>
          )}

          {node.kind === "doc" && (
            <div class={`canvas-card-body live-note-body ${editingDoc ? "is-interactive" : "is-clickable"}`}>
              {editingDoc ? (
                <>
                  <textarea
                    class="canvas-inline-textarea live-note-ta"
                    rows={6}
                    autoFocus
                    placeholder={t("Write Markdown note… (⌘Enter to save)")}
                    value={docDraft}
                    onPointerDown={(e) => e.stopPropagation()}
                    onCompositionStart={ime.onCompositionStart}
                    onCompositionEnd={ime.onCompositionEnd}
                    onInput={(e) => setDocDraft(e.currentTarget.value)}
                    onKeyDown={(e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
                      if ((e.metaKey || e.ctrlKey) && e.key === "Enter" && !ime.isImeEnter(e)) {
                        e.preventDefault();
                        void commitDoc();
                      } else if (e.key === "Escape") {
                        setEditingDoc(false);
                        setDocDraft(docMarkdown);
                      }
                    }}
                  />
                  <div class="row" style="justify-content:flex-end;gap:6px">
                    <button
                      type="button"
                      class="btn-ghost btn-xs"
                      onClick={(e) => {
                        e.stopPropagation();
                        setEditingDoc(false);
                        setDocDraft(docMarkdown);
                      }}
                    >
                      {t("Cancel")}
                    </button>
                    <button
                      type="button"
                      class="btn-primary btn-xs"
                      disabled={savingDoc}
                      onClick={(e) => {
                        e.stopPropagation();
                        void commitDoc();
                      }}
                    >
                      {savingDoc ? t("Saving…") : t("Save")}
                    </button>
                  </div>
                </>
              ) : (
                <div
                  class="live-note-rendered"
                  onDblClick={(e) => {
                    e.stopPropagation();
                    if (onOpenDoc) onOpenDoc(node.id);
                    else setEditingDoc(true);
                  }}
                >
                  {docMarkdown.trim() ? (
                    <Markdown text={docMarkdown} />
                  ) : (
                    <span class="live-note-placeholder">
                      {zh ? "双击打开文档块流编辑器…" : "Double-click to open doc editor…"}
                    </span>
                  )}
                </div>
              )}
            </div>
          )}

          {node.kind === "artifact" && (
            <div
              class="live-artifact-preview-box"
              onClick={(e) => {
                e.stopPropagation();
                onOpenWorkbench(node.id);
              }}
            >
              <ArtifactPreview
                vfsDir={vfsDir}
                artifactType={artifactType}
                entryFile={entryFile}
                revKey={node.content_hash}
                compact
                theme={theme}
              />
              <button
                type="button"
                class="live-artifact-hover-cta"
                onClick={(e) => {
                  e.stopPropagation();
                  onOpenWorkbench(node.id);
                }}
              >
                <Icon n="expand" s={12} />
                <span>{t("Open Workbench")}</span>
              </button>
            </div>
          )}

          {node.kind === "file" &&
            (isCsv ? (
              <CsvFileBody node={node} onSaved={onRefreshGraph} onToast={onToast} />
            ) : (
              <div class="canvas-card-body is-interactive">
                <FileBlockBody node={node} onUploaded={onRefreshGraph} onToast={onToast} />
              </div>
            ))}

          {isPlugin && (
            <div class="live-plugin-body" onPointerDown={(e) => e.stopPropagation()}>
              {descriptor?.ext_id && descriptor.card_ui && !SAFE_MODE ? (
                <ExtFrame
                  extId={descriptor.ext_id}
                  path={descriptor.card_ui}
                  branchId={activeBranchId}
                  nodeId={node.id}
                  node={node}
                  theme={theme}
                  locale={locale}
                  title={node.title}
                  className="canvas-plugin-frame"
                  onToast={onToast}
                />
              ) : (
                <div class="canvas-card-body">
                  {Object.entries(node.props || {})
                    .filter(([, v]) => v !== null && v !== undefined && v !== "")
                    .slice(0, 6)
                    .map(([k, v]) => (
                      <div key={k} class="live-plugin-kv">
                        <span class="xs muted mono">{k}</span>
                        <span class="xs truncate">
                          {typeof v === "string" || typeof v === "number" || typeof v === "boolean"
                            ? String(v)
                            : JSON.stringify(v).slice(0, 80)}
                        </span>
                      </div>
                    ))}
                </div>
              )}
            </div>
          )}

          {/* Resize grip */}
          <div
            class="canvas-resize-handle"
            title={t("Drag to resize")}
            onPointerDown={(e) => {
              e.stopPropagation();
              onStartResize(e);
            }}
          />

          {/* Bottom + Port: drag wire to connect or ask AI */}
          {node.kind !== "canvas" && (
            <button
              type="button"
              class="canvas-port canvas-port-out live-port-out"
              title={t("Drag to blank canvas to ask AI with this node, or wire to another node / QA draft")}
              aria-label={t("Connect from node")}
              onPointerDown={(e) => {
                e.stopPropagation();
                onStartWire(e);
              }}
            />
          )}
        </>
      )}
    </div>
  );
}
