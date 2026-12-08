import type { TargetedDragEvent, TargetedKeyboardEvent } from "preact";
import { useEffect, useRef, useState } from "preact/hooks";
import { acquireMediaUrl, apiFetch, errorMessage, formatBytesCompact } from "./api.ts";
import { ArtifactPreview } from "./ArtifactPreview.tsx";
import { ExtFrame, SAFE_MODE } from "./ExtHost.tsx";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type { IconName } from "./Icons.tsx";
import { Markdown } from "./markdown.tsx";
import type { CanvasNodeView, NodeKindDescriptor } from "./types.ts";
import { useImeGuard, shouldAllowNativeContextMenu } from "./ui.tsx";

export interface LiveNodeCardProps {
  node: CanvasNodeView;
  descriptor?: NodeKindDescriptor;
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
  onAskAi: (node: CanvasNodeView) => void;
  onOpenWorkbench: (nodeId: string) => void;
  onOpenComments: (node: CanvasNodeView) => void;
  onForkArtifact: (node: CanvasNodeView) => void;
  onDelete: (node: CanvasNodeView) => void;
  onRefreshGraph: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}

function kindIconName(kind: string, iconStr?: string): IconName {
  if (iconStr === "git-pull-request") return "gitPr";
  if (iconStr === "circle-dot") return "circleDot";
  if (kind === "note") return "fileText";
  if (kind === "artifact") return "spark";
  if (kind === "table") return "table";
  if (kind === "attachment") return "paperclip";
  return "box";
}

function AttachmentMediaBody({
  node,
  onUploaded,
  onToast,
}: {
  node: CanvasNodeView;
  onUploaded: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}) {
  const { t } = useI18n();
  const fileInputRef = useRef<HTMLInputElement>(null);
  const [uploading, setUploading] = useState(false);
  const [dragOver, setDragOver] = useState(false);
  const [mediaUrl, setMediaUrl] = useState<string | null>(null);

  const attId = typeof node.data?.attachment_id === "string" ? node.data.attachment_id : "";
  const filename = typeof node.data?.filename === "string" ? node.data.filename : "";
  const mime = typeof node.data?.mime_type === "string" ? node.data.mime_type : "";
  const sizeBytes = typeof node.data?.byte_len === "number" ? node.data.byte_len : null;
  const isImg = mime.startsWith("image/");

  useEffect(() => {
    if (!attId || !isImg) {
      setMediaUrl(null);
      return;
    }
    let alive = true;
    let releaseFn: (() => void) | null = null;
    acquireMediaUrl(attId)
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
  }, [attId, isImg]);

  const handleFile = async (file: File) => {
    setUploading(true);
    try {
      const fd = new FormData();
      fd.append("file", file);
      const token = (() => {
        try {
          return localStorage.getItem("mygo_token") || "";
        } catch {
          return "";
        }
      })();
      const headers = new Headers();
      if (token) headers.set("Authorization", `Bearer ${token}`);
      const res = await fetch("/attachments", { method: "POST", headers, body: fd });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      const uploaded = (await res.json()) as { id: string; mime_type?: string; byte_len?: number };
      const isDefaultTitle = !node.title || node.title === "Attachment" || node.title === "文件" || node.title === "附件";
      await apiFetch(`/canvas/nodes/${encodeURIComponent(node.id)}`, {
        method: "PATCH",
        body: {
          title: isDefaultTitle ? file.name : node.title,
          data: {
            attachment_id: uploaded.id,
            filename: file.name,
            mime_type: uploaded.mime_type || file.type || "application/octet-stream",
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
      {attId ? (
        <div class="live-att-preview">
          {mediaUrl && isImg ? (
            <img src={mediaUrl} alt={filename || node.title} class="live-att-img" />
          ) : (
            <div class="live-att-file-card">
              <Icon n="paperclip" s={18} />
              <div class="truncate" style="min-width:0;flex:1">
                <div class="small truncate" style="font-weight:600">{filename || node.title}</div>
                <div class="meta-inline xs muted mono">
                  {mime && <span>{mime}</span>}
                  {sizeBytes != null && <span>{formatBytesCompact(sizeBytes)}</span>}
                </div>
              </div>
            </div>
          )}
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
  onOpenComments,
  onForkArtifact,
  onDelete,
  onRefreshGraph,
  onToast,
}: LiveNodeCardProps) {
  const { locale, t } = useI18n();
  const ime = useImeGuard();

  const [editingTitle, setEditingTitle] = useState(false);
  const [titleDraft, setTitleDraft] = useState(node.title);

  // Note inline Markdown editing
  const [editingNote, setEditingNote] = useState(false);
  const [noteDraft, setNoteDraft] = useState(
    typeof node.data?.markdown === "string" ? node.data.markdown : ""
  );
  const [savingNote, setSavingNote] = useState(false);

  // Table inline editing
  const defaultCols = locale === "zh" ? ["列 1", "列 2"] : ["Column 1", "Column 2"];
  const rawCols = Array.isArray(node.data?.columns) ? (node.data.columns as string[]) : defaultCols;
  const rawRows = Array.isArray(node.data?.rows) ? (node.data.rows as string[][]) : [["", ""]];
  const [tableCols, setTableCols] = useState<string[]>(rawCols);
  const [tableRows, setTableRows] = useState<string[][]>(rawRows);
  const [tableDirty, setTableDirty] = useState(false);

  // Plugin refresh state
  const [refreshingPlugin, setRefreshingPlugin] = useState(false);

  useEffect(() => {
    setTitleDraft(node.title);
  }, [node.title]);

  useEffect(() => {
    if (!editingNote && node.kind === "note") {
      setNoteDraft(typeof node.data?.markdown === "string" ? node.data.markdown : "");
    }
  }, [node.rev, node.data, node.kind, editingNote]);

  useEffect(() => {
    if (!tableDirty && node.kind === "table") {
      setTableCols(Array.isArray(node.data?.columns) ? (node.data.columns as string[]) : defaultCols);
      setTableRows(Array.isArray(node.data?.rows) ? (node.data.rows as string[][]) : [["", ""]]);
    }
  }, [node.rev, node.data, node.kind, tableDirty]);

  const commitTitle = async () => {
    setEditingTitle(false);
    const trimmed = titleDraft.trim();
    if (!trimmed || trimmed === node.title) {
      setTitleDraft(node.title);
      return;
    }
    try {
      await apiFetch(`/canvas/nodes/${encodeURIComponent(node.id)}`, {
        method: "PATCH",
        body: { title: trimmed },
      });
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const commitNote = async () => {
    if (savingNote) return;
    setSavingNote(true);
    try {
      await apiFetch(`/canvas/nodes/${encodeURIComponent(node.id)}`, {
        method: "PATCH",
        body: { data: { ...node.data, markdown: noteDraft } },
      });
      setEditingNote(false);
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setSavingNote(false);
    }
  };

  const saveTable = async (cols: string[], rows: string[][]) => {
    try {
      await apiFetch(`/canvas/nodes/${encodeURIComponent(node.id)}`, {
        method: "PATCH",
        body: { data: { ...node.data, columns: cols, rows } },
      });
      setTableDirty(false);
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const handleRefreshPlugin = async () => {
    if (refreshingPlugin) return;
    setRefreshingPlugin(true);
    try {
      await apiFetch(`/canvas/nodes/${encodeURIComponent(node.id)}/refresh`, { method: "POST" });
      onRefreshGraph();
      onToast(t("Refreshed live node"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setRefreshingPlugin(false);
    }
  };

  const isPlugin = node.kind.startsWith("ext:");
  const kindLabel =
    descriptor?.label ||
    (node.kind === "note"
      ? t("Note")
      : node.kind === "artifact"
        ? t("Artifact")
        : node.kind === "table"
          ? t("Table")
          : node.kind === "attachment"
            ? t("Attachment")
            : node.kind);

  const vfsDir =
    (typeof node.data?.vfs_dir === "string" && node.data.vfs_dir) || `/artifacts/${node.id}`;
  const artifactType =
    (typeof node.data?.artifact_type === "string" && node.data.artifact_type) || "html";
  const entryFile =
    (typeof node.data?.entry === "string" && node.data.entry) || "index.html";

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
      style={`width:${size.w}px;${node.kind === "artifact" || isPlugin ? `height:${size.h}px;` : `min-height:${Math.min(size.h, 144)}px;`}transform:translate3d(${pos.x}px,${pos.y}px,0);`}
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
      {/* Floating Selection Quick Action Bar (Figma / Affine style) */}
      {isSelected && !isDragging && !isLod && (
        <div
          class="canvas-sel-bar"
          onPointerDown={(e) => e.stopPropagation()}
          onClick={(e) => e.stopPropagation()}
        >
          {node.kind === "note" && (
            <button
              type="button"
              class="canvas-sel-btn is-primary"
              onClick={() => setEditingNote((v) => !v)}
            >
              <Icon n="pencil" s={12} />
              <span>{t("Edit")}</span>
            </button>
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

      {/* Clean Minimal Header */}
      <div class="canvas-card-head live-node-head" data-drag-handle="1">
        <div class="canvas-card-head-left">
          <span class="live-kind-icon" aria-hidden="true">
            <Icon n={kindIconName(node.kind, descriptor?.icon)} s={13} />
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
          {node.kind === "artifact" && (
            <span class="live-kind-badge">{artifactTypeLabel}</span>
          )}
          {node.kind === "artifact" && node.snapshot_count > 0 && (
            <span class="pill xs mono">v{node.snapshot_count}</span>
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
          {node.kind === "note" && (
            <div class={`canvas-card-body live-note-body ${editingNote ? "is-interactive" : "is-clickable"}`}>
              {editingNote ? (
                <>
                  <textarea
                    class="canvas-inline-textarea live-note-ta"
                    rows={5}
                    autoFocus
                    placeholder={t("Write Markdown note… (⌘Enter to save)")}
                    value={noteDraft}
                    onPointerDown={(e) => e.stopPropagation()}
                    onCompositionStart={ime.onCompositionStart}
                    onCompositionEnd={ime.onCompositionEnd}
                    onInput={(e) => setNoteDraft(e.currentTarget.value)}
                    onKeyDown={(e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
                      if ((e.metaKey || e.ctrlKey) && e.key === "Enter" && !ime.isImeEnter(e)) {
                        e.preventDefault();
                        void commitNote();
                      } else if (e.key === "Escape") {
                        setEditingNote(false);
                        setNoteDraft(typeof node.data?.markdown === "string" ? node.data.markdown : "");
                      }
                    }}
                  />
                  <div class="row" style="justify-content:flex-end;gap:6px">
                    <button
                      type="button"
                      class="btn-ghost btn-xs"
                      onClick={(e) => {
                        e.stopPropagation();
                        setEditingNote(false);
                        setNoteDraft(typeof node.data?.markdown === "string" ? node.data.markdown : "");
                      }}
                    >
                      {t("Cancel")}
                    </button>
                    <button
                      type="button"
                      class="btn-primary btn-xs"
                      disabled={savingNote}
                      onClick={(e) => {
                        e.stopPropagation();
                        void commitNote();
                      }}
                    >
                      {savingNote ? t("Saving…") : t("Save")}
                    </button>
                  </div>
                </>
              ) : (
                <div
                  class="live-note-rendered"
                  onDblClick={(e) => {
                    e.stopPropagation();
                    setEditingNote(true);
                  }}
                >
                  {typeof node.data?.markdown === "string" && node.data.markdown.trim() ? (
                    <Markdown text={node.data.markdown} />
                  ) : (
                    <span class="live-note-placeholder">{t("Double-click to write Markdown…")}</span>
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
                revKey={node.rev}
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

          {node.kind === "table" && (
            <div class="canvas-card-body is-interactive live-table-body" onPointerDown={(e) => e.stopPropagation()}>
              <div class="live-table-scroll no-scrollbar">
                <table class="live-table">
                  <thead>
                    <tr>
                      {tableCols.map((col, ci) => (
                        <th key={ci}>
                          <input
                            type="text"
                            class="live-table-cell is-head"
                            value={col}
                            onInput={(e) => {
                              const next = [...tableCols];
                              next[ci] = e.currentTarget.value;
                              setTableCols(next);
                              setTableDirty(true);
                            }}
                            onBlur={() => {
                              if (tableDirty) void saveTable(tableCols, tableRows);
                            }}
                          />
                        </th>
                      ))}
                      {tableRows.length > 1 && <th class="live-table-del-head" />}
                    </tr>
                  </thead>
                  <tbody>
                    {tableRows.map((row, ri) => (
                      <tr key={ri}>
                        {tableCols.map((_, ci) => (
                          <td key={ci}>
                            <input
                              type="text"
                              class="live-table-cell"
                              value={row[ci] ?? ""}
                              onInput={(e) => {
                                const next = tableRows.map((r) => [...r]);
                                while (next[ri].length < tableCols.length) next[ri].push("");
                                next[ri][ci] = e.currentTarget.value;
                                setTableRows(next);
                                setTableDirty(true);
                              }}
                              onBlur={() => {
                                if (tableDirty) void saveTable(tableCols, tableRows);
                              }}
                            />
                          </td>
                        ))}
                        {tableRows.length > 1 && (
                          <td class="live-table-row-del">
                            <button
                              type="button"
                              title={t("Delete row")}
                              aria-label={t("Delete row")}
                              onClick={() => {
                                const nextRows = tableRows.filter((_, idx) => idx !== ri);
                                setTableRows(nextRows);
                                void saveTable(tableCols, nextRows);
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
                      const nextRows = [...tableRows, tableCols.map(() => "")];
                      setTableRows(nextRows);
                      void saveTable(tableCols, nextRows);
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
                      const nextCols = [...tableCols, `${colPrefix} ${tableCols.length + 1}`];
                      const nextRows = tableRows.map((r) => [...r, ""]);
                      setTableCols(nextCols);
                      setTableRows(nextRows);
                      void saveTable(nextCols, nextRows);
                    }}
                  >
                    <Icon n="plus" s={11} />
                    <span>{t("Col")}</span>
                  </button>
                </div>
                {tableDirty && (
                  <button
                    type="button"
                    class="btn-primary btn-xs"
                    onClick={() => void saveTable(tableCols, tableRows)}
                  >
                    {t("Save")}
                  </button>
                )}
              </div>
            </div>
          )}

          {node.kind === "attachment" && (
            <div class="canvas-card-body is-interactive">
              <AttachmentMediaBody node={node} onUploaded={onRefreshGraph} onToast={onToast} />
            </div>
          )}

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
                  {Object.entries(node.data || {})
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

          {/* Bottom-right resize grip */}
          <div
            class="canvas-resize-handle"
            title={t("Drag to resize")}
            onPointerDown={(e) => {
              e.stopPropagation();
              onStartResize(e);
            }}
          />

          {/* Bottom + Port: drag wire to connect or ask AI */}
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
        </>
      )}
    </div>
  );
}
