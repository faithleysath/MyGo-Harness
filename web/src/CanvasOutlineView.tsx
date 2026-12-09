import { useEffect, useMemo, useState } from "preact/hooks";
import { acquireBlockFileUrl, apiFetch, downloadAuthPath, errorMessage, formatBytesCompact } from "./api.ts";
import { ArtifactPreview } from "./ArtifactPreview.tsx";
import { formatRelTimeLoc, statusText, useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { Markdown } from "./markdown.tsx";
import type {
  BlockView,
  BranchInfo,
  CanvasTreeItem,
  GraphPointerEdgeView,
  PlacementView,
} from "./types.ts";
import { useImeGuard } from "./ui.tsx";
import { isTabularFile, parseCsv, tabularFormatMeta } from "./vfsUtils.ts";

export interface CanvasOutlineViewProps {
  canvas: CanvasTreeItem | null;
  childCanvases: CanvasTreeItem[];
  blocks: BlockView[];
  placements: PlacementView[];
  branches: BranchInfo[];
  pointers: GraphPointerEdgeView[];
  theme: "light" | "dark";
  onEnterCanvas: (canvasId: string) => void;
  onOpenDoc: (docId: string) => void;
  onOpenWorkbench: (artifactId: string) => void;
  onOpenBranchChat: (branchId: string) => void;
  onLocateOnBoard: (blockId: string) => void;
  onReferenceBlock: (block: BlockView) => void;
  onCreateBlock: (kind: "doc" | "artifact" | "csv" | "tsv" | "file" | "canvas") => void;
  onCreateBranch: () => void;
  onDeleteBlock: (block: BlockView) => void;
  onRefreshGraph: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}

function InlineTabularSection({
  block,
  onLocate,
}: {
  block: BlockView;
  onLocate: () => void;
}) {
  const { locale } = useI18n();
  const zh = locale === "zh";
  const fileName = typeof block.props?.filename === "string" ? block.props.filename : block.title;
  const fileMime = typeof block.props?.mime_type === "string" ? block.props.mime_type : "";
  const fmt = tabularFormatMeta(fileName, fileMime);
  const [text, setText] = useState<string | null>(null);

  useEffect(() => {
    if (!block.blob_hash && !block.vfs_path) return;
    let alive = true;
    let releaseFn: (() => void) | null = null;
    acquireBlockFileUrl(block.id, block.content_hash)
      .then(async ({ url, release }) => {
        if (!alive) {
          release();
          return;
        }
        releaseFn = release;
        const raw = await fetch(url).then((r) => r.text());
        if (alive) setText(raw);
      })
      .catch(() => {});
    return () => {
      alive = false;
      releaseFn?.();
    };
  }, [block.id, block.content_hash, block.blob_hash, block.vfs_path]);

  const parsed = useMemo(() => (text !== null ? parseCsv(text, fmt.delimiter) : null), [text, fmt.delimiter]);

  if (!parsed) {
    return (
      <div class="xs muted" style="padding:8px 0">
        {zh ? "加载表格预览中…" : "Loading table preview…"}
      </div>
    );
  }
  const visibleRows = parsed.rows.slice(0, 20);
  return (
    <div>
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
            {visibleRows.map((row, ri) => (
              <tr key={ri}>
                {parsed.headers.map((_, ci) => (
                  <td key={ci}>{row[ci] ?? ""}</td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div class="row justify-between" style="margin-top:6px">
        <span class="xs muted mono">
          {fmt.label} {parsed.headers.length} × {parsed.rows.length}
          {parsed.rows.length > 20 ? (zh ? `（仅预览前 20 行）` : " (first 20 rows)") : ""}
        </span>
        <div class="row gap-1">
          <button
            type="button"
            class="btn-ghost btn-xs"
            onClick={() =>
              void downloadAuthPath(
                `/blocks/${encodeURIComponent(block.id)}/file`,
                fileName || `table.${fmt.label.toLowerCase()}`
              )
            }
          >
            <Icon n="download" s={11} />
            <span>{zh ? "下载" : "Download"}</span>
          </button>
          <button type="button" class="btn-ghost btn-xs" onClick={onLocate}>
            <Icon n="pencil" s={11} />
            <span>{zh ? "在画布编辑表格" : "Edit on Board"}</span>
          </button>
        </div>
      </div>
    </div>
  );
}

type OutlineFilter = "all" | "doc" | "file" | "artifact" | "canvas" | "branches";

export function CanvasOutlineView({
  canvas,
  childCanvases,
  blocks,
  placements,
  branches,
  pointers,
  theme,
  onEnterCanvas,
  onOpenDoc,
  onOpenWorkbench,
  onOpenBranchChat,
  onLocateOnBoard,
  onReferenceBlock,
  onCreateBlock,
  onCreateBranch,
  onDeleteBlock,
  onRefreshGraph,
  onToast,
}: CanvasOutlineViewProps) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const ime = useImeGuard();

  const [filter, setFilter] = useState<OutlineFilter>("all");
  const [titleDraft, setTitleDraft] = useState(canvas?.title || "");

  useEffect(() => {
    setTitleDraft(canvas?.title || "");
  }, [canvas?.id, canvas?.title]);

  const placementByTarget = useMemo(() => {
    const m = new Map<string, PlacementView>();
    for (const p of placements) {
      if (p.target_kind === "block") m.set(p.target_id, p);
    }
    return m;
  }, [placements]);

  // Reading order: band by 120px vertical rows, then left-to-right, then created_at
  const orderedBlocks = useMemo(() => {
    const list = blocks.filter((b) => b.kind !== "canvas");
    return [...list].sort((a, b) => {
      const pa = placementByTarget.get(a.id);
      const pb = placementByTarget.get(b.id);
      if (pa && pb) {
        const rowA = Math.round(pa.y / 120);
        const rowB = Math.round(pb.y / 120);
        if (rowA !== rowB) return rowA - rowB;
        if (pa.x !== pb.x) return pa.x - pb.x;
      } else if (pa) {
        return -1;
      } else if (pb) {
        return 1;
      }
      return (a.created_at || 0) - (b.created_at || 0);
    });
  }, [blocks, placementByTarget]);

  const pointerCountByBlock = useMemo(() => {
    const m = new Map<string, number>();
    for (const p of pointers) {
      m.set(p.from_block_id, (m.get(p.from_block_id) || 0) + 1);
    }
    return m;
  }, [pointers]);

  const visibleBlocks = useMemo(() => {
    if (filter === "all") return orderedBlocks;
    if (filter === "doc") return orderedBlocks.filter((b) => b.kind === "doc");
    if (filter === "file") return orderedBlocks.filter((b) => b.kind === "file");
    if (filter === "artifact") return orderedBlocks.filter((b) => b.kind === "artifact");
    return [];
  }, [orderedBlocks, filter]);

  const showSubCanvases = filter === "all" || filter === "canvas";
  const showBranches = filter === "all" || filter === "branches";

  const commitCanvasTitle = async () => {
    if (!canvas) return;
    const next = titleDraft.trim();
    if (!next || next === canvas.title) {
      setTitleDraft(canvas.title || "");
      return;
    }
    try {
      await apiFetch(`/blocks/${encodeURIComponent(canvas.id)}`, {
        method: "PATCH",
        body: { title: next },
      });
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  return (
    <div class="outline-shell">
      <div class="outline-scroll no-scrollbar">
        <div class="outline-page">
          {/* Canvas Page Header */}
          <div class="outline-header">
            <input
              type="text"
              class="outline-title-input"
              value={titleDraft}
              placeholder={zh ? "未命名画布" : "Untitled Canvas"}
              onCompositionStart={ime.onCompositionStart}
              onCompositionEnd={ime.onCompositionEnd}
              onInput={(e) => setTitleDraft(e.currentTarget.value)}
              onBlur={() => void commitCanvasTitle()}
              onKeyDown={(e) => {
                if (e.key === "Enter" && !ime.isImeEnter(e)) e.currentTarget.blur();
              }}
            />

            <div class="outline-create-bar">
              <button type="button" class="btn-ghost btn-xs" onClick={() => onCreateBlock("doc")}>
                <Icon n="fileText" s={12} />
                <span>{zh ? "+ 文档" : "+ Doc"}</span>
              </button>
              <button type="button" class="btn-ghost btn-xs" onClick={() => onCreateBlock("csv")}>
                <Icon n="table" s={12} />
                <span>+ CSV</span>
              </button>
              <button type="button" class="btn-ghost btn-xs" onClick={() => onCreateBlock("tsv")}>
                <Icon n="table" s={12} />
                <span>+ TSV</span>
              </button>
              <button type="button" class="btn-ghost btn-xs" onClick={() => onCreateBlock("file")}>
                <Icon n="paperclip" s={12} />
                <span>{zh ? "+ 文件" : "+ File"}</span>
              </button>
              <button type="button" class="btn-ghost btn-xs" onClick={() => onCreateBlock("artifact")}>
                <Icon n="spark" s={12} />
                <span>{zh ? "+ 产物" : "+ Artifact"}</span>
              </button>
              <button type="button" class="btn-ghost btn-xs" onClick={() => onCreateBlock("canvas")}>
                <Icon n="network" s={12} />
                <span>{zh ? "+ 子画布" : "+ Sub-Canvas"}</span>
              </button>
              <button type="button" class="btn-primary btn-xs" onClick={onCreateBranch}>
                <Icon n="chat" s={12} />
                <span>{zh ? "+ 新对话" : "+ Chat"}</span>
              </button>
            </div>

            <div class="outline-filters" role="tablist">
              {(
                [
                  { id: "all", label: zh ? "全部" : "All", count: orderedBlocks.length + childCanvases.length + branches.length },
                  { id: "doc", label: zh ? "文档" : "Docs", count: orderedBlocks.filter((b) => b.kind === "doc").length },
                  { id: "file", label: zh ? "表格与文件" : "Files & Tables", count: orderedBlocks.filter((b) => b.kind === "file").length },
                  { id: "artifact", label: zh ? "产物" : "Artifacts", count: orderedBlocks.filter((b) => b.kind === "artifact").length },
                  { id: "canvas", label: zh ? "子画布" : "Sub-Canvases", count: childCanvases.length },
                  { id: "branches", label: zh ? "对话" : "Chats", count: branches.length },
                ] as Array<{ id: OutlineFilter; label: string; count: number }>
              ).map((tab) => (
                <button
                  key={tab.id}
                  type="button"
                  role="tab"
                  aria-selected={filter === tab.id}
                  class={`outline-filter-btn ${filter === tab.id ? "active" : ""}`}
                  onClick={() => setFilter(tab.id)}
                >
                  <span>{tab.label}</span>
                  <span class="tab-count mono">{tab.count}</span>
                </button>
              ))}
            </div>
          </div>

          {/* Nested Sub-Canvases (like Notion sub-pages) */}
          {showSubCanvases && childCanvases.length > 0 && (
            <section class="outline-group">
              <h2 class="outline-group-heading">{zh ? "子画布页面" : "Sub-Canvases"}</h2>
              <div class="outline-subpages">
                {childCanvases.map((sub) => (
                  <button
                    key={sub.id}
                    type="button"
                    class="outline-subpage-row"
                    onClick={() => onEnterCanvas(sub.id)}
                  >
                    <Icon n="network" s={14} cls="muted" />
                    <span class="outline-subpage-title truncate">
                      {sub.title || (zh ? "未命名子画布" : "Untitled Canvas")}
                    </span>
                    <span class="xs muted mono">
                      {sub.branch_count} {zh ? "对话" : "chats"}
                    </span>
                    {sub.child_canvas_count > 0 && (
                      <span class="xs muted mono">
                        {sub.child_canvas_count} {zh ? "子页" : "sub"}
                      </span>
                    )}
                    <Icon n="chevron" s={13} cls="muted" />
                  </button>
                ))}
              </div>
            </section>
          )}

          {/* Ordered Block Flow Sections */}
          {visibleBlocks.length > 0 && (
            <section class="outline-group">
              {visibleBlocks.map((blk) => {
                const fileName = typeof blk.props?.filename === "string" ? blk.props.filename : blk.title;
                const fileMime = typeof blk.props?.mime_type === "string" ? blk.props.mime_type : "";
                const fileBytes = typeof blk.props?.byte_len === "number" ? blk.props.byte_len : null;
                const isTab = blk.kind === "file" && isTabularFile(fileName, fileMime);
                const docMd = typeof blk.props?.markdown === "string" ? blk.props.markdown : "";
                const ptrCnt = pointerCountByBlock.get(blk.id) || 0;
                const vfsDir =
                  blk.vfs_path ||
                  (typeof blk.props?.vfs_dir === "string" ? blk.props.vfs_dir : `/artifacts/${blk.id}`);
                const artifactType =
                  typeof blk.props?.artifact_type === "string" ? blk.props.artifact_type : "html";
                const entryFile =
                  typeof blk.props?.entry_file === "string" ? blk.props.entry_file : "index.html";

                return (
                  <article key={blk.id} id={`outline-blk-${blk.id}`} class="outline-block-section">
                    <header class="outline-block-head">
                      <div class="row gap-2 truncate" style="min-width:0">
                        <Icon
                          n={
                            blk.kind === "doc"
                              ? "fileText"
                              : blk.kind === "artifact"
                                ? "spark"
                                : blk.kind === "file"
                                  ? isTab
                                    ? "table"
                                    : "paperclip"
                                  : "box"
                          }
                          s={14}
                          cls="muted"
                        />
                        <h3 class="outline-block-title truncate">
                          {blk.title || (zh ? "未命名块" : "Untitled Block")}
                        </h3>
                        {blk.open_comment_count > 0 && (
                          <span class="pill pill-paused xs">
                            <Icon n="message" s={10} /> {blk.open_comment_count}
                          </span>
                        )}
                        {ptrCnt > 0 && (
                          <span class="pill xs mono" title={zh ? "已被对话指针引用次数" : "Referenced by conversation pointers"}>
                            <Icon n="link" s={10} /> {ptrCnt}
                          </span>
                        )}
                      </div>

                      <div class="outline-block-actions">
                        {blk.kind === "doc" && (
                          <button
                            type="button"
                            class="btn-primary btn-xs"
                            onClick={() => onOpenDoc(blk.id)}
                          >
                            <Icon n="expand" s={11} />
                            <span>{zh ? "全页编辑" : "Edit Page"}</span>
                          </button>
                        )}
                        {blk.kind === "artifact" && (
                          <button
                            type="button"
                            class="btn-primary btn-xs"
                            onClick={() => onOpenWorkbench(blk.id)}
                          >
                            <Icon n="expand" s={11} />
                            <span>{t("Open Workbench")}</span>
                          </button>
                        )}
                        <button
                          type="button"
                          class="btn-ghost btn-xs"
                          onClick={() => onReferenceBlock(blk)}
                        >
                          <Icon n="chat" s={11} />
                          <span>{zh ? "引用" : "Ask AI"}</span>
                        </button>
                        <button
                          type="button"
                          class="btn-icon btn-xs"
                          title={zh ? "在画布视图定位" : "Locate on spatial board"}
                          onClick={() => onLocateOnBoard(blk.id)}
                        >
                          <Icon n="crosshair" s={12} />
                        </button>
                        <button
                          type="button"
                          class="btn-icon btn-xs"
                          title={t("Delete")}
                          onClick={() => onDeleteBlock(blk)}
                        >
                          <Icon n="trash" s={12} />
                        </button>
                      </div>
                    </header>

                    <div class="outline-block-body">
                      {blk.kind === "doc" && (
                        docMd.trim() ? (
                          <Markdown text={docMd} />
                        ) : (
                          <button
                            type="button"
                            class="outline-empty-doc-btn"
                            onClick={() => onOpenDoc(blk.id)}
                          >
                            {zh ? "空文档，点击打开全页块流编辑器开始撰写…" : "Empty doc — click to open the block editor…"}
                          </button>
                        )
                      )}

                      {blk.kind === "file" &&
                        (isTab ? (
                          <InlineTabularSection
                            block={blk}
                            onLocate={() => onLocateOnBoard(blk.id)}
                          />
                        ) : blk.blob_hash || blk.vfs_path ? (
                          <Markdown text={`![${(fileName || blk.title).replace(/[\[\]]/g, "")}](block://${blk.id})`} />
                        ) : (
                          <div class="xs muted">
                            {zh ? "空文件块，切换回画布可拖入文件上传。" : "Empty file block — switch to Board to upload a file."}
                            {fileBytes != null ? ` (${formatBytesCompact(fileBytes)})` : ""}
                          </div>
                        ))}

                      {blk.kind === "artifact" && (
                        <div class="outline-artifact-box" onClick={() => onOpenWorkbench(blk.id)}>
                          <ArtifactPreview
                            artifactType={artifactType}
                            vfsDir={vfsDir}
                            entryFile={entryFile}
                            theme={theme}
                            compact
                            revKey={blk.content_hash}
                          />
                        </div>
                      )}

                      {blk.kind.startsWith("ext:") && (
                        <div class="live-plugin-body">
                          {Object.entries(blk.props || {})
                            .filter(([, v]) => v != null && v !== "" && typeof v !== "object")
                            .slice(0, 8)
                            .map(([k, v]) => (
                              <div key={k} class="live-plugin-kv">
                                <span class="muted xs">{k}</span>
                                <span class="xs truncate">{String(v)}</span>
                              </div>
                            ))}
                        </div>
                      )}
                    </div>
                  </article>
                );
              })}
            </section>
          )}

          {/* Conversations on This Canvas */}
          {showBranches && branches.length > 0 && (
            <section class="outline-group">
              <h2 class="outline-group-heading">{zh ? "画布内的对话线程" : "Conversations"}</h2>
              <div class="outline-subpages">
                {branches.map((br) => (
                  <button
                    key={br.id}
                    type="button"
                    class="outline-subpage-row"
                    onClick={() => onOpenBranchChat(br.id)}
                  >
                    <span
                      class={`status-dot ${br.status === "running" || br.status === "pausing" ? "dot-running" : br.status === "paused" ? "dot-paused" : "dot-idle"}`}
                    />
                    <span class="outline-subpage-title truncate">
                      {br.title || t("Untitled branch")}
                    </span>
                    <span class="xs muted">{statusText(br.status, locale)}</span>
                    <span class="xs muted mono">{formatRelTimeLoc(br.updated_at, locale)}</span>
                    <Icon n="chevron" s={13} cls="muted" />
                  </button>
                ))}
              </div>
            </section>
          )}

          {visibleBlocks.length === 0 &&
            (!showSubCanvases || childCanvases.length === 0) &&
            (!showBranches || branches.length === 0) && (
              <div class="outline-empty">
                <Icon n="bookOpen" s={22} cls="muted" />
                <div class="small" style="font-weight:500">
                  {zh ? "当前画布暂无内容" : "This canvas is empty"}
                </div>
                <div class="row gap-2">
                  <button type="button" class="btn-primary btn-xs" onClick={() => onCreateBlock("doc")}>
                    <Icon n="plus" s={12} />
                    <span>{zh ? "新建文档" : "New Doc"}</span>
                  </button>
                  <button type="button" class="btn-ghost btn-xs" onClick={onCreateBranch}>
                    <Icon n="chat" s={12} />
                    <span>{zh ? "发起对话" : "Start Chat"}</span>
                  </button>
                </div>
              </div>
            )}
        </div>
      </div>

      {/* Sticky Document Table of Contents on Wide Screens */}
      {orderedBlocks.length > 1 && (
        <aside class="outline-toc no-scrollbar" aria-label={zh ? "目录大纲" : "Table of Contents"}>
          <div class="outline-toc-title">{zh ? "大纲" : "Outline"}</div>
          {orderedBlocks.map((b) => (
            <a key={b.id} href={`#outline-blk-${b.id}`} class="outline-toc-link truncate">
              {b.title || b.kind}
            </a>
          ))}
        </aside>
      )}
    </div>
  );
}
