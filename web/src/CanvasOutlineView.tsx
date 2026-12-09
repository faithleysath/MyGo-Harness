import type { Node as PMNode } from "prosemirror-model";
import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import { acquireBlockFileUrl, apiFetch, downloadAuthPath, errorMessage, formatBytesCompact, saveBlockToVfs } from "./api.ts";
import { ArtifactPreview } from "./ArtifactPreview.tsx";
import { formatRelTimeLoc, statusText, useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { Markdown } from "./markdown.tsx";
import { childrenToPmDoc, pmDocToSubBlocks, type SubBlockPayload } from "./pm/codec.ts";
import { NotionEditor, type NotionEditorHandle } from "./pm/NotionEditor.tsx";
import type {
  BlockDetailResp,
  BlockView,
  BranchInfo,
  CanvasTreeItem,
  GraphPointerEdgeView,
  PlacementView,
} from "./types.ts";
import { Spinner, useImeGuard } from "./ui.tsx";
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

/** Seamless inline-editable ProseMirror doc section inside the Canvas Outline Flow. */
function InlineDocSection({
  block,
  ptrCount,
  onOpenDoc,
  onReferenceBlock,
  onLocateOnBoard,
  onDeleteBlock,
  onRefreshGraph,
  onToast,
}: {
  block: BlockView;
  ptrCount: number;
  onOpenDoc: (id: string) => void;
  onReferenceBlock: (b: BlockView) => void;
  onLocateOnBoard: (id: string) => void;
  onDeleteBlock: (b: BlockView) => void;
  onRefreshGraph: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const ime = useImeGuard();
  const editorRef = useRef<NotionEditorHandle | null>(null);

  const [title, setTitle] = useState(block.title || "");
  const [pmDoc, setPmDoc] = useState<PMNode | null>(null);
  const [saving, setSaving] = useState(false);

  const editSeqRef = useRef(0);
  const savedSeqRef = useRef(0);
  const savingRef = useRef(false);
  const lastSyncedHashRef = useRef("");
  const timerRef = useRef<number | null>(null);
  const latestRef = useRef<{
    id: string;
    zh: boolean;
    title: string;
    subBlocks: SubBlockPayload[] | null;
  }>({
    id: block.id,
    zh,
    title: block.title || "",
    subBlocks: null,
  });
  latestRef.current.id = block.id;
  latestRef.current.zh = zh;

  useEffect(() => {
    if (editSeqRef.current === savedSeqRef.current && !savingRef.current) {
      latestRef.current.title = block.title || "";
      setTitle(block.title || "");
    }
  }, [block.title]);

  // Initial load on mount / block.id change
  useEffect(() => {
    let alive = true;
    editSeqRef.current = 0;
    savedSeqRef.current = 0;
    savingRef.current = false;
    lastSyncedHashRef.current = "";

    apiFetch<BlockDetailResp>(`/blocks/${encodeURIComponent(block.id)}`)
      .then((res) => {
        if (!alive) return;
        const doc = childrenToPmDoc(res.children || [], res.markdown || "");
        lastSyncedHashRef.current = res.block.content_hash;
        latestRef.current.title = res.block.title || "";
        latestRef.current.subBlocks = pmDocToSubBlocks(doc);
        setTitle(res.block.title || "");
        setPmDoc(doc);
      })
      .catch(() => {
        if (!alive) return;
        const fallbackMd = typeof block.props?.markdown === "string" ? block.props.markdown : "";
        const doc = childrenToPmDoc([], fallbackMd);
        latestRef.current.subBlocks = pmDocToSubBlocks(doc);
        setPmDoc(doc);
      });
    return () => {
      alive = false;
      if (timerRef.current !== null) {
        window.clearTimeout(timerRef.current);
        timerRef.current = null;
      }
      if (editSeqRef.current > savedSeqRef.current && latestRef.current.subBlocks) {
        void apiFetch(`/blocks/${encodeURIComponent(block.id)}`, {
          method: "PATCH",
          body: {
            title: latestRef.current.title.trim() || (latestRef.current.zh ? "未命名文档" : "Untitled Doc"),
            children: latestRef.current.subBlocks,
          },
        }).catch(() => {});
      }
    };
  }, [block.id]);

  // Sync external updates (e.g., AI edited this doc) — NEVER echoes our own save!
  useEffect(() => {
    if (!lastSyncedHashRef.current || block.content_hash === lastSyncedHashRef.current) return;
    if (savingRef.current || editSeqRef.current > savedSeqRef.current) return;
    let alive = true;
    apiFetch<BlockDetailResp>(`/blocks/${encodeURIComponent(block.id)}`)
      .then((res) => {
        if (!alive) return;
        if (savingRef.current || editSeqRef.current > savedSeqRef.current) return;
        if (res.block.content_hash === lastSyncedHashRef.current) return;
        lastSyncedHashRef.current = res.block.content_hash;
        const doc = childrenToPmDoc(res.children || [], res.markdown || "");
        latestRef.current.title = res.block.title || "";
        latestRef.current.subBlocks = pmDocToSubBlocks(doc);
        setTitle(res.block.title || "");
        editorRef.current?.setChildren(res.children || [], res.markdown || "");
      })
      .catch(() => {});
    return () => {
      alive = false;
    };
  }, [block.id, block.content_hash]);

  const scheduleSaveRef = useRef<() => void>(() => {});

  const flushSave = useCallback(async () => {
    if (timerRef.current !== null) {
      window.clearTimeout(timerRef.current);
      timerRef.current = null;
    }
    if (savingRef.current || editSeqRef.current <= savedSeqRef.current) return;

    const seqAtStart = editSeqRef.current;
    const subBlocks = editorRef.current
      ? editorRef.current.getSubBlocks()
      : latestRef.current.subBlocks ?? [];
    savingRef.current = true;
    setSaving(true);
    try {
      const updated = await apiFetch<BlockView>(`/blocks/${encodeURIComponent(block.id)}`, {
        method: "PATCH",
        body: {
          title: latestRef.current.title.trim() || (zh ? "未命名文档" : "Untitled Doc"),
          children: subBlocks,
        },
      });
      lastSyncedHashRef.current = updated.content_hash;
      savedSeqRef.current = seqAtStart;
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      savingRef.current = false;
      setSaving(false);
      if (editSeqRef.current > savedSeqRef.current) {
        scheduleSaveRef.current();
      }
    }
  }, [block.id, zh, onRefreshGraph, onToast]);

  const scheduleSave = useCallback(() => {
    editSeqRef.current += 1;
    if (timerRef.current !== null) window.clearTimeout(timerRef.current);
    timerRef.current = window.setTimeout(() => {
      timerRef.current = null;
      void flushSave();
    }, 900);
  }, [flushSave]);
  scheduleSaveRef.current = scheduleSave;

  return (
    <article id={`outline-blk-${block.id}`} class="outline-doc-flow">
      <header class="outline-doc-head">
        <span class="outline-doc-icon" aria-hidden="true">
          <Icon n="fileText" s={15} />
        </span>
        <input
          type="text"
          class="outline-doc-title-input"
          value={title}
          placeholder={zh ? "未命名文档" : "Untitled Doc"}
          onCompositionStart={ime.onCompositionStart}
          onCompositionEnd={ime.onCompositionEnd}
          onInput={(e) => {
            const next = e.currentTarget.value;
            latestRef.current.title = next;
            setTitle(next);
            scheduleSave();
          }}
          onBlur={() => void flushSave()}
          onKeyDown={(e) => {
            if (e.key === "Enter" && !ime.isImeEnter(e)) {
              e.preventDefault();
              editorRef.current?.focus();
            }
          }}
        />
        <div class="outline-doc-tools">
          {saving && <Spinner size={11} />}
          {block.open_comment_count > 0 && (
            <span class="pill pill-paused xs">
              <Icon n="message" s={10} /> {block.open_comment_count}
            </span>
          )}
          {ptrCount > 0 && (
            <span class="pill xs mono" title={zh ? "已被对话指针引用" : "Referenced in chats"}>
              <Icon n="link" s={10} /> {ptrCount}
            </span>
          )}
          <button
            type="button"
            class="doc-bar-btn is-compact"
            onClick={async () => {
              if (editSeqRef.current > savedSeqRef.current) await flushSave();
              onOpenDoc(block.id);
            }}
          >
            <Icon n="expand" s={11} />
            <span>{zh ? "整页" : "Full page"}</span>
          </button>
          <button
            type="button"
            class="doc-bar-btn is-compact"
            onClick={async () => {
              if (editSeqRef.current > savedSeqRef.current) await flushSave();
              onReferenceBlock(block);
            }}
          >
            <Icon n="chat" s={11} />
            <span>{zh ? "引用" : "Ask AI"}</span>
          </button>
          <button
            type="button"
            class="doc-bar-btn is-icon is-compact"
            title={zh ? "在画布定位" : "Locate on Board"}
            onClick={() => onLocateOnBoard(block.id)}
          >
            <Icon n="crosshair" s={12} />
          </button>
          <button
            type="button"
            class="doc-bar-btn is-icon is-compact is-danger"
            title={t("Delete")}
            onClick={() => onDeleteBlock(block)}
          >
            <Icon n="trash" s={12} />
          </button>
        </div>
      </header>

      <div class="outline-doc-editor">
        {pmDoc ? (
          <NotionEditor
            key={block.id}
            mode="doc"
            initialDoc={pmDoc}
            showGutter
            placeholder={zh ? "点击此处直接撰写，输入 / 插入块或图片…" : "Click to write, or type '/' for blocks…"}
            editorRef={editorRef}
            onChange={(nextDoc) => {
              latestRef.current.subBlocks = pmDocToSubBlocks(nextDoc);
              scheduleSave();
            }}
            onToast={onToast}
          />
        ) : (
          <div class="xs muted" style="padding:8px 0">
            {t("Loading…")}
          </div>
        )}
      </div>
    </article>
  );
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
          {parsed.rows.length > 20 ? (zh ? "（仅预览前 20 行）" : " (first 20 rows)") : ""}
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
              <button type="button" class="outline-create-btn is-primary" onClick={() => onCreateBlock("doc")}>
                <Icon n="plus" s={12} />
                <span>{zh ? "新建文档" : "New Doc"}</span>
              </button>
              <button type="button" class="outline-create-btn" onClick={() => onCreateBlock("csv")}>
                <Icon n="table" s={12} />
                <span>CSV</span>
              </button>
              <button type="button" class="outline-create-btn" onClick={() => onCreateBlock("tsv")}>
                <Icon n="table" s={12} />
                <span>TSV</span>
              </button>
              <button type="button" class="outline-create-btn" onClick={() => onCreateBlock("file")}>
                <Icon n="paperclip" s={12} />
                <span>{zh ? "文件" : "File"}</span>
              </button>
              <button type="button" class="outline-create-btn" onClick={() => onCreateBlock("artifact")}>
                <Icon n="spark" s={12} />
                <span>{zh ? "产物" : "Artifact"}</span>
              </button>
              <button type="button" class="outline-create-btn" onClick={() => onCreateBlock("canvas")}>
                <Icon n="network" s={12} />
                <span>{zh ? "子画布" : "Sub-Canvas"}</span>
              </button>
              <button type="button" class="outline-create-btn is-accent" onClick={onCreateBranch}>
                <Icon n="chat" s={12} />
                <span>{zh ? "新对话" : "New Chat"}</span>
              </button>
            </div>

            <div class="outline-filters" role="tablist">
              {(
                [
                  { id: "all", label: zh ? "全部" : "All", count: orderedBlocks.length + childCanvases.length + branches.length },
                  { id: "doc", label: zh ? "文档" : "Docs", count: orderedBlocks.filter((b) => b.kind === "doc").length },
                  { id: "file", label: zh ? "表格与文件" : "Files", count: orderedBlocks.filter((b) => b.kind === "file").length },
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

          {/* Notion-style Borderless Sub-Page Links */}
          {showSubCanvases && childCanvases.length > 0 && (
            <section class="outline-group">
              <div class="outline-page-links">
                {childCanvases.map((sub) => (
                  <button
                    key={sub.id}
                    type="button"
                    class="outline-page-link"
                    onClick={() => onEnterCanvas(sub.id)}
                  >
                    <Icon n="network" s={14} cls="muted" />
                    <span class="outline-page-link-title truncate">
                      {sub.title || (zh ? "未命名子画布" : "Untitled Canvas")}
                    </span>
                    <span class="xs muted mono">
                      {sub.branch_count} {zh ? "对话" : "chats"}
                    </span>
                    <Icon n="chevron" s={13} cls="muted" />
                  </button>
                ))}
              </div>
            </section>
          )}

          {/* Clean Borderless Notion Document Stream */}
          {visibleBlocks.length > 0 && (
            <section class="outline-stream">
              {visibleBlocks.map((blk) => {
                const ptrCnt = pointerCountByBlock.get(blk.id) || 0;
                if (blk.kind === "doc") {
                  return (
                    <InlineDocSection
                      key={blk.id}
                      block={blk}
                      ptrCount={ptrCnt}
                      onOpenDoc={onOpenDoc}
                      onReferenceBlock={onReferenceBlock}
                      onLocateOnBoard={onLocateOnBoard}
                      onDeleteBlock={onDeleteBlock}
                      onRefreshGraph={onRefreshGraph}
                      onToast={onToast}
                    />
                  );
                }

                const fileName = typeof blk.props?.filename === "string" ? blk.props.filename : blk.title;
                const fileMime = typeof blk.props?.mime_type === "string" ? blk.props.mime_type : "";
                const fileBytes = typeof blk.props?.byte_len === "number" ? blk.props.byte_len : null;
                const isTab = blk.kind === "file" && isTabularFile(fileName, fileMime);
                const vfsDir =
                  blk.vfs_path ||
                  (typeof blk.props?.vfs_dir === "string" ? blk.props.vfs_dir : `/artifacts/${blk.id}`);
                const artifactType =
                  typeof blk.props?.artifact_type === "string" ? blk.props.artifact_type : "html";
                const entryFile =
                  (typeof blk.props?.entry === "string" && blk.props.entry) ||
                  (typeof blk.props?.entry_file === "string" && blk.props.entry_file) ||
                  "index.html";

                return (
                  <article key={blk.id} id={`outline-blk-${blk.id}`} class="outline-doc-flow">
                    <header class="outline-doc-head">
                      <div class="row gap-2 truncate" style="min-width:0">
                        <Icon
                          n={
                            blk.kind === "artifact"
                              ? "spark"
                              : blk.kind === "file"
                                ? isTab
                                  ? "table"
                                  : "paperclip"
                                : "box"
                          }
                          s={15}
                          cls="muted"
                        />
                        <h3 class="outline-section-h truncate">
                          {blk.title || (zh ? "未命名块" : "Untitled Block")}
                        </h3>
                        {ptrCnt > 0 && (
                          <span class="pill xs mono">
                            <Icon n="link" s={10} /> {ptrCnt}
                          </span>
                        )}
                      </div>
                      <div class="outline-doc-tools">
                        {blk.kind === "file" && blk.blob_hash && !blk.vfs_path && (
                          <button
                            type="button"
                            class="doc-bar-btn is-compact"
                            title={zh ? "保存到 VFS（自动集群同步）" : "Save to VFS (cluster-synced)"}
                            onClick={async () => {
                              const cleanName = (fileName || blk.title || `file-${blk.id.slice(-6)}`).replace(/[/\\]/g, "_");
                              const dest = `/files/${cleanName}`;
                              try {
                                await saveBlockToVfs(blk.id, dest);
                                onRefreshGraph();
                                onToast(zh ? `已保存到 VFS: ${dest}` : `Saved to VFS: ${dest}`, "ok");
                              } catch (err) {
                                onToast(errorMessage(err), "danger");
                              }
                            }}
                          >
                            <Icon n="folderPlus" s={11} />
                            <span>{zh ? "存到 VFS" : "Save to VFS"}</span>
                          </button>
                        )}
                        {blk.kind === "artifact" && (
                          <button
                            type="button"
                            class="doc-bar-btn is-compact"
                            onClick={() => onOpenWorkbench(blk.id)}
                          >
                            <Icon n="expand" s={11} />
                            <span>{t("Open Workbench")}</span>
                          </button>
                        )}
                        <button
                          type="button"
                          class="doc-bar-btn is-compact"
                          onClick={() => onReferenceBlock(blk)}
                        >
                          <Icon n="chat" s={11} />
                          <span>{zh ? "引用" : "Ask AI"}</span>
                        </button>
                        <button
                          type="button"
                          class="doc-bar-btn is-icon is-compact"
                          title={zh ? "在画布定位" : "Locate on Board"}
                          onClick={() => onLocateOnBoard(blk.id)}
                        >
                          <Icon n="crosshair" s={12} />
                        </button>
                        <button
                          type="button"
                          class="doc-bar-btn is-icon is-compact is-danger"
                          title={t("Delete")}
                          onClick={() => onDeleteBlock(blk)}
                        >
                          <Icon n="trash" s={12} />
                        </button>
                      </div>
                    </header>

                    <div class="outline-item-body">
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
                            {zh ? "空文件块" : "Empty file block"}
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
            <section class="outline-group" style="padding-top:12px;border-top:var(--hairline) solid var(--border)">
              <h2 class="outline-group-heading">{zh ? "画布对话" : "Conversations"}</h2>
              <div class="outline-page-links">
                {branches.map((br) => (
                  <button
                    key={br.id}
                    type="button"
                    class="outline-page-link"
                    onClick={() => onOpenBranchChat(br.id)}
                  >
                    <span
                      class={`status-dot ${br.status === "running" || br.status === "pausing" ? "dot-running" : br.status === "paused" ? "dot-paused" : "dot-idle"}`}
                    />
                    <span class="outline-page-link-title truncate">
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
