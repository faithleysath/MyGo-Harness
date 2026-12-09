import type { TargetedDragEvent } from "preact";
import { useCallback, useEffect, useRef, useState } from "preact/hooks";
import { apiFetch, copyText, errorMessage } from "./api.ts";
import { formatRelTimeLoc, useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import {
  NotionBlockFlow,
  childrenToFlowBlocks,
  flowBlocksToMarkdown,
  flowBlocksToSubBlocks,
  markdownToFlowBlocks,
  newFlowBlock,
  type FlowBlock,
} from "./NotionBlockFlow.tsx";
import type { BlockCommentView, BlockDetailResp, BlockView } from "./types.ts";
import { ModalDialog, Spinner, useImeGuard } from "./ui.tsx";

export interface DocWorkbenchProps {
  docId: string | null;
  refreshNonce: number;
  onReferenceBlock?: (block: BlockView) => void;
  onRefreshGraph: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
  onClose: () => void;
}

export function DocWorkbench({
  docId,
  refreshNonce,
  onReferenceBlock,
  onRefreshGraph,
  onToast,
  onClose,
}: DocWorkbenchProps) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const ime = useImeGuard();

  const [loading, setLoading] = useState(false);
  const [err, setErr] = useState("");
  const [block, setBlock] = useState<BlockView | null>(null);
  const [title, setTitle] = useState("");
  const [blocks, setBlocks] = useState<FlowBlock[]>([newFlowBlock("paragraph")]);
  const [mdDraft, setMdDraft] = useState("");
  const [editorTab, setEditorTab] = useState<"blocks" | "markdown">("blocks");
  const [dirty, setDirty] = useState(false);
  const [saving, setSaving] = useState(false);
  const [savedAt, setSavedAt] = useState<number | null>(null);

  // Comments side drawer
  const [commentsOpen, setCommentsOpen] = useState(false);
  const [comments, setComments] = useState<BlockCommentView[]>([]);
  const [commentDraft, setCommentDraft] = useState("");
  const [postingComment, setPostingComment] = useState(false);
  const [dropActive, setDropActive] = useState(false);

  const saveTimerRef = useRef<number | null>(null);
  const latestRef = useRef({ title, blocks, mdDraft, editorTab, dirty });
  latestRef.current = { title, blocks, mdDraft, editorTab, dirty };

  const loadDoc = useCallback(
    async (id: string, quiet = false) => {
      if (!quiet) {
        setLoading(true);
        setErr("");
      }
      try {
        const res = await apiFetch<BlockDetailResp>(`/blocks/${encodeURIComponent(id)}`);
        setBlock(res.block);
        setTitle(res.block.title || "");
        const hydrated =
          res.children && res.children.length > 0
            ? childrenToFlowBlocks(res.children)
            : markdownToFlowBlocks(res.markdown || "");
        setBlocks(hydrated);
        setMdDraft(res.markdown || flowBlocksToMarkdown(hydrated));
        setComments(res.comments || []);
        setDirty(false);
      } catch (e) {
        setErr(errorMessage(e));
      } finally {
        if (!quiet) setLoading(false);
      }
    },
    []
  );

  useEffect(() => {
    if (!docId) return;
    setEditorTab("blocks");
    setCommentsOpen(false);
    setSavedAt(null);
    void loadDoc(docId, false);
  }, [docId, loadDoc]);

  useEffect(() => {
    if (!docId || dirty || saving) return;
    if (refreshNonce > 0) {
      void loadDoc(docId, true);
    }
  }, [docId, refreshNonce, dirty, saving, loadDoc]);

  const flushSave = useCallback(async () => {
    if (!docId) return;
    if (saveTimerRef.current !== null) {
      window.clearTimeout(saveTimerRef.current);
      saveTimerRef.current = null;
    }
    const cur = latestRef.current;
    if (!cur.dirty) return;
    setSaving(true);
    try {
      const body =
        cur.editorTab === "markdown"
          ? { title: cur.title.trim() || (zh ? "未命名文档" : "Untitled Doc"), markdown: cur.mdDraft }
          : {
              title: cur.title.trim() || (zh ? "未命名文档" : "Untitled Doc"),
              children: flowBlocksToSubBlocks(cur.blocks),
            };
      const updated = await apiFetch<BlockView>(`/blocks/${encodeURIComponent(docId)}`, {
        method: "PATCH",
        body,
      });
      setBlock(updated);
      setDirty(false);
      setSavedAt(Date.now());
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setSaving(false);
    }
  }, [docId, zh, onRefreshGraph, onToast]);

  // Debounced auto-save when editing
  useEffect(() => {
    if (!docId || !dirty) return;
    if (saveTimerRef.current !== null) window.clearTimeout(saveTimerRef.current);
    saveTimerRef.current = window.setTimeout(() => {
      saveTimerRef.current = null;
      void flushSave();
    }, 800);
    return () => {
      if (saveTimerRef.current !== null) {
        window.clearTimeout(saveTimerRef.current);
        saveTimerRef.current = null;
      }
    };
  }, [docId, dirty, title, blocks, mdDraft, editorTab, flushSave]);

  // Cmd/Ctrl+S immediate save
  useEffect(() => {
    if (!docId) return;
    const onKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "s") {
        e.preventDefault();
        void flushSave();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [docId, flushSave]);

  const handleClose = async () => {
    if (latestRef.current.dirty) {
      await flushSave();
    }
    onClose();
  };

  const handleSwitchTab = (nextTab: "blocks" | "markdown") => {
    if (nextTab === editorTab) return;
    if (nextTab === "markdown") {
      setMdDraft(flowBlocksToMarkdown(blocks));
    } else {
      setBlocks(markdownToFlowBlocks(mdDraft));
    }
    setEditorTab(nextTab);
  };

  const handleDropFiles = async (e: TargetedDragEvent<HTMLDivElement>) => {
    if (!e.dataTransfer?.files?.length) return;
    e.preventDefault();
    setDropActive(false);
    const list = Array.from(e.dataTransfer.files).filter((f) => f && f.size > 0);
    if (!list.length) return;
    try {
      const added: FlowBlock[] = [];
      for (const file of list) {
        const mime = file.type || "application/octet-stream";
        const q = new URLSearchParams({
          filename: file.name || "upload.bin",
          save_tmp: "true",
        }).toString();
        const res = await apiFetch<{
          filename: string;
          content_hash: string;
          vfs_path?: string | null;
        }>(`/attachments?${q}`, {
          method: "POST",
          headers: { "Content-Type": mime },
          body: file,
        });
        const uri = res.vfs_path ? `vfs://${res.vfs_path}` : `blob://${res.content_hash}`;
        added.push(
          newFlowBlock("embed", {
            caption: res.filename || file.name,
            uri,
            vfs_path: res.vfs_path ?? null,
            blob_hash: res.content_hash ?? null,
          })
        );
      }
      if (added.length > 0) {
        const nextBlocks = [...blocks, ...added, newFlowBlock("paragraph")];
        setBlocks(nextBlocks);
        if (editorTab === "markdown") {
          setMdDraft(flowBlocksToMarkdown(nextBlocks));
        }
        setDirty(true);
      }
    } catch (ex) {
      onToast(errorMessage(ex), "danger");
    }
  };

  const handlePostComment = async () => {
    if (!docId || !commentDraft.trim() || postingComment) return;
    setPostingComment(true);
    try {
      const created = await apiFetch<BlockCommentView>(
        `/blocks/${encodeURIComponent(docId)}/comments`,
        {
          method: "POST",
          body: { body: commentDraft.trim(), author: "user" },
        }
      );
      setComments((prev) => [...prev, created]);
      setCommentDraft("");
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setPostingComment(false);
    }
  };

  const handleToggleCommentStatus = async (c: BlockCommentView) => {
    const nextStatus = c.status === "open" ? "resolved" : "open";
    try {
      const updated = await apiFetch<BlockCommentView>(
        `/blocks/comments/${encodeURIComponent(c.id)}`,
        { method: "PATCH", body: { status: nextStatus } }
      );
      setComments((prev) => prev.map((x) => (x.id === c.id ? updated : x)));
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const handleDeleteComment = async (cid: string) => {
    try {
      await apiFetch(`/blocks/comments/${encodeURIComponent(cid)}`, { method: "DELETE" });
      setComments((prev) => prev.filter((x) => x.id !== cid));
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const openCommentsCount = comments.filter((c) => c.status === "open").length;

  return (
    <ModalDialog
      open={Boolean(docId)}
      onClose={() => void handleClose()}
      ariaLabel={title || (zh ? "文档编辑器" : "Document Editor")}
      className="modal doc-wb-modal"
    >
      <div class="doc-wb-head">
        <div class="row gap-2 truncate" style="min-width:0">
          <Icon n="fileText" s={15} cls="muted" />
          <span class="modal-title truncate">{title || (zh ? "未命名文档" : "Untitled Doc")}</span>
          {saving ? (
            <span class="pill xs">
              <Spinner size={10} /> {zh ? "保存中" : "Saving"}
            </span>
          ) : dirty ? (
            <button
              type="button"
              class="btn-primary btn-xs"
              onClick={() => void flushSave()}
            >
              {zh ? "保存" : "Save"}
            </button>
          ) : savedAt ? (
            <span class="xs muted">{zh ? "已保存" : "Saved"}</span>
          ) : null}
        </div>

        <div class="row gap-1" style="flex-shrink:0">
          <div class="segmented" role="tablist" aria-label={zh ? "编辑模式" : "Editor Mode"}>
            <button
              type="button"
              role="tab"
              aria-selected={editorTab === "blocks"}
              class={`seg-btn ${editorTab === "blocks" ? "active" : ""}`}
              onClick={() => handleSwitchTab("blocks")}
            >
              {zh ? "块流" : "Blocks"}
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={editorTab === "markdown"}
              class={`seg-btn ${editorTab === "markdown" ? "active" : ""}`}
              onClick={() => handleSwitchTab("markdown")}
            >
              Markdown
            </button>
          </div>

          {block && onReferenceBlock && (
            <button
              type="button"
              class="btn-ghost btn-xs"
              title={zh ? "把这篇文档作为指针引用到当前对话" : "Reference this doc in chat"}
              onClick={async () => {
                if (latestRef.current.dirty) await flushSave();
                onReferenceBlock(block);
                onClose();
              }}
            >
              <Icon n="chat" s={12} />
              <span class="hide-mobile">{zh ? "引用到对话" : "Ask AI"}</span>
            </button>
          )}

          <button
            type="button"
            class={`btn-ghost btn-xs ${commentsOpen ? "is-active-toggle" : ""}`}
            onClick={() => setCommentsOpen((v) => !v)}
          >
            <Icon n="message" s={12} />
            <span>{zh ? "批注" : "Comments"}</span>
            {openCommentsCount > 0 && <span class="tab-count mono">{openCommentsCount}</span>}
          </button>

          <button
            type="button"
            class="btn-icon btn-xs"
            aria-label={t("Close")}
            onClick={() => void handleClose()}
          >
            <Icon n="x" s={15} />
          </button>
        </div>
      </div>

      <div class="doc-wb-layout">
        <div
          class={`doc-wb-stage no-scrollbar ${dropActive ? "is-drop" : ""}`}
          onDragOver={(e) => {
            if (e.dataTransfer?.types?.includes("Files")) {
              e.preventDefault();
              setDropActive(true);
            }
          }}
          onDragLeave={() => setDropActive(false)}
          onDrop={(e) => void handleDropFiles(e)}
        >
          {loading ? (
            <div class="doc-wb-center muted small" style="padding-top:48px">
              <Spinner size={14} /> {t("Loading…")}
            </div>
          ) : err ? (
            <div class="doc-wb-center">
              <div class="err-box">{err}</div>
            </div>
          ) : (
            <div class="doc-wb-page">
              <input
                type="text"
                class="doc-wb-title-input"
                value={title}
                placeholder={zh ? "输入文档标题…" : "Untitled Document"}
                onCompositionStart={ime.onCompositionStart}
                onCompositionEnd={ime.onCompositionEnd}
                onInput={(e) => {
                  setTitle(e.currentTarget.value);
                  setDirty(true);
                }}
              />

              {block && (
                <div class="doc-wb-meta-bar">
                  <button
                    type="button"
                    class="pill xs mono"
                    title={zh ? "复制 block:// 引用地址" : "Copy block:// URI"}
                    onClick={() => {
                      void copyText(`block://${block.id}`).then((ok) => {
                        if (ok) onToast(zh ? "已复制 block:// 引用" : "Copied block:// URI", "ok");
                      });
                    }}
                  >
                    {block.id}
                  </button>
                  <span class="xs muted">
                    {blocks.length} {zh ? "个块" : "blocks"}
                  </span>
                  {block.updated_at > 0 && (
                    <span class="xs muted">
                      {zh ? "更新于 " : "Updated "}
                      {formatRelTimeLoc(block.updated_at, locale)}
                    </span>
                  )}
                </div>
              )}

              {editorTab === "blocks" ? (
                <NotionBlockFlow
                  blocks={blocks}
                  mode="doc"
                  onChange={(next) => {
                    setBlocks(next);
                    setDirty(true);
                  }}
                  onToast={onToast}
                />
              ) : (
                <textarea
                  class="doc-wb-md-editor mono"
                  value={mdDraft}
                  spellcheck={false}
                  placeholder={zh ? "编写 Markdown，支持 ![说明](vfs:///...) 与 ![说明](block://blk_...)" : "Write Markdown…"}
                  onInput={(e) => {
                    setMdDraft(e.currentTarget.value);
                    setDirty(true);
                  }}
                />
              )}
            </div>
          )}
        </div>

        {commentsOpen && (
          <aside class="doc-wb-comments no-scrollbar" aria-label={zh ? "文档批注" : "Comments"}>
            <div class="doc-wb-comments-head">
              <strong>{zh ? "文档批注" : "Comments"}</strong>
              <span class="xs muted">{comments.length}</span>
            </div>
            <div class="doc-wb-comments-list">
              {comments.length === 0 ? (
                <div class="xs muted" style="padding:12px 0">
                  {zh ? "暂无批注。未解决的批注会在模型读取该文档时一并注入。" : "No comments yet. Open comments are included when AI reads this doc."}
                </div>
              ) : (
                comments.map((c) => (
                  <div key={c.id} class={`wb-comment-card ${c.status === "resolved" ? "is-resolved" : ""}`}>
                    <div class="wb-comment-top">
                      <span class="xs" style="font-weight:500">{c.author}</span>
                      <span class="xs muted">{formatRelTimeLoc(c.created_at, locale)}</span>
                    </div>
                    <div class="wb-comment-body">{c.body}</div>
                    <div class="row gap-1" style="margin-top:6px">
                      <button
                        type="button"
                        class="btn-ghost btn-xs"
                        onClick={() => void handleToggleCommentStatus(c)}
                      >
                        <Icon n="check" s={11} />
                        <span>{c.status === "open" ? (zh ? "标为已解决" : "Resolve") : (zh ? "重新打开" : "Reopen")}</span>
                      </button>
                      <button
                        type="button"
                        class="btn-icon btn-xs"
                        title={t("Delete")}
                        onClick={() => void handleDeleteComment(c.id)}
                      >
                        <Icon n="trash" s={11} />
                      </button>
                    </div>
                  </div>
                ))
              )}
            </div>
            <div class="doc-wb-comments-compose">
              <textarea
                rows={2}
                class="canvas-inline-textarea"
                value={commentDraft}
                placeholder={zh ? "添加批注（Enter 提交）…" : "Add a comment…"}
                onCompositionStart={ime.onCompositionStart}
                onCompositionEnd={ime.onCompositionEnd}
                onInput={(e) => setCommentDraft(e.currentTarget.value)}
                onKeyDown={(e) => {
                  if (e.key === "Enter" && !e.shiftKey && !ime.isImeEnter(e)) {
                    e.preventDefault();
                    void handlePostComment();
                  }
                }}
              />
              <button
                type="button"
                class="btn-primary btn-xs"
                disabled={postingComment || !commentDraft.trim()}
                onClick={() => void handlePostComment()}
              >
                {zh ? "发表批注" : "Comment"}
              </button>
            </div>
          </aside>
        )}
      </div>
    </ModalDialog>
  );
}
