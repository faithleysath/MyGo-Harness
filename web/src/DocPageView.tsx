import type { Node as PMNode } from "prosemirror-model";
import { useCallback, useEffect, useRef, useState } from "preact/hooks";
import { apiFetch, copyText, errorMessage } from "./api.ts";
import { formatRelTimeLoc, useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { childrenToPmDoc, pmDocToMarkdown, pmDocToSubBlocks } from "./pm/codec.ts";
import { NotionEditor, type NotionEditorHandle } from "./pm/NotionEditor.tsx";
import type { BlockCommentView, BlockDetailResp, BlockView } from "./types.ts";
import { Spinner, useImeGuard } from "./ui.tsx";

export interface DocPageViewProps {
  docId: string;
  refreshNonce: number;
  onBackToCanvas: () => void;
  onReferenceBlock: (block: BlockView) => void;
  onRefreshGraph: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}

export function DocPageView({
  docId,
  refreshNonce,
  onBackToCanvas,
  onReferenceBlock,
  onRefreshGraph,
  onToast,
}: DocPageViewProps) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const ime = useImeGuard();

  const editorRef = useRef<NotionEditorHandle | null>(null);
  const [loading, setLoading] = useState(true);
  const [err, setErr] = useState("");
  const [block, setBlock] = useState<BlockView | null>(null);
  const [initialPmDoc, setInitialPmDoc] = useState<PMNode | null>(null);
  const [docInstanceKey, setDocInstanceKey] = useState("");
  const [title, setTitle] = useState("");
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

  const saveTimerRef = useRef<number | null>(null);
  const latestRef = useRef({ title, mdDraft, editorTab, dirty });
  latestRef.current = { title, mdDraft, editorTab, dirty };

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
        const pmDoc = childrenToPmDoc(res.children || [], res.markdown || "");
        setInitialPmDoc(pmDoc);
        setMdDraft(res.markdown || pmDocToMarkdown(pmDoc));
        setComments(res.comments || []);
        setDirty(false);
        if (!quiet) {
          setDocInstanceKey(`${id}:${Date.now()}`);
        } else {
          editorRef.current?.setChildren(res.children || [], res.markdown || "");
        }
      } catch (e) {
        setErr(errorMessage(e));
      } finally {
        if (!quiet) setLoading(false);
      }
    },
    []
  );

  useEffect(() => {
    setEditorTab("blocks");
    setSavedAt(null);
    void loadDoc(docId, false);
  }, [docId, loadDoc]);

  useEffect(() => {
    if (dirty || saving || refreshNonce <= 0) return;
    void loadDoc(docId, true);
  }, [docId, refreshNonce, dirty, saving, loadDoc]);

  const flushSave = useCallback(async () => {
    if (saveTimerRef.current !== null) {
      window.clearTimeout(saveTimerRef.current);
      saveTimerRef.current = null;
    }
    const cur = latestRef.current;
    if (!cur.dirty) return;
    setSaving(true);
    try {
      const safeTitle = cur.title.trim() || (zh ? "未命名文档" : "Untitled Doc");
      const body =
        cur.editorTab === "markdown"
          ? { title: safeTitle, markdown: cur.mdDraft }
          : {
              title: safeTitle,
              children: editorRef.current
                ? editorRef.current.getSubBlocks()
                : pmDocToSubBlocks(initialPmDoc || childrenToPmDoc([], cur.mdDraft)),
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
  }, [docId, zh, initialPmDoc, onRefreshGraph, onToast]);

  // Debounced auto-save
  useEffect(() => {
    if (!dirty) return;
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
  }, [dirty, title, mdDraft, editorTab, flushSave]);

  // Cmd/Ctrl+S instant save
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "s") {
        e.preventDefault();
        void flushSave();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [flushSave]);

  const handleSwitchTab = (next: "blocks" | "markdown") => {
    if (next === editorTab) return;
    if (next === "markdown") {
      if (editorRef.current) setMdDraft(editorRef.current.getMarkdown());
    } else {
      editorRef.current?.setMarkdown(mdDraft);
    }
    setEditorTab(next);
  };

  const handlePostComment = async () => {
    if (!commentDraft.trim() || postingComment) return;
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
    <div class="doc-page-shell">
      <div class="doc-page-toolbar">
        <div class="row gap-2 truncate" style="min-width:0">
          <button
            type="button"
            class="btn-ghost btn-xs"
            onClick={async () => {
              if (latestRef.current.dirty) await flushSave();
              onBackToCanvas();
            }}
          >
            <Icon n="arrowLeft" s={12} />
            <span>{zh ? "返回画布" : "Back to Canvas"}</span>
          </button>
          <span class="meta-div" aria-hidden="true" />
          <span class="small truncate" style="font-weight:500">
            {title || (zh ? "未命名文档" : "Untitled Doc")}
          </span>
          {saving ? (
            <span class="xs muted row gap-1">
              <Spinner size={10} /> {zh ? "保存中" : "Saving"}
            </span>
          ) : dirty ? (
            <button type="button" class="btn-primary btn-xs" onClick={() => void flushSave()}>
              {zh ? "保存" : "Save"}
            </button>
          ) : savedAt ? (
            <span class="xs muted">{zh ? "已自动保存" : "Saved"}</span>
          ) : null}
        </div>

        <div class="row gap-1" style="flex-shrink:0">
          <div class="segmented" role="tablist" aria-label={zh ? "编辑视图" : "Editor view"}>
            <button
              type="button"
              role="tab"
              aria-selected={editorTab === "blocks"}
              class={`seg-btn ${editorTab === "blocks" ? "active" : ""}`}
              onClick={() => handleSwitchTab("blocks")}
            >
              {zh ? "所见即所得" : "Rich"}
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

          {block && (
            <button
              type="button"
              class="btn-ghost btn-xs"
              title={zh ? "把这篇文档作为指针引用到当前对话" : "Reference this doc in chat"}
              onClick={async () => {
                if (latestRef.current.dirty) await flushSave();
                onReferenceBlock(block);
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
            <span class="hide-mobile">{zh ? "批注" : "Comments"}</span>
            {openCommentsCount > 0 && <span class="tab-count mono">{openCommentsCount}</span>}
          </button>
        </div>
      </div>

      <div class="doc-wb-layout">
        <div class="doc-wb-stage no-scrollbar">
          {loading ? (
            <div class="doc-wb-center muted small" style="padding-top:64px">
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
                placeholder={zh ? "无标题" : "Untitled"}
                onCompositionStart={ime.onCompositionStart}
                onCompositionEnd={ime.onCompositionEnd}
                onInput={(e) => {
                  setTitle(e.currentTarget.value);
                  setDirty(true);
                }}
                onKeyDown={(e) => {
                  if (e.key === "Enter" && !ime.isImeEnter(e)) {
                    e.preventDefault();
                    editorRef.current?.focus();
                  }
                }}
              />

              {block && (
                <div class="doc-wb-meta-bar">
                  <button
                    type="button"
                    class="pill xs mono"
                    title={zh ? "复制 block:// 引用" : "Copy block:// URI"}
                    onClick={() => {
                      void copyText(`block://${block.id}`).then((ok) => {
                        if (ok) onToast(zh ? "已复制 block:// 引用" : "Copied block:// URI", "ok");
                      });
                    }}
                  >
                    {block.id}
                  </button>
                  {block.updated_at > 0 && (
                    <span class="xs muted">
                      {zh ? "编辑于 " : "Edited "}
                      {formatRelTimeLoc(block.updated_at, locale)}
                    </span>
                  )}
                </div>
              )}

              {editorTab === "blocks" ? (
                <NotionEditor
                  key={docInstanceKey}
                  mode="doc"
                  initialDoc={initialPmDoc ?? undefined}
                  showGutter
                  placeholder={
                    zh
                      ? "输入内容，或输入 / 插入标题、待办、代码、图片与文件…"
                      : "Start writing, or type '/' for commands & embeds…"
                  }
                  editorRef={editorRef}
                  onChange={(_pmDoc, md) => {
                    setMdDraft(md);
                    setDirty(true);
                  }}
                  onToast={onToast}
                />
              ) : (
                <textarea
                  class="doc-wb-md-editor mono"
                  value={mdDraft}
                  spellcheck={false}
                  placeholder={zh ? "编辑 Markdown 源码…" : "Edit Markdown source…"}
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
              <span class="xs muted mono">{comments.length}</span>
            </div>
            <div class="doc-wb-comments-list">
              {comments.length === 0 ? (
                <div class="xs muted" style="padding:12px 0">
                  {zh
                    ? "暂无批注。未解决的批注会在 AI 引用本文档时一并注入。"
                    : "No comments yet. Open comments are included when AI reads this doc."}
                </div>
              ) : (
                comments.map((c) => (
                  <div
                    key={c.id}
                    class={`wb-comment-card ${c.status === "resolved" ? "is-resolved" : ""}`}
                  >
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
                        <span>
                          {c.status === "open"
                            ? zh
                              ? "标为已解决"
                              : "Resolve"
                            : zh
                              ? "重新打开"
                              : "Reopen"}
                        </span>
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
    </div>
  );
}
