import type { Node as PMNode } from "prosemirror-model";
import { useCallback, useEffect, useRef, useState } from "preact/hooks";
import { apiFetch, copyText, errorMessage } from "./api.ts";
import { formatRelTimeLoc, useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import {
  childrenToPmDoc,
  markdownToPmDoc,
  pmDocToMarkdown,
  pmDocToSubBlocks,
  type SubBlockPayload,
} from "./pm/codec.ts";
import { NotionEditor, type NotionEditorHandle } from "./pm/NotionEditor.tsx";
import type { BlockCommentAnchor, BlockCommentView, BlockDetailResp, BlockView } from "./types.ts";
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
  const [saveState, setSaveState] = useState<"idle" | "dirty" | "saving" | "saved">("idle");

  // Comments side drawer
  const [commentsOpen, setCommentsOpen] = useState(false);
  const [comments, setComments] = useState<BlockCommentView[]>([]);
  const [commentDraft, setCommentDraft] = useState("");
  const [pendingAnchor, setPendingAnchor] = useState<BlockCommentAnchor | null>(null);
  const [postingComment, setPostingComment] = useState(false);
  const [replyingId, setReplyingId] = useState<string | null>(null);
  const [replyDraft, setReplyDraft] = useState("");
  const [savingReply, setSavingReply] = useState(false);
  const commentInputRef = useRef<HTMLTextAreaElement>(null);

  // Sync & race-free autosave refs (never cause self-echo cursor jump or keystroke re-renders)
  const saveTimerRef = useRef<number | null>(null);
  const editSeqRef = useRef(0);
  const savedSeqRef = useRef(0);
  const savingRef = useRef(false);
  const lastSyncedHashRef = useRef("");
  const latestRef = useRef<{
    docId: string;
    zh: boolean;
    title: string;
    editorTab: "blocks" | "markdown";
    mdDraft: string;
    subBlocks: SubBlockPayload[] | null;
  }>({
    docId,
    zh,
    title: "",
    editorTab: "blocks",
    mdDraft: "",
    subBlocks: null,
  });
  latestRef.current.docId = docId;
  latestRef.current.zh = zh;
  latestRef.current.editorTab = editorTab;

  const buildSaveBody = () => {
    const cur = latestRef.current;
    const safeTitle = cur.title.trim() || (cur.zh ? "未命名文档" : "Untitled Doc");
    if (cur.editorTab === "markdown") {
      return { title: safeTitle, markdown: cur.mdDraft };
    }
    const subBlocks = editorRef.current
      ? editorRef.current.getSubBlocks()
      : cur.subBlocks ?? [];
    return { title: safeTitle, children: subBlocks };
  };

  const scheduleSaveRef = useRef<() => void>(() => {});

  const flushSave = useCallback(async () => {
    if (saveTimerRef.current !== null) {
      window.clearTimeout(saveTimerRef.current);
      saveTimerRef.current = null;
    }
    if (savingRef.current) return;
    if (editSeqRef.current <= savedSeqRef.current) return;

    const seqAtStart = editSeqRef.current;
    const targetDocId = latestRef.current.docId;
    const body = buildSaveBody();

    savingRef.current = true;
    setSaveState("saving");
    try {
      const updated = await apiFetch<BlockView>(`/blocks/${encodeURIComponent(targetDocId)}`, {
        method: "PATCH",
        body,
      });
      // Ignore result if docId switched mid-flight
      if (latestRef.current.docId !== targetDocId) return;
      lastSyncedHashRef.current = updated.content_hash;
      setBlock(updated);
      savedSeqRef.current = seqAtStart;

      if (editSeqRef.current === seqAtStart) {
        setSaveState("saved");
      } else {
        // More edits arrived while PATCH was in flight -> schedule another save right away
        setSaveState("dirty");
        scheduleSaveRef.current();
      }
      onRefreshGraph();
    } catch (e) {
      if (latestRef.current.docId === targetDocId) {
        setSaveState("dirty");
        onToast(errorMessage(e), "danger");
      }
    } finally {
      savingRef.current = false;
      if (editSeqRef.current > savedSeqRef.current && latestRef.current.docId === targetDocId) {
        scheduleSaveRef.current();
      }
    }
  }, [onRefreshGraph, onToast]);

  const scheduleSave = useCallback(() => {
    editSeqRef.current += 1;
    setSaveState((prev) => (prev === "dirty" ? prev : "dirty"));
    if (saveTimerRef.current !== null) window.clearTimeout(saveTimerRef.current);
    saveTimerRef.current = window.setTimeout(() => {
      saveTimerRef.current = null;
      void flushSave();
    }, 850);
  }, [flushSave]);
  scheduleSaveRef.current = scheduleSave;

  // Initial load when docId changes
  useEffect(() => {
    let alive = true;
    if (saveTimerRef.current !== null) {
      window.clearTimeout(saveTimerRef.current);
      saveTimerRef.current = null;
    }
    editSeqRef.current = 0;
    savedSeqRef.current = 0;
    savingRef.current = false;
    lastSyncedHashRef.current = "";

    setEditorTab("blocks");
    setSaveState("idle");
    setLoading(true);
    setErr("");
    setPendingAnchor(null);
    setCommentDraft("");
    setReplyingId(null);
    setReplyDraft("");

    apiFetch<BlockDetailResp>(`/blocks/${encodeURIComponent(docId)}`)
      .then((res) => {
        if (!alive) return;
        const pmDoc = childrenToPmDoc(res.children || [], res.markdown || "");
        const md = res.markdown || pmDocToMarkdown(pmDoc);
        lastSyncedHashRef.current = res.block.content_hash;
        latestRef.current.title = res.block.title || "";
        latestRef.current.mdDraft = md;
        latestRef.current.subBlocks = pmDocToSubBlocks(pmDoc);
        setBlock(res.block);
        setTitle(res.block.title || "");
        setInitialPmDoc(pmDoc);
        setMdDraft(md);
        setComments(res.comments || []);
        setDocInstanceKey(`${docId}:${Date.now()}`);
      })
      .catch((e) => {
        if (alive) setErr(errorMessage(e));
      })
      .finally(() => {
        if (alive) setLoading(false);
      });

    return () => {
      alive = false;
      if (saveTimerRef.current !== null) {
        window.clearTimeout(saveTimerRef.current);
        saveTimerRef.current = null;
      }
      // Fire-and-forget flush if user navigates away with unsaved edits
      if (editSeqRef.current > savedSeqRef.current) {
        const body = buildSaveBody();
        void apiFetch(`/blocks/${encodeURIComponent(docId)}`, {
          method: "PATCH",
          body,
        }).catch(() => {});
      }
    };
  }, [docId]);

  // External sync (e.g., AI updated this doc, or another peer synced it) — NEVER echoes our own save!
  // Always refresh comments even when the doc body has unsaved local edits.
  useEffect(() => {
    if (refreshNonce <= 0) return;

    let alive = true;
    apiFetch<BlockDetailResp>(`/blocks/${encodeURIComponent(docId)}`)
      .then((res) => {
        if (!alive) return;
        setComments(res.comments || []);
        if (savingRef.current || editSeqRef.current > savedSeqRef.current) return;
        // Self-echo guard: if hash matches what we already have, DO NOT touch ProseMirror or cursor!
        if (res.block.content_hash === lastSyncedHashRef.current) return;

        lastSyncedHashRef.current = res.block.content_hash;
        const pmDoc = childrenToPmDoc(res.children || [], res.markdown || "");
        const md = res.markdown || pmDocToMarkdown(pmDoc);
        latestRef.current.title = res.block.title || "";
        latestRef.current.mdDraft = md;
        latestRef.current.subBlocks = pmDocToSubBlocks(pmDoc);
        setBlock(res.block);
        setTitle(res.block.title || "");
        setMdDraft(md);
        setInitialPmDoc(pmDoc);
        editorRef.current?.setChildren(res.children || [], res.markdown || "");
      })
      .catch(() => {});

    return () => {
      alive = false;
    };
  }, [docId, refreshNonce]);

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
      const liveMd = editorRef.current
        ? editorRef.current.getMarkdown()
        : latestRef.current.mdDraft;
      latestRef.current.mdDraft = liveMd;
      setMdDraft(liveMd);
      setEditorTab("markdown");
    } else {
      const nextDoc = markdownToPmDoc(latestRef.current.mdDraft);
      latestRef.current.subBlocks = pmDocToSubBlocks(nextDoc);
      setInitialPmDoc(nextDoc);
      setDocInstanceKey(`${docId}:tab:${Date.now()}`);
      setEditorTab("blocks");
    }
  };

  const handlePostComment = async () => {
    if (!commentDraft.trim() || postingComment) return;
    setPostingComment(true);
    try {
      const created = await apiFetch<BlockCommentView>(
        `/blocks/${encodeURIComponent(docId)}/comments`,
        {
          method: "POST",
          body: {
            body: commentDraft.trim(),
            author: "user",
            ...(pendingAnchor ? { anchor: pendingAnchor } : {}),
          },
        }
      );
      setComments((prev) => [...prev, created]);
      setCommentDraft("");
      setPendingAnchor(null);
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setPostingComment(false);
    }
  };

  const handleSaveReply = async (cid: string) => {
    if (!replyDraft.trim() || savingReply) return;
    setSavingReply(true);
    try {
      const updated = await apiFetch<BlockCommentView>(
        `/blocks/comments/${encodeURIComponent(cid)}`,
        { method: "PATCH", body: { reply: replyDraft.trim() } }
      );
      setComments((prev) => prev.map((x) => (x.id === cid ? updated : x)));
      setReplyingId(null);
      setReplyDraft("");
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setSavingReply(false);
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
            class="doc-bar-btn"
            onClick={async () => {
              if (editSeqRef.current > savedSeqRef.current) await flushSave();
              onBackToCanvas();
            }}
          >
            <Icon n="arrowLeft" s={13} />
            <span>{zh ? "返回画布" : "Back"}</span>
          </button>
          <span class="doc-bar-sep" aria-hidden="true" />
          <span class="doc-bar-title truncate">
            {title || (zh ? "未命名文档" : "Untitled Doc")}
          </span>
          <span class={`doc-save-pill is-${saveState}`}>
            {saveState === "saving" ? (
              <>
                <Spinner size={10} />
                <span>{zh ? "保存中…" : "Saving…"}</span>
              </>
            ) : saveState === "dirty" ? (
              <button
                type="button"
                class="doc-save-trigger"
                title={zh ? "立即保存 (⌘S)" : "Save now (⌘S)"}
                onClick={() => void flushSave()}
              >
                <span class="doc-save-dot" aria-hidden="true" />
                <span>{zh ? "待保存" : "Unsaved"}</span>
              </button>
            ) : saveState === "saved" ? (
              <span>{zh ? "已保存" : "Saved"}</span>
            ) : null}
          </span>
        </div>

        <div class="row gap-1" style="flex-shrink:0">
          <div class="doc-mode-seg" role="tablist" aria-label={zh ? "编辑视图" : "Editor view"}>
            <button
              type="button"
              role="tab"
              aria-selected={editorTab === "blocks"}
              class={`doc-mode-btn ${editorTab === "blocks" ? "is-active" : ""}`}
              onClick={() => handleSwitchTab("blocks")}
            >
              {zh ? "文档" : "Rich"}
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={editorTab === "markdown"}
              class={`doc-mode-btn ${editorTab === "markdown" ? "is-active" : ""}`}
              onClick={() => handleSwitchTab("markdown")}
            >
              Markdown
            </button>
          </div>

          {block && (
            <>
              <button
                type="button"
                class="doc-bar-btn is-icon"
                title={zh ? `复制引用 (${block.id})` : `Copy block:// URI (${block.id})`}
                aria-label={zh ? "复制 block:// 引用" : "Copy block:// URI"}
                onClick={() => {
                  void copyText(`block://${block.id}`).then((ok) => {
                    if (ok) onToast(zh ? "已复制 block:// 引用" : "Copied block:// URI", "ok");
                  });
                }}
              >
                <Icon n="link" s={13} />
              </button>
              <button
                type="button"
                class="doc-bar-btn"
                title={zh ? "把这篇文档作为指针引用到当前对话" : "Reference this doc in chat"}
                onClick={async () => {
                  if (editSeqRef.current > savedSeqRef.current) await flushSave();
                  onReferenceBlock(block);
                }}
              >
                <Icon n="chat" s={13} />
                <span class="hide-mobile">{zh ? "引用到对话" : "Ask AI"}</span>
              </button>
            </>
          )}

          <button
            type="button"
            class={`doc-bar-btn ${commentsOpen ? "is-active" : ""}`}
            onClick={() => setCommentsOpen((v) => !v)}
          >
            <Icon n="message" s={13} />
            <span class="hide-mobile">{zh ? "批注" : "Comments"}</span>
            {openCommentsCount > 0 && <span class="doc-bar-badge mono">{openCommentsCount}</span>}
          </button>
        </div>
      </div>

      <div class="doc-wb-layout">
        <div
          class="doc-wb-stage no-scrollbar"
          onMouseDown={(e) => {
            // Clicking empty whitespace below or outside the editor focuses the end of the document
            if (editorTab !== "blocks" || loading || err) return;
            const target = e.target as HTMLElement | null;
            if (!target) return;
            if (target.closest(".doc-wb-title-input, .pm-editor-shell, .doc-wb-meta-quiet, button, input, textarea")) {
              return;
            }
            e.preventDefault();
            editorRef.current?.focusEnd();
          }}
        >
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
              <div class="doc-wb-title-wrap">
                <input
                  type="text"
                  class="doc-wb-title-input"
                  value={title}
                  placeholder={zh ? "无标题" : "Untitled"}
                  onCompositionStart={ime.onCompositionStart}
                  onCompositionEnd={ime.onCompositionEnd}
                  onInput={(e) => {
                    const next = e.currentTarget.value;
                    latestRef.current.title = next;
                    setTitle(next);
                    scheduleSave();
                  }}
                  onKeyDown={(e) => {
                    if (e.key === "Enter" && !ime.isImeEnter(e)) {
                      e.preventDefault();
                      editorRef.current?.focus();
                    }
                  }}
                />
                {block && block.updated_at > 0 && (
                  <div class="doc-wb-meta-quiet">
                    <span>
                      {zh ? "更新于 " : "Edited "}
                      {formatRelTimeLoc(block.updated_at, locale)}
                    </span>
                  </div>
                )}
              </div>

              {editorTab === "blocks" ? (
                <NotionEditor
                  key={docInstanceKey}
                  mode="doc"
                  initialDoc={initialPmDoc ?? undefined}
                  showGutter
                  placeholder={
                    zh
                      ? "直接开始撰写，输入 / 插入标题、待办、代码、图片与文件…"
                      : "Start writing, or type '/' for blocks & embeds…"
                  }
                  editorRef={editorRef}
                  onChange={(pmDoc) => {
                    latestRef.current.subBlocks = pmDocToSubBlocks(pmDoc);
                    scheduleSave();
                  }}
                  onCommentAnchor={(anchor) => {
                    setPendingAnchor(anchor);
                    setCommentsOpen(true);
                    requestAnimationFrame(() => commentInputRef.current?.focus());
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
                    const next = e.currentTarget.value;
                    latestRef.current.mdDraft = next;
                    setMdDraft(next);
                    scheduleSave();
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
                <div class="xs muted" style="padding:12px 0;line-height:1.6">
                  {zh
                    ? "暂无批注。未解决的批注会在 AI 引用本文档时一并注入上下文。"
                    : "No comments yet. Open comments are included when AI reads this doc."}
                </div>
              ) : (
                comments.map((c) => {
                  const anchorQuote = typeof c.anchor?.quote === "string" ? c.anchor.quote.trim() : "";
                  const anchorBlkIdx = typeof c.anchor?.block_index === "number" ? c.anchor.block_index : null;
                  const anchorLabel = anchorQuote
                    ? `“${anchorQuote.length > 64 ? `${anchorQuote.slice(0, 64)}…` : anchorQuote}”`
                    : anchorBlkIdx != null
                      ? zh ? `第 ${anchorBlkIdx + 1} 块` : `Block #${anchorBlkIdx + 1}`
                      : typeof c.anchor?.selector === "string" && c.anchor.selector
                        ? c.anchor.selector
                        : "";
                  const isReplying = replyingId === c.id;
                  return (
                    <div
                      key={c.id}
                      class={`wb-comment-card ${c.status === "resolved" ? "is-resolved" : ""}`}
                    >
                      <div class="wb-comment-top">
                        <span class="xs" style="font-weight:500">
                          {c.author === "agent" ? t("AI") : c.author === "user" ? (zh ? "你" : "You") : c.author}
                        </span>
                        <span class="xs muted">{formatRelTimeLoc(c.created_at, locale)}</span>
                      </div>
                      {anchorLabel && (
                        <button
                          type="button"
                          class="doc-comment-anchor xs is-clickable"
                          title={zh ? `定位到锚点：${anchorQuote || anchorLabel}` : `Jump to anchor: ${anchorQuote || anchorLabel}`}
                          onClick={() => {
                            const anchorObj = c.anchor as Record<string, unknown> | undefined;
                            const subBlockId =
                              typeof anchorObj?.sub_block_id === "string"
                                ? anchorObj.sub_block_id
                                : typeof anchorObj?.block_id === "string"
                                  ? anchorObj.block_id
                                  : undefined;
                            const doJump = () => {
                              editorRef.current?.scrollToAnchor({
                                subBlockId,
                                blockIndex: anchorBlkIdx ?? undefined,
                                quote: anchorQuote || undefined,
                              });
                            };
                            if (editorTab !== "blocks") {
                              handleSwitchTab("blocks");
                              window.setTimeout(doJump, 60);
                            } else {
                              doJump();
                            }
                          }}
                        >
                          <Icon n="quote" s={10} />
                          <span class="truncate">{anchorLabel}</span>
                        </button>
                      )}
                      <div class="wb-comment-body">{c.body}</div>
                      {c.reply && (
                        <div class="wb-comment-reply">
                          <span class="xs" style="font-weight:600;color:var(--accent)">
                            {zh ? "回复" : "Reply"}:
                          </span>{" "}
                          <span>{c.reply}</span>
                        </div>
                      )}
                      {c.resolved_by_commit_id && (
                        <div class="xs muted mono" style="margin-top:4px">
                          ✓ {zh ? "由提交解决" : "Resolved by"} {c.resolved_by_commit_id}
                        </div>
                      )}
                      {isReplying && (
                        <div class="doc-comment-reply-box">
                          <input
                            type="text"
                            class="canvas-inline-input"
                            autoFocus
                            value={replyDraft}
                            placeholder={zh ? "输入回复内容…" : "Write a reply…"}
                            onInput={(e) => setReplyDraft(e.currentTarget.value)}
                            onKeyDown={(e) => {
                              if (e.key === "Enter" && !ime.isImeEnter(e)) {
                                e.preventDefault();
                                void handleSaveReply(c.id);
                              } else if (e.key === "Escape") {
                                setReplyingId(null);
                                setReplyDraft("");
                              }
                            }}
                          />
                          <div class="row gap-1" style="justify-content:flex-end">
                            <button
                              type="button"
                              class="doc-bar-btn is-compact"
                              onClick={() => {
                                setReplyingId(null);
                                setReplyDraft("");
                              }}
                            >
                              {zh ? "取消" : "Cancel"}
                            </button>
                            <button
                              type="button"
                              class="btn-primary btn-xs"
                              disabled={savingReply || !replyDraft.trim()}
                              onClick={() => void handleSaveReply(c.id)}
                            >
                              {zh ? "保存回复" : "Save"}
                            </button>
                          </div>
                        </div>
                      )}
                      <div class="row gap-1" style="margin-top:6px">
                        <button
                          type="button"
                          class="doc-bar-btn is-compact"
                          onClick={() => {
                            if (isReplying) {
                              setReplyingId(null);
                              setReplyDraft("");
                            } else {
                              setReplyingId(c.id);
                              setReplyDraft(c.reply || "");
                            }
                          }}
                        >
                          <Icon n="message" s={11} />
                          <span>{c.reply ? (zh ? "改回复" : "Edit reply") : (zh ? "回复" : "Reply")}</span>
                        </button>
                        <button
                          type="button"
                          class="doc-bar-btn is-compact"
                          onClick={() => void handleToggleCommentStatus(c)}
                        >
                          <Icon n="check" s={11} />
                          <span>
                            {c.status === "open"
                              ? zh
                                ? "已解决"
                                : "Resolve"
                              : zh
                                ? "重开"
                                : "Reopen"}
                          </span>
                        </button>
                        <button
                          type="button"
                          class="doc-bar-btn is-icon is-compact"
                          title={t("Delete")}
                          onClick={() => void handleDeleteComment(c.id)}
                        >
                          <Icon n="trash" s={11} />
                        </button>
                      </div>
                    </div>
                  );
                })
              )}
            </div>
            <div class="doc-wb-comments-compose">
              {pendingAnchor && (
                <div class="doc-comment-anchor-draft xs">
                  <Icon n="quote" s={11} />
                  <span class="truncate">
                    {typeof pendingAnchor.quote === "string" && pendingAnchor.quote
                      ? `“${pendingAnchor.quote}”`
                      : typeof pendingAnchor.block_index === "number"
                        ? zh ? `锚定到第 ${pendingAnchor.block_index + 1} 块` : `Anchored to block #${pendingAnchor.block_index + 1}`
                        : zh ? "已锚定" : "Anchored"}
                  </span>
                  <button
                    type="button"
                    class="btn-icon btn-xs"
                    aria-label={zh ? "清除锚点" : "Clear anchor"}
                    onClick={() => setPendingAnchor(null)}
                  >
                    <Icon n="x" s={11} />
                  </button>
                </div>
              )}
              <textarea
                ref={commentInputRef}
                rows={2}
                class="canvas-inline-textarea"
                value={commentDraft}
                placeholder={
                  pendingAnchor
                    ? zh ? "针对该锚点添加批注（Enter 提交）…" : "Comment on this anchor…"
                    : zh ? "添加批注（选中文本可锚定批注，Enter 提交）…" : "Add a comment (select text to anchor)…"
                }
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
