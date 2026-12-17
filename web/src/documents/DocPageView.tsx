import type { EntryComment } from "../shared/types.ts";
import { ConflictPanel } from "../vfs/ConflictPanel.tsx";
import { listenWorkspace } from "../shared/eventsBus.ts";
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import { copyText } from "../shared/clipboard.ts";
import { errorMessage } from "../shared/errors.ts";
import { DocumentSaver, documentScope, getDocumentSaver } from "./documentSaver.ts";
import { anchorSelection, editorText, indexUtf8, locateAnchor, type TextAnchor } from "./documentText.ts";
import { formatRelTimeLoc, useI18n } from "../shared/i18n.ts";
import { Icon } from "../ui/Icons.tsx";
import { Markdown } from "../preview/markdown.tsx";
import { Spinner, useImeGuard } from "../ui/ui.tsx";

export interface DocPageViewProps {
  docId: string;
  onDirtyChange: (dirty: boolean) => void;
  onBackToCanvas: () => void;
  onReferenceBlock: (entry: { id: string; title: string; kind: "file" }) => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}

type Mode = "source" | "split" | "preview";
interface SelectionAnchor { revision_id: string; anchor: TextAnchor }


interface CommentsProps {
  onDirtyChange: (dirty: boolean) => void;
  doc: DocumentSaver;
  selection: SelectionAnchor | null;
  clearSelection: () => void;
  jump: (range: [number, number]) => void;
  close: () => void;
}

function Comments({ onDirtyChange, doc, selection, clearSelection, jump, close }: CommentsProps) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const ime = useImeGuard();
  const [comments, setComments] = useState<EntryComment[]>([]);
  const [next, setNext] = useState<string | null>(null);
  const [draft, setDraft] = useState("");
  const [reply, setReply] = useState("");
  const [replyTo, setReplyTo] = useState("");
  const latest = useRef({ draft, selection, reply, replyTo });
  latest.current = { draft, selection, reply, replyTo };
  const replyDirty = !!replyTo && reply !== comments.find(c => c.id === replyTo)?.reply;
  const dirty = !!draft || replyDirty;
  const switchReply = (next?: EntryComment) => {
    if (lock.current || next?.id === replyTo || (replyDirty && !window.confirm(t("Discard unsaved changes?")))) return;
    setReply(next?.reply ?? "");
    setReplyTo(next?.id ?? "");
  };
  useLayoutEffect(() => {
    onDirtyChange(dirty);
    return () => onDirtyChange(false);
  }, [dirty, onDirtyChange]);
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);
  const [busy, setBusy] = useState(false);
  const lock = useRef(false);
  const active = useRef(true);
  const query = useRef<AbortController | null>(null);
  const input = useRef<HTMLTextAreaElement>(null);
  const load = useCallback(async (after = "") => {
    query.current?.abort();
    const request = new AbortController();
    query.current = request;
    setLoading(true);
    try {
      const page = await doc.request<{ comments: EntryComment[]; next: string | null }>(
        `${doc.entryPath}/comments${after ? `?after=${encodeURIComponent(after)}` : ""}`, { signal: request.signal });
      if (request.signal.aborted) return;
      setComments(prev => after ? [...prev, ...page.comments] : page.comments);
      setNext(page.next);
      setError("");
    } catch (e) { if (!request.signal.aborted) setError(errorMessage(e)); }
    finally { if (!request.signal.aborted) setLoading(false); }
  }, [doc]);
  useEffect(() => {
    active.current = true;
    void load();
    const workspace = listenWorkspace((name, data) => {
      if (name === "ready" || name === "resync" || (name === "workspace.changed" && data.comment_entry_ids?.includes(doc.id))) void load();
    });
    return () => { active.current = false; query.current?.abort(); workspace(); };
  }, [doc, load]);
  useEffect(() => { if (selection) input.current?.focus(); }, [selection]);
  const mutate = async (path: string, method: string, body?: unknown, done?: () => void) => {
    if (lock.current) return;
    lock.current = true; setBusy(true); setError("");
    try {
      await doc.request(path, { method, body });
      if (!active.current) return;
      done?.();
      await load();
    } catch (e) { if (active.current) setError(errorMessage(e)); }
    finally { lock.current = false; if (active.current) setBusy(false); }
  };
  const canPost = !!draft.trim() && !busy && (!!selection || doc.savedSource);
  const post = () => {
    if (!canPost) return;
    void mutate(`${doc.entryPath}/comments`, "POST", { revision_id: selection?.revision_id ?? doc.baseRevision,
      anchor: selection?.anchor, author: "user", body: draft.trim() }, () => {
        if (latest.current.draft !== draft || latest.current.selection !== selection) return;
        setDraft("");
        clearSelection();
      });
  };
  const saveReply = () => {
    if (!reply.trim() || !replyTo) return;
    void mutate(`/comments/${encodeURIComponent(replyTo)}`, "PATCH", { reply: reply.trim() }, () => {
      if (latest.current.replyTo === replyTo && latest.current.reply === reply) setReplyTo("");
    });
  };
  const anchorRanges = useMemo(() => {
    const offsets = comments.some(c => typeof c.anchor.quote === "string") ? indexUtf8(doc.text) : null;
    return comments.map(c => offsets && typeof c.anchor.quote === "string" ? locateAnchor(doc.text, c.anchor as TextAnchor,
      offsets, c.revision_id === doc.baseRevision && doc.savedSource) : null);
  }, [comments, doc.text, doc.baseRevision, doc.savedSource]);
  return <aside class="doc-wb-comments" aria-label={zh ? "文档批注" : "Document comments"}>
    <div class="doc-wb-comments-head"><strong>{zh ? "批注" : "Comments"}</strong>
      <button type="button" class="doc-bar-btn is-icon" aria-label={zh ? "关闭批注" : "Close comments"} onClick={close}><Icon n="x" s={14} /></button></div>
    <div class="doc-wb-comments-list">
      {!comments.length && <span class="small muted">{loading ? <Spinner size={12} /> : (zh ? "暂无批注" : "No comments yet")}</span>}
      {comments.map((c, index) => {
        const range = anchorRanges[index];
        const original = c.revision_id === doc.baseRevision && doc.savedSource;
        const url = `/comments/${encodeURIComponent(c.id)}`;
        return <article key={c.id} class={`wb-comment-card ${c.status === "resolved" ? "is-resolved" : ""}`}>
          <div class="wb-comment-top"><strong class="xs">{c.author}</strong><span class="xs muted">{formatRelTimeLoc(c.created_at, locale)}</span></div>
          {typeof c.anchor.quote === "string" ? <>
            {range ? <button type="button" class="doc-comment-anchor is-clickable xs" onClick={() => jump(range)}>
              <Icon n="quote" s={12} /><span class="truncate">{c.anchor.quote || (zh ? "定位光标" : "Locate caret")}</span></button>
              : <span class="xs">{zh ? "待重定位" : "Needs relocation"}</span>}
            {range && !original && <span class="xs muted">{zh ? "已在当前文本中定位" : "Located in current text"}</span>}
            <details class="xs muted"><summary>{zh ? "原版本引文" : "Original quotation"}</summary>
              <code style="overflow-wrap:anywhere">{c.revision_id} [{c.anchor.byte_start}, {c.anchor.byte_end})</code>
              <div style="white-space:pre-wrap;overflow-wrap:anywhere">{c.anchor.prefix}<mark>{c.anchor.quote}</mark>{c.anchor.suffix}</div>
            </details>
          </> : <div class="xs muted" title={c.revision_id}>{zh ? "整篇文档" : "Whole document"} · {c.revision_id.slice(-8)}</div>}
          <div class="wb-comment-body">{c.body}</div>
          {c.reply && <div class="wb-comment-reply">{c.reply}</div>}
          {c.resolved_by_message_id && <small class="muted">{zh ? "解决消息" : "Resolved by"} <code>{c.resolved_by_message_id}</code></small>}
          {replyTo === c.id && <div class="doc-comment-reply-box"><input class="canvas-inline-input" autoFocus disabled={busy} value={reply}
            aria-label={zh ? "回复内容" : "Reply text"} onInput={e => setReply(e.currentTarget.value)}
            onCompositionStart={ime.onCompositionStart} onCompositionEnd={ime.onCompositionEnd} onKeyDown={e => {
              if (ime.isImeEnter(e)) return;
              if (e.key === "Enter") { e.preventDefault(); saveReply(); }
              if (e.key === "Escape") switchReply();
            }} />
            <div class="row gap-1"><button type="button" class="doc-bar-btn" disabled={busy} onClick={() => switchReply()}>{zh ? "取消" : "Cancel"}</button>
              <button type="button" class="btn-primary btn-xs" disabled={busy || !reply.trim()} onClick={saveReply}>{zh ? "保存回复" : "Save reply"}</button></div>
          </div>}
          <div class="row gap-1" style="flex-wrap:wrap">
            <button type="button" class="doc-bar-btn is-compact" disabled={busy} onClick={() => switchReply(c)}>{zh ? "回复" : "Reply"}</button>
            <button type="button" class="doc-bar-btn is-compact" disabled={busy} onClick={() => void mutate(url, "PATCH", { status: c.status === "open" ? "resolved" : "open" })}>
              {c.status === "open" ? (zh ? "标为已解决" : "Resolve") : (zh ? "重新打开" : "Reopen")}</button>
            <button type="button" class="doc-bar-btn is-icon is-compact" disabled={busy} aria-label={zh ? "删除批注" : "Delete comment"}
              onClick={() => void mutate(url, "DELETE")}><Icon n="trash" s={12} /></button>
          </div>
        </article>;
      })}
      {next && <button type="button" class="doc-bar-btn" disabled={loading} onClick={() => void load(next)}>{zh ? "更多批注" : "More comments"}</button>}
    </div>
    <div class="doc-wb-comments-compose">
      {error && <div class="err-box xs" role="alert">{error} <button type="button" class="doc-bar-btn" onClick={() => void load()}>{zh ? "重新读取" : "Reload"}</button></div>}
      {selection && <div class="doc-comment-anchor-draft xs"><span class="truncate">{selection.anchor.quote}</span>
        <button type="button" class="doc-bar-btn is-icon" aria-label={zh ? "移除选区" : "Remove selection"} onClick={clearSelection}><Icon n="x" s={12} /></button></div>}
      <textarea ref={input} disabled={busy} rows={3} value={draft} aria-label={zh ? "批注正文" : "Comment text"} placeholder={zh ? "写批注…" : "Write a comment…"}
        onInput={e => setDraft(e.currentTarget.value)} onCompositionStart={ime.onCompositionStart} onCompositionEnd={ime.onCompositionEnd}
        onKeyDown={e => { if (e.key === "Enter" && (e.ctrlKey || e.metaKey) && !ime.isImeEnter(e)) { e.preventDefault(); post(); } }} />
      {!selection && !doc.savedSource && <small class="muted">{zh ? "保存草稿后可锚定批注。" : "Save your draft to anchor a comment."}</small>}
      <button type="button" class="btn-primary btn-sm" disabled={!canPost} onClick={post}>{zh ? "发布批注" : "Post comment"}</button>
    </div>
  </aside>;
}

export function DocPageView(props: DocPageViewProps) {
  const scope = documentScope();
  return <DocumentPage key={`${scope}/${props.docId}`} {...props} doc={getDocumentSaver(props.docId, scope)} />;
}

function DocumentPage({ onDirtyChange, doc, onBackToCanvas, onReferenceBlock, onToast }: DocPageViewProps & { doc: DocumentSaver }) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const ime = useImeGuard();
  const [, render] = useState(0);
  const [commentDirty, setCommentDirty] = useState(false);
  useLayoutEffect(() => {
    onDirtyChange(doc.dirty || commentDirty);
    return () => onDirtyChange(false);
  }, [doc.dirty, commentDirty, onDirtyChange]);
  const [mode, setMode] = useState<Mode>("source");
  const [comments, setComments] = useState(false);
  const toggleComments = () => {
    if (!comments || !commentDirty || window.confirm(t("Discard unsaved changes?"))) setComments(!comments);
  };
  const [selected, setSelected] = useState(false);
  const [selection, setSelection] = useState<SelectionAnchor | null>(null);
  const source = useRef<HTMLTextAreaElement>(null);
  const jumpFrame = useRef(0);
  useLayoutEffect(() => doc.subscribe(() => render(n => n + 1)), [doc]);
  useEffect(() => () => cancelAnimationFrame(jumpFrame.current), []);
  useEffect(() => {
    const save = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "s" && !ime.isImeEnter(e)) {
        e.preventDefault();
        if (!doc.conflict || doc.awaitingReceipt) void doc.save();
      }
    };
    window.addEventListener("keydown", save);
    return () => window.removeEventListener("keydown", save);
  }, [doc]);
  const text = useMemo(() => editorText(doc.text), [doc.text]);
  const showSource = () => { if (mode === "preview") setMode("split"); };
  const jump = (range: [number, number]) => {
    showSource();
    cancelAnimationFrame(jumpFrame.current);
    jumpFrame.current = requestAnimationFrame(() => {
      const editor = source.current;
      if (!editor) return;
      editor.focus();
      editor.setSelectionRange(...range);
    });
  };
  const addSelection = () => {
    const editor = source.current;
    if (!editor || !doc.savedSource) return;
    const anchor = anchorSelection(doc.text, editor.selectionStart, editor.selectionEnd);
    if (!anchor) { onToast(zh ? "请选择不超过 4096 个 UTF-8 字节的正文。" : "Select up to 4096 UTF-8 bytes of text.", "danger"); return; }
    setSelection({ revision_id: doc.baseRevision, anchor });
    setComments(true);
  };
  const entry = doc.entry;
  const available = !!doc.baseRevision;
  const retryable = doc.awaitingReceipt || (!!doc.saveError && !doc.conflict && !doc.readError && doc.dirty);
  const modeLabels = { source: zh ? "源码" : "Source", split: zh ? "分屏" : "Split", preview: zh ? "预览" : "Preview" };
  return <div class="doc-page-shell">
    <div class="doc-page-toolbar" style="height:auto;min-height:42px;flex-wrap:wrap;padding-block:4px">
      <div class="row gap-2 truncate" style="min-width:0">
        <button type="button" class="doc-bar-btn" onClick={onBackToCanvas}><Icon n="arrowLeft" s={13} /><span>{zh ? "返回" : "Back"}</span></button>
        <span class="doc-bar-title truncate" title={entry?.path}>{entry?.name ?? doc.id}</span>
        <span class="doc-save-pill" role="status">{doc.saving ? <><Spinner size={10} />{zh ? "保存中" : "Saving"}</> :
          doc.dirty && !doc.conflict && !retryable ? <button type="button" class="doc-save-trigger" disabled={!entry || !!doc.readError} onClick={() => void doc.save()}><span class="doc-save-dot" />{zh ? "待保存" : "Unsaved"}</button> :
          !doc.dirty && !doc.conflict && doc.ackSeq > 0 ? (zh ? "已保存" : "Saved") : null}</span>
      </div>
      <div class="row gap-1" style="flex-wrap:wrap">
        <div class="doc-mode-seg" role="group" aria-label={zh ? "编辑视图" : "Editor view"}>
          {(["source", "split", "preview"] as const).map(tab => <button key={tab} type="button" aria-pressed={tab === mode}
            class={`doc-mode-btn ${tab === mode ? "is-active" : ""}`} onClick={() => setMode(tab)}>{modeLabels[tab]}</button>)}
        </div>
        <button type="button" class="doc-bar-btn is-icon" aria-label={zh ? "复制文档引用" : "Copy document reference"} title={`entry://${doc.id}`}
          onClick={() => void copyText(`entry://${doc.id}`).then(ok => { if (ok) onToast(zh ? "已复制文档引用" : "Document reference copied", "ok"); })}><Icon n="link" s={14} /></button>
        {entry && <button type="button" class="doc-bar-btn" disabled={doc.dirty || doc.conflict} title={zh ? "在对话中引用已保存的文档" : "Reference saved document in chat"}
          onClick={() => onReferenceBlock({ id: doc.id, title: entry.name, kind: "file" })}><Icon n="chat" s={14} /><span class="hide-mobile">{zh ? "引用到对话" : "Ask AI"}</span></button>}
        <button type="button" class={`doc-bar-btn ${comments ? "is-active" : ""}`} aria-expanded={comments} aria-label={zh ? "文档批注" : "Document comments"}
          onClick={toggleComments}><Icon n="message" s={14} /><span class="hide-mobile">{zh ? "批注" : "Comments"}</span></button>
      </div>
    </div>
    <div class="doc-wb-layout">
      <main class="doc-wb-stage" style="padding:clamp(12px,3vw,40px);cursor:auto">
        <div class="doc-wb-page" style={mode === "split" ? "max-width:none" : undefined}>
          {doc.loading && !available && <div class="doc-wb-center"><Spinner />{zh ? "读取文档…" : "Loading document…"}</div>}
          {doc.readError && <div class="err-box" role="alert">{doc.readError} <button type="button" class="doc-bar-btn" onClick={() => void doc.refresh()}>{zh ? "重新读取" : "Retry read"}</button></div>}
          {(doc.saveError || retryable) && <div class="err-box" role="alert">{doc.saveError || (zh ? "上次保存的结果尚未确认。" : "The previous save has no confirmed receipt.")}{" "}
            {retryable && <button type="button" class="doc-bar-btn" disabled={doc.saving} onClick={() => void doc.save()}>{zh ? "重试保存" : "Retry save"}</button>}</div>}
          {doc.storageFailed && <div class="err-box small" role="alert">{zh ? "浏览器暂存空间不可用。请在关闭此标签页前保存或复制草稿。" : "Browser draft storage is unavailable. Save or copy this draft before closing the tab."}</div>}
          {doc.conflict && <ConflictPanel doc={doc} zh={zh} showSource={showSource} />}
          {available && <div style={mode === "split" ? "display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,280px),1fr));align-items:start;gap:18px" : undefined}>
            {mode !== "preview" && <section style="min-width:0" aria-label={modeLabels.source}>
              <textarea class="doc-wb-md-editor mono" ref={source} spellcheck={false} value={text} aria-label={zh ? "Markdown 源码" : "Markdown source"}
                onSelect={e => setSelected(e.currentTarget.selectionStart !== e.currentTarget.selectionEnd)}
                onInput={e => doc.input(e.currentTarget.value, e.currentTarget.selectionEnd)}
                onCompositionStart={() => { ime.onCompositionStart(); doc.startComposition(); }}
                onCompositionEnd={e => { ime.onCompositionEnd(e); doc.input(e.currentTarget.value, e.currentTarget.selectionEnd); doc.finishComposition(); }} />
              {selected && <button type="button" class="doc-bar-btn" disabled={!doc.savedSource} onClick={addSelection}>
                <Icon n="quote" s={12} />{zh ? "批注选区" : "Comment on selection"}</button>}
            </section>}
            {mode !== "source" && <section aria-label={modeLabels.preview} style="min-width:0;overflow-wrap:anywhere"><Markdown text={text} /></section>}
          </div>}
        </div>
      </main>
      {comments && <Comments onDirtyChange={setCommentDirty} doc={doc} selection={selection} clearSelection={() => setSelection(null)} jump={jump} close={toggleComments} />}
    </div>
  </div>;
}
