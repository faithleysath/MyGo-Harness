import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { apiFetch, errorMessage, formatAbsTime } from "./api.ts";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { Timeline } from "./Timeline.tsx";
import type {
  BranchInfo,
  CanvasNodeView,
  GraphCardView,
  GraphSearchResp,
  GraphSearchResult,
  HistoryItem,
  LlmCallInfo,
  ModelInfo,
  NodeCommentView,
  RetryNotice,
  TurnDetailResp,
} from "./types.ts";
import { ModalDialog, useImeGuard } from "./ui.tsx";

const EMPTY_SET = new Set<string>();
const NOOP = () => {};

export function CanvasTurnDetailModal({
  card,
  branch,
  callsById,
  activeModel,
  retryNotice,
  nodeNameById,
  multiNode,
  isReverted,
  onRevert,
  onClose,
}: {
  card: GraphCardView | null;
  branch: BranchInfo | null;
  callsById: Map<string, LlmCallInfo>;
  activeModel?: ModelInfo;
  retryNotice: RetryNotice | null;
  nodeNameById?: Map<string, string>;
  multiNode?: boolean;
  isReverted?: boolean;
  onRevert?: (card: GraphCardView) => void;
  onClose: () => void;
}) {
  const { t } = useI18n();
  const [items, setItems] = useState<HistoryItem[]>([]);
  const [loading, setLoading] = useState(false);
  const [err, setErr] = useState("");

  useEffect(() => {
    if (!card || card.kind !== "turn") {
      setItems([]);
      setErr("");
      setLoading(false);
      return;
    }
    const ctrl = new AbortController();
    setItems([]);
    setErr("");
    setLoading(true);
    apiFetch<TurnDetailResp>(`/graph/turns/${encodeURIComponent(card.card_id)}`, {
      signal: ctrl.signal,
    })
      .then((res) => {
        if (ctrl.signal.aborted) return;
        const mapped: HistoryItem[] = [];
        for (const row of res.commits || []) {
          if (row.item_id && row.kind && row.payload) {
            mapped.push({
              id: row.item_id,
              kind: row.kind,
              payload: row.payload,
              target_id: null,
              llm_call_id: row.llm_call_id,
            });
          }
        }
        setItems(mapped);
        setLoading(false);
      })
      .catch((e) => {
        if (ctrl.signal.aborted) return;
        setErr(errorMessage(e));
        setLoading(false);
      });
    return () => ctrl.abort();
  }, [card?.card_id, card?.kind]);

  const titleLabel = (() => {
    if (!card) return t("Node detail");
    if (card.title) return card.title;
    switch (card.kind) {
      case "turn":
        return t("Turn detail");
      case "node_snapshot":
        return t("Node snapshot");
      case "checkpoint":
        return t("Checkpoint");
      case "revert":
        return t("Revert commit");
      default:
        return card.card_id;
    }
  })();

  const extractFullText = (c: GraphCardView): string => {
    const p = c.payload || {};
    if (typeof p.text === "string" && p.text) return p.text;
    if (typeof p.summary === "string" && p.summary) return p.summary;
    if (typeof p.reason === "string" && p.reason) return p.reason;
    if (Array.isArray(p.content)) {
      const parts: string[] = [];
      for (const blk of p.content as Array<{ text?: unknown; type?: unknown; attachment_id?: unknown }>) {
        if (typeof blk?.text === "string") parts.push(blk.text);
        else if (typeof blk?.attachment_id === "string") parts.push(`[${String(blk.type || "media")}: ${blk.attachment_id}]`);
      }
      if (parts.length > 0) return parts.join("\n\n");
    }
    return c.text_preview || "";
  };

  return (
    <ModalDialog
      open={Boolean(card)}
      onClose={onClose}
      ariaLabel={titleLabel}
      className={`modal ${card?.kind === "turn" ? "canvas-detail-modal" : "modal-compact"}`}
    >
      <div class="modal-head">
        <div class="row gap-1 truncate" style="min-width:0">
          <span class="modal-title truncate">{titleLabel}</span>
          {card && <span class="pill mono xs">{card.head_commit_id.slice(0, 14)}</span>}
          {isReverted && <span class="pill pill-failed xs">{t("Reverted")}</span>}
        </div>
        <div class="row gap-1">
          {card && onRevert && branch && card.attached && (
            <button
              type="button"
              class="btn-ghost btn-xs"
              onClick={() => {
                onRevert(card);
                onClose();
              }}
            >
              <span>{card.kind === "revert" ? t("Undo revert") : t("Revert")}</span>
            </button>
          )}
          <button type="button" class="btn-icon btn-xs" aria-label={t("Close")} onClick={onClose}>
            <Icon n="x" s={14} />
          </button>
        </div>
      </div>

      {card?.kind === "turn" ? (
        <div class="modal-body canvas-detail-body">
          {loading ? (
            <div class="muted small" style="padding:24px;text-align:center">
              {t("Loading…")}
            </div>
          ) : err ? (
            <div class="err-inline" style="margin:14px">
              {err}
            </div>
          ) : (
            <Timeline
              branch={branch}
              items={items}
              hasMore={false}
              loadingMore={false}
              queuedIds={EMPTY_SET}
              liveDraft={false}
              retryNotice={retryNotice}
              callsById={callsById}
              activeModel={activeModel}
              nodeNameById={nodeNameById}
              multiNode={multiNode}
              onLoadMore={NOOP}
              onWithdraw={NOOP}
            />
          )}
        </div>
      ) : card ? (
        <div class="modal-body">
          <div class="tab-stack">
            <div class="meta-inline mono xs muted">
              <span>{card.kind}</span>
              <span class="meta-div" aria-hidden="true" />
              <span>{card.head_commit_id.slice(0, 14)}</span>
              {card.source && (
                <>
                  <span class="meta-div" aria-hidden="true" />
                  <span>{card.source}</span>
                </>
              )}
            </div>
            {card.target_commit_ids && card.target_commit_ids.length > 0 && (
              <div class="small">
                <span class="muted">{t("Reverted targets")}: </span>
                <span class="mono">{card.target_commit_ids.join(", ")}</span>
              </div>
            )}
            <pre class="canvas-detail-pre">{extractFullText(card) || t("(empty)")}</pre>
          </div>
        </div>
      ) : null}
    </ModalDialog>
  );
}

export function CanvasSearchModal({
  open,
  localDrafts,
  onSelectResult,
  onClose,
}: {
  open: boolean;
  localDrafts: Array<{ id: string; title: string; sub: string }>;
  onSelectResult: (res: GraphSearchResult | { type: "draft"; id: string }) => void;
  onClose: () => void;
}) {
  const { t } = useI18n();
  const inputRef = useRef<HTMLInputElement>(null);
  const [query, setQuery] = useState("");
  const [results, setResults] = useState<GraphSearchResult[]>([]);
  const [selIdx, setSelIdx] = useState(0);
  const [loading, setLoading] = useState(false);

  useEffect(() => {
    if (!open) return;
    setQuery("");
    setSelIdx(0);
    requestAnimationFrame(() => inputRef.current?.focus({ preventScroll: true }));
  }, [open]);

  useEffect(() => {
    if (!open) return;
    const ctrl = new AbortController();
    setLoading(true);
    const timer = setTimeout(() => {
      const qs = new URLSearchParams({ q: query.trim(), limit: "40" });
      apiFetch<GraphSearchResp>(`/graph/search?${qs.toString()}`, { signal: ctrl.signal })
        .then((res) => {
          if (ctrl.signal.aborted) return;
          setResults(res.results || []);
          setSelIdx(0);
          setLoading(false);
        })
        .catch(() => {
          if (!ctrl.signal.aborted) setLoading(false);
        });
    }, query ? 90 : 0);
    return () => {
      clearTimeout(timer);
      ctrl.abort();
    };
  }, [open, query]);

  const combined = useMemo(() => {
    const q = query.trim().toLowerCase();
    const matchedDrafts = localDrafts
      .filter((d) => !q || d.title.toLowerCase().includes(q) || d.sub.toLowerCase().includes(q))
      .map((d) => ({ type: "draft" as const, id: d.id, label: d.title, sub: d.sub }));
    return [...matchedDrafts, ...results];
  }, [localDrafts, results, query]);

  return (
    <ModalDialog
      open={open}
      onClose={onClose}
      ariaLabel={t("Search branches & nodes")}
      className="modal modal-compact canvas-search-modal"
    >
      <div class="modal-head">
        <span class="modal-title">{t("Jump to branch or node")}</span>
        <button type="button" class="btn-icon btn-xs" aria-label={t("Close")} onClick={onClose}>
          <Icon n="x" s={14} />
        </button>
      </div>
      <div class="modal-body">
        <div class="tab-stack">
          <div class="search-box">
            <Icon n="search" s={14} />
            <input
              ref={inputRef}
              type="text"
              value={query}
              placeholder={t("Search notes, artifacts, skills, branches, or commits…")}
              onInput={(e) => setQuery(e.currentTarget.value)}
              onKeyDown={(e) => {
                if (e.key === "ArrowDown") {
                  e.preventDefault();
                  setSelIdx((i) => Math.min(combined.length - 1, i + 1));
                } else if (e.key === "ArrowUp") {
                  e.preventDefault();
                  setSelIdx((i) => Math.max(0, i - 1));
                } else if (e.key === "Enter" && combined[selIdx]) {
                  e.preventDefault();
                  onSelectResult(combined[selIdx]);
                  onClose();
                }
              }}
            />
          </div>

          <div class="canvas-search-list no-scrollbar">
            {loading && combined.length === 0 && (
              <div class="muted small" style="padding:14px;text-align:center">
                {t("Searching…")}
              </div>
            )}
            {!loading && combined.length === 0 && (
              <div class="muted small" style="padding:14px;text-align:center">
                {t("No matching branches or nodes.")}
              </div>
            )}
            {combined.map((item, idx) => {
              const kindLocalized = (k?: string) =>
                k === "note"
                  ? t("Note")
                  : k === "artifact"
                    ? t("Artifact")
                    : k === "table"
                      ? t("Table")
                      : k === "attachment"
                        ? t("Attachment")
                        : k === "turn"
                          ? t("Turn")
                          : k === "checkpoint"
                            ? t("Checkpoint")
                            : k === "revert"
                              ? t("Revert")
                              : k || t("Node");
              const badge =
                item.type === "draft"
                  ? t("Draft")
                  : item.type === "branch"
                    ? t("Branch")
                    : item.type === "skill"
                      ? t("Skill")
                      : kindLocalized(item.kind);
              return (
                <button
                  key={`${item.type}:${item.id}`}
                  type="button"
                  class={`canvas-search-item ${idx === selIdx ? "is-sel" : ""}`}
                  onMouseEnter={() => setSelIdx(idx)}
                  onClick={() => {
                    onSelectResult(item);
                    onClose();
                  }}
                >
                  <div class="canvas-search-item-main truncate">
                    <span class="truncate">{item.label}</span>
                    <span class="mono xs muted truncate">{item.sub}</span>
                  </div>
                  <span class={`pill xs ${item.type === "branch" || item.type === "node" ? "pill-running" : ""}`}>{badge}</span>
                </button>
              );
            })}
          </div>
        </div>
      </div>
    </ModalDialog>
  );
}

export function NodeCommentsModal({
  node,
  onChanged,
  onToast,
  onClose,
}: {
  node: CanvasNodeView | null;
  onChanged: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
  onClose: () => void;
}) {
  const { t } = useI18n();
  const ime = useImeGuard();
  const [comments, setComments] = useState<NodeCommentView[]>([]);
  const [loading, setLoading] = useState(false);
  const [body, setBody] = useState("");
  const [posting, setPosting] = useState(false);

  const load = async (nid: string) => {
    setLoading(true);
    try {
      const res = await apiFetch<{ comments: NodeCommentView[] }>(
        `/canvas/nodes/${encodeURIComponent(nid)}/comments`
      );
      setComments(res.comments || []);
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    if (!node) {
      setComments([]);
      setBody("");
      return;
    }
    void load(node.id);
  }, [node?.id]);

  const submit = async () => {
    if (!node || !body.trim() || posting) return;
    setPosting(true);
    try {
      await apiFetch(`/canvas/nodes/${encodeURIComponent(node.id)}/comments`, {
        method: "POST",
        body: { body: body.trim(), anchor: {}, author: "user" },
      });
      setBody("");
      onChanged();
      await load(node.id);
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setPosting(false);
    }
  };

  return (
    <ModalDialog
      open={Boolean(node)}
      onClose={onClose}
      ariaLabel={node ? `${t("Comments")} — ${node.title}` : t("Comments")}
      className="modal modal-compact"
    >
      <div class="modal-head">
        <div class="row gap-1 truncate">
          <Icon n="message" s={14} />
          <span class="modal-title truncate">{node?.title || t("Comments")}</span>
        </div>
        <button type="button" class="btn-icon btn-xs" aria-label={t("Close")} onClick={onClose}>
          <Icon n="x" s={14} />
        </button>
      </div>
      <div class="modal-body">
        <div class="tab-stack">
          <textarea
            class="canvas-inline-textarea"
            rows={2}
            placeholder={t("Add a comment for teammates or Agent… (⌘Enter)")}
            value={body}
            onCompositionStart={ime.onCompositionStart}
            onCompositionEnd={ime.onCompositionEnd}
            onInput={(e) => setBody(e.currentTarget.value)}
            onKeyDown={(e) => {
              if ((e.metaKey || e.ctrlKey) && e.key === "Enter" && !ime.isImeEnter(e)) {
                e.preventDefault();
                void submit();
              }
            }}
          />
          <div class="row" style="justify-content:flex-end">
            <button type="button" class="btn-primary btn-xs" disabled={posting || !body.trim()} onClick={() => void submit()}>
              {posting ? t("Posting…") : t("Post comment")}
            </button>
          </div>
          {loading ? (
            <div class="muted small">{t("Loading…")}</div>
          ) : comments.length === 0 ? (
            <div class="muted small">{t("No comments yet.")}</div>
          ) : (
            <div class="wb-comments-list" style="max-height:300px;overflow-y:auto">
              {comments.map((c) => (
                <div key={c.id} class={`wb-comment-card ${c.status !== "open" ? "is-resolved" : ""}`}>
                  <div class="wb-comment-top">
                    <div class="meta-inline xs muted">
                      <span>{c.author === "agent" ? t("AI") : t("You")}</span>
                      <span>{formatAbsTime(c.created_at)}</span>
                    </div>
                    <div class="row gap-1">
                      <button
                        type="button"
                        class="btn-ghost btn-xs"
                        onClick={async () => {
                          await apiFetch(`/canvas/comments/${encodeURIComponent(c.id)}`, {
                            method: "PATCH",
                            body: { status: c.status === "open" ? "resolved" : "open" },
                          });
                          onChanged();
                          if (node) await load(node.id);
                        }}
                      >
                        {c.status === "open" ? t("Resolve") : t("Reopen")}
                      </button>
                      <button
                        type="button"
                        class="btn-icon btn-xs"
                        onClick={async () => {
                          await apiFetch(`/canvas/comments/${encodeURIComponent(c.id)}`, { method: "DELETE" });
                          onChanged();
                          if (node) await load(node.id);
                        }}
                      >
                        <Icon n="trash" s={12} />
                      </button>
                    </div>
                  </div>
                  <p class="wb-comment-body">{c.body}</p>
                  {c.reply && (
                    <div class="wb-comment-reply">
                      <span class="xs" style="font-weight:600;color:var(--accent)">{t("AI")}:</span> {c.reply}
                    </div>
                  )}
                </div>
              ))}
            </div>
          )}
        </div>
      </div>
    </ModalDialog>
  );
}
