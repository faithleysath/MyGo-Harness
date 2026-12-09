import { useEffect, useState } from "preact/hooks";
import { apiFetch, errorMessage, formatAbsTime } from "./api.ts";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { Timeline } from "./Timeline.tsx";
import type {
  BlockCommentView,
  BlockView,
  BranchInfo,
  GraphCardView,
  HistoryItem,
  LlmCallInfo,
  ModelInfo,
  PointerView,
  RetryNotice,
  TurnDetailResp,
} from "./types.ts";
import { ConfirmDialog, EmptyState, ModalDialog, SkeletonLines, Spinner, useImeGuard } from "./ui.tsx";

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
  onClose,
}: {
  card: GraphCardView | null;
  branch: BranchInfo | null;
  callsById: Map<string, LlmCallInfo>;
  activeModel?: ModelInfo;
  retryNotice: RetryNotice | null;
  nodeNameById?: Map<string, string>;
  multiNode?: boolean;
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
      case "context_snapshot":
        return t("Context snapshot");
      case "checkpoint":
        return t("Checkpoint");
      default:
        return card.card_id;
    }
  })();

  const extractFullText = (c: GraphCardView): string => {
    const p = c.payload || {};
    if (typeof p.text === "string" && p.text) return p.text;
    if (typeof p.summary === "string" && p.summary) return p.summary;
    if (Array.isArray(p.content)) {
      const parts: string[] = [];
      for (const blk of p.content as Array<{ text?: unknown; type?: unknown; attachment_id?: unknown }>) {
        if (typeof blk?.text === "string") parts.push(blk.text);
        else if (typeof blk?.attachment_id === "string") {
          parts.push(`[${String(blk.type || "media")}: ${blk.attachment_id}]`);
        }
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
        </div>
        <div class="row gap-1">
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
            <pre class="canvas-detail-pre">{extractFullText(card) || t("(empty)")}</pre>
          </div>
        </div>
      ) : null}
    </ModalDialog>
  );
}

export function NodeCommentsModal({
  node,
  onChanged,
  onToast,
  onClose,
}: {
  node: BlockView | null;
  onChanged: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
  onClose: () => void;
}) {
  const { t } = useI18n();
  const ime = useImeGuard();
  const [comments, setComments] = useState<BlockCommentView[]>([]);
  const [loading, setLoading] = useState(false);
  const [body, setBody] = useState("");
  const [posting, setPosting] = useState(false);
  const [pendingDelId, setPendingDelId] = useState<string | null>(null);

  const load = async (bid: string) => {
    setLoading(true);
    try {
      const res = await apiFetch<{ comments: BlockCommentView[] }>(
        `/blocks/${encodeURIComponent(bid)}/comments`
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
      await apiFetch(`/blocks/${encodeURIComponent(node.id)}/comments`, {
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
      closeOnBackdrop={!body.trim()}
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
              {posting && <Spinner size={12} />}
              <span>{posting ? t("Posting…") : t("Post comment")}</span>
            </button>
          </div>
          {loading ? (
            <SkeletonLines rows={3} compact />
          ) : comments.length === 0 ? (
            <EmptyState compact icon="message" title={t("No comments yet.")} />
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
                          await apiFetch(`/blocks/comments/${encodeURIComponent(c.id)}`, {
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
                        aria-label={t("Delete")}
                        title={t("Delete")}
                        onClick={() => setPendingDelId(c.id)}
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
      <ConfirmDialog
        open={Boolean(pendingDelId)}
        title={t("Delete comment?")}
        description={t("This comment will be permanently removed.")}
        confirmLabel={t("Delete")}
        danger
        onConfirm={async () => {
          const cid = pendingDelId;
          if (!cid) return;
          try {
            await apiFetch(`/blocks/comments/${encodeURIComponent(cid)}`, { method: "DELETE" });
            setPendingDelId(null);
            onChanged();
            if (node) await load(node.id);
          } catch (e) {
            setPendingDelId(null);
            onToast(errorMessage(e), "danger");
          }
        }}
        onCancel={() => setPendingDelId(null)}
      />
    </ModalDialog>
  );
}

export function PointerInspectorModal({
  pointerId,
  onJumpToBlock,
  onChanged,
  onToast,
  onClose,
}: {
  pointerId: string | null;
  onJumpToBlock?: (blockId: string) => void;
  onChanged: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
  onClose: () => void;
}) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const [ptr, setPtr] = useState<PointerView | null>(null);
  const [loading, setLoading] = useState(false);
  const [mutating, setMutating] = useState(false);

  useEffect(() => {
    if (!pointerId) {
      setPtr(null);
      return;
    }
    let alive = true;
    setLoading(true);
    apiFetch<PointerView>(`/pointers/${encodeURIComponent(pointerId)}`)
      .then((res) => {
        if (alive) setPtr(res);
      })
      .catch((e) => {
        if (alive) onToast(errorMessage(e), "danger");
      })
      .finally(() => {
        if (alive) setLoading(false);
      });
    return () => {
      alive = false;
    };
  }, [pointerId]);

  const toggleMute = async () => {
    if (!ptr || mutating) return;
    setMutating(true);
    try {
      const updated = await apiFetch<PointerView>(`/pointers/${encodeURIComponent(ptr.id)}`, {
        method: "PATCH",
        body: { watch_muted: !ptr.watch_muted },
      });
      setPtr(updated);
      onChanged();
      onToast(
        updated.watch_muted
          ? zh
            ? "已静音此指针的变更通知"
            : "Muted update notifications for this pointer"
          : zh
            ? "已恢复此指针的变更通知"
            : "Unmuted update notifications for this pointer",
        "ok"
      );
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setMutating(false);
    }
  };

  return (
    <ModalDialog
      open={Boolean(pointerId)}
      onClose={onClose}
      ariaLabel={zh ? "一次性指针快照" : "One-Shot Pointer Snapshot"}
      className="modal modal-compact"
    >
      <div class="modal-head">
        <div class="row gap-1 truncate" style="min-width:0">
          <Icon n="link" s={14} />
          <span class="modal-title truncate">
            {ptr ? ptr.target_title || ptr.target_block_id : zh ? "指针快照" : "Pointer Snapshot"}
          </span>
          {ptr && (
            <span class={`pill xs ${ptr.direction === "out" ? "pill-running" : ""}`}>
              {ptr.direction === "out" ? (zh ? "模型输出" : "OUT") : zh ? "输入引用" : "IN"}
            </span>
          )}
        </div>
        <button type="button" class="btn-icon btn-xs" aria-label={t("Close")} onClick={onClose}>
          <Icon n="x" s={14} />
        </button>
      </div>
      <div class="modal-body">
        {loading && !ptr ? (
          <SkeletonLines rows={4} compact />
        ) : ptr ? (
          <div class="tab-stack">
            <div class="row gap-2" style="flex-wrap:wrap">
              <span class="pill xs mono">{ptr.target_kind}</span>
              <span class="pill xs mono">{ptr.id}</span>
              {ptr.target_deleted ? (
                <span class="pill pill-failed xs">{zh ? "原块已删除（快照保底）" : "Target deleted (frozen)"}</span>
              ) : ptr.stale ? (
                <span class="pill pill-paused xs">{zh ? "原块已更新（有差异）" : "Live block changed (stale)"}</span>
              ) : (
                <span class="pill xs">{zh ? "与最新一致" : "Up to date"}</span>
              )}
            </div>

            <div class="row gap-2" style="justify-content:space-between;flex-wrap:wrap">
              <button
                type="button"
                class="btn-ghost btn-xs"
                disabled={mutating}
                onClick={() => void toggleMute()}
              >
                <Icon n={ptr.watch_muted ? "eyeOff" : "eye"} s={12} />
                <span>
                  {ptr.watch_muted
                    ? zh
                      ? "已静音变更通知（点击恢复）"
                      : "Notifications muted (click to resume)"
                    : zh
                      ? "静音后续变更通知"
                      : "Mute change notifications"}
                </span>
              </button>
              {!ptr.target_deleted && onJumpToBlock && (
                <button
                  type="button"
                  class="btn-primary btn-xs"
                  onClick={() => {
                    onJumpToBlock(ptr.target_block_id);
                    onClose();
                  }}
                >
                  <Icon n="crosshair" s={12} />
                  <span>{zh ? "定位实时块" : "Locate Live Block"}</span>
                </button>
              )}
            </div>

            <div class="xs muted">
              {zh ? "冻结时刻的快照内容：" : "Frozen snapshot at link time:"}
            </div>
            <pre class="canvas-detail-pre" style="max-height:320px">
              {JSON.stringify(ptr.snapshot_payload || {}, null, 2)}
            </pre>
          </div>
        ) : null}
      </div>
    </ModalDialog>
  );
}
