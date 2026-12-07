import { useEffect, useState } from "preact/hooks";
import { apiFetch, errorMessage, makeIdempotencyKey } from "./api.ts";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { Timeline } from "./Timeline.tsx";
import type {
  ContentBlock,
  GraphCardView,
  HistoryItem,
  LlmCallInfo,
  ModelInfo,
  RetryNotice,
  SessionInfo,
  TurnDetailResp,
} from "./types.ts";
import { InlineConfirm, ModalDialog, useImeGuard } from "./ui.tsx";

const EMPTY_SET = new Set<string>();
const NOOP = () => {};

export interface PromptModalState {
  parentNodeIds: string[];
  dropPos?: { x: number; y: number };
}

export type BlockModalTarget =
  | {
      mode: "create";
      kind: "system_block" | "content_block";
      x: number;
      y: number;
    }
  | {
      mode: "edit";
      kind: "system_block" | "content_block";
      card: GraphCardView;
    };

export function CanvasPromptModal({
  modal,
  sessionId,
  runNode,
  cardByHeadNode,
  persistLayout,
  onClose,
  onSubmitted,
  onToast,
}: {
  modal: PromptModalState | null;
  sessionId: string;
  runNode: string;
  cardByHeadNode: Map<string, GraphCardView>;
  persistLayout: (entries: Array<{ node_id: string; x: number; y: number }>, silent?: boolean) => Promise<void>;
  onClose: () => void;
  onSubmitted: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}) {
  const { t } = useI18n();
  const ime = useImeGuard();
  const [text, setText] = useState("");
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (modal) setText("");
  }, [modal]);

  const submit = async (runAfter: boolean) => {
    if (!modal || !text.trim() || busy) return;
    setBusy(true);
    try {
      const res = await apiFetch<{ id: string; node_id?: string }>(
        `/sessions/${encodeURIComponent(sessionId)}/messages`,
        {
          method: "POST",
          headers: { "Idempotency-Key": makeIdempotencyKey() },
          body: {
            content: [{ type: "text", text: text.trim() }],
            parent_ids: modal.parentNodeIds,
          },
        }
      );
      if (res.node_id && modal.dropPos) {
        await persistLayout([{ node_id: res.node_id, x: modal.dropPos.x, y: modal.dropPos.y }], true);
      }
      if (runAfter) {
        await apiFetch(`/sessions/${encodeURIComponent(sessionId)}/run`, {
          method: "PUT",
          ...(runNode ? { body: { node: runNode } } : {}),
        });
      }
      setText("");
      onSubmitted();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setBusy(false);
    }
  };

  return (
    <ModalDialog
      open={Boolean(modal)}
      onClose={() => !busy && onClose()}
      ariaLabel={modal && modal.parentNodeIds.length > 1 ? t("Merge branches") : t("Follow-up from this node")}
      className="modal modal-compact"
    >
      <div class="modal-head">
        <span class="modal-title">
          {modal && modal.parentNodeIds.length > 1 ? t("Merge branches") : t("Follow-up from this node")}
        </span>
        <button type="button" class="btn-icon btn-xs" aria-label={t("Close")} onClick={() => !busy && onClose()}>
          <Icon n="x" s={14} />
        </button>
      </div>
      <div class="modal-body">
        {modal && (
          <div class="tab-stack">
            <div class="canvas-modal-parents">
              {modal.parentNodeIds.map((nid, idx) => {
                const c = cardByHeadNode.get(nid);
                return (
                  <span
                    key={nid}
                    class={`pill ${idx === 0 ? "pill-running" : ""}`}
                    title={idx === 0 ? t("Primary parent (keeps prompt cache)") : t("Secondary parent")}
                  >
                    {idx === 0 ? t("Primary") : `${t("Secondary")} #${idx + 1}`} ·{" "}
                    <span class="mono">{c?.title || c?.user_preview?.slice(0, 22) || nid.slice(0, 10)}</span>
                  </span>
                );
              })}
            </div>
            <textarea
              class="canvas-textarea"
              rows={4}
              autoFocus
              placeholder={t("Write your follow-up or merge prompt…")}
              value={text}
              onCompositionStart={ime.onCompositionStart}
              onCompositionEnd={ime.onCompositionEnd}
              onInput={(e) => setText(e.currentTarget.value)}
              onKeyDown={(e) => {
                if ((e.metaKey || e.ctrlKey) && e.key === "Enter" && !ime.isImeEnter(e)) {
                  e.preventDefault();
                  void submit(true);
                }
              }}
            />
            <div class="row" style="justify-content:flex-end;gap:8px">
              <button
                type="button"
                class="btn-ghost btn-sm"
                disabled={busy || !text.trim()}
                onClick={() => void submit(false)}
              >
                {t("Queue only")}
              </button>
              <button
                type="button"
                class="btn-primary btn-sm"
                disabled={busy || !text.trim()}
                onClick={() => void submit(true)}
              >
                <Icon n="play" s={12} />
                <span>{busy ? t("Sending…") : t("Send & Run")}</span>
              </button>
            </div>
          </div>
        )}
      </div>
    </ModalDialog>
  );
}

export function CanvasBlockModal({
  target,
  sessionId,
  onClose,
  onChanged,
  onToast,
}: {
  target: BlockModalTarget | null;
  sessionId: string;
  onClose: () => void;
  onChanged: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}) {
  const { t } = useI18n();
  const [title, setTitle] = useState("");
  const [text, setText] = useState("");
  const [attachments, setAttachments] = useState<Array<{ type: string; attachment_id: string }>>([]);
  const [busy, setBusy] = useState(false);
  const [uploading, setUploading] = useState(false);
  const [confirmDelete, setConfirmDelete] = useState(false);

  useEffect(() => {
    if (!target) return;
    setConfirmDelete(false);
    if (target.mode === "create") {
      setTitle("");
      setText("");
      setAttachments([]);
      return;
    }
    const card = target.card;
    const p = card.payload || {};
    setTitle(typeof p.title === "string" ? p.title : card.title || "");
    const nextAttachments: Array<{ type: string; attachment_id: string }> = [];
    if (target.kind === "system_block") {
      setText(typeof p.text === "string" ? p.text : card.text_preview || "");
    } else if (Array.isArray(p.content)) {
      const texts: string[] = [];
      for (const blk of p.content as ContentBlock[]) {
        if (blk && typeof blk === "object") {
          if (typeof blk.text === "string") texts.push(blk.text);
          else if (typeof blk.attachment_id === "string" && typeof blk.type === "string") {
            nextAttachments.push({ type: blk.type, attachment_id: blk.attachment_id });
          }
        }
      }
      setText(texts.join("\n\n"));
    } else {
      setText("");
    }
    setAttachments(nextAttachments);
  }, [target]);

  const uploadMedia = async (files: FileList | null) => {
    if (!files || !target) return;
    const valid = Array.from(files).filter((f) => /^(image|audio|video)\//.test(f.type));
    if (valid.length === 0) {
      onToast(t("Only image, audio, or video files are supported."), "danger");
      return;
    }
    setUploading(true);
    try {
      const added: Array<{ type: string; attachment_id: string }> = [];
      for (const file of valid) {
        const res = await apiFetch<{ id: string }>("/attachments", {
          method: "POST",
          headers: { "Content-Type": file.type },
          body: file,
        });
        const kind = file.type.startsWith("image/")
          ? "image"
          : file.type.startsWith("audio/")
            ? "audio"
            : "video";
        added.push({ type: kind, attachment_id: res.id });
      }
      setAttachments((prev) => [...prev, ...added]);
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setUploading(false);
    }
  };

  const save = async () => {
    if (!target || busy) return;
    const payload =
      target.kind === "system_block"
        ? { title: title.trim(), text }
        : {
            title: title.trim(),
            content: [...(text.trim() ? [{ type: "text", text }] : []), ...attachments],
          };
    setBusy(true);
    try {
      if (target.mode === "create") {
        await apiFetch(`/sessions/${encodeURIComponent(sessionId)}/graph/nodes`, {
          method: "POST",
          body: {
            kind: target.kind,
            payload,
            x: target.x,
            y: target.y,
          },
        });
      } else {
        await apiFetch(
          `/sessions/${encodeURIComponent(sessionId)}/graph/nodes/${encodeURIComponent(target.card.root_node_id)}`,
          {
            method: "PATCH",
            body: { payload },
          }
        );
      }
      onClose();
      onToast(t("Block saved"), "ok");
      onChanged();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setBusy(false);
    }
  };

  const remove = async () => {
    if (!target || target.mode !== "edit" || busy) return;
    setBusy(true);
    try {
      await apiFetch(
        `/sessions/${encodeURIComponent(sessionId)}/graph/nodes/${encodeURIComponent(target.card.root_node_id)}`,
        { method: "DELETE" }
      );
      onClose();
      onToast(t("Block deleted"), "ok");
      onChanged();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setBusy(false);
    }
  };

  return (
    <ModalDialog
      open={Boolean(target)}
      onClose={() => !busy && onClose()}
      ariaLabel={target?.mode === "edit" ? t("Edit block") : t("Add system block")}
      className="modal modal-compact"
    >
      <div class="modal-head">
        <span class="modal-title">
          {target?.mode === "edit"
            ? t("Edit block")
            : target?.kind === "system_block"
              ? t("Add system block")
              : t("Add content block")}
        </span>
        <button type="button" class="btn-icon btn-xs" onClick={() => !busy && onClose()}>
          <Icon n="x" s={14} />
        </button>
      </div>
      <div class="modal-body">
        {target && (
          <div class="tab-stack">
            <label class="field">
              <span>{t("Title (optional)")}</span>
              <input type="text" value={title} onInput={(e) => setTitle(e.currentTarget.value)} />
            </label>
            <label class="field">
              <span>{t("Block content")}</span>
              <textarea
                class="canvas-textarea"
                rows={8}
                value={text}
                onInput={(e) => setText(e.currentTarget.value)}
              />
            </label>
            {target.kind === "content_block" && (
              <div class="tab-stack" style="gap:6px">
                <div class="row" style="justify-content:space-between;align-items:center">
                  <span class="small muted">
                    {t("Attachments")} ({attachments.length})
                  </span>
                  <label class="btn-ghost btn-xs" style="cursor:pointer">
                    <Icon n="plus" s={12} />
                    <span>{uploading ? t("Uploading…") : t("Add media")}</span>
                    <input
                      type="file"
                      accept="image/*,audio/*,video/*"
                      multiple
                      style="display:none"
                      disabled={uploading}
                      onChange={(e) => {
                        void uploadMedia(e.currentTarget.files);
                        e.currentTarget.value = "";
                      }}
                    />
                  </label>
                </div>
                {attachments.length > 0 && (
                  <div class="row gap-1" style="flex-wrap:wrap">
                    {attachments.map((att, idx) => (
                      <span key={`${att.attachment_id}-${idx}`} class="pill mono xs">
                        {att.type}:{att.attachment_id.slice(0, 12)}
                        <button
                          type="button"
                          class="btn-icon btn-xs"
                          onClick={() => setAttachments((prev) => prev.filter((_, j) => j !== idx))}
                        >
                          <Icon n="x" s={10} />
                        </button>
                      </span>
                    ))}
                  </div>
                )}
              </div>
            )}
            <div class="row" style="justify-content:space-between;align-items:center;gap:8px">
              <div>
                {target.mode === "edit" &&
                  (confirmDelete ? (
                    <InlineConfirm
                      confirmLabel={t("Delete")}
                      cancelLabel={t("Cancel")}
                      disabled={busy}
                      onConfirm={() => void remove()}
                      onCancel={() => setConfirmDelete(false)}
                    />
                  ) : (
                    <button
                      type="button"
                      class="btn-ghost btn-sm"
                      disabled={busy}
                      onClick={() => setConfirmDelete(true)}
                    >
                      <Icon n="trash" s={13} />
                      <span>{t("Delete")}</span>
                    </button>
                  ))}
              </div>
              <div class="row gap-1">
                <button type="button" class="btn-ghost btn-sm" onClick={() => !busy && onClose()}>
                  {t("Cancel")}
                </button>
                <button
                  type="button"
                  class="btn-primary btn-sm"
                  disabled={busy || uploading}
                  onClick={() => void save()}
                >
                  {target.mode === "create" ? t("Create") : t("Save")}
                </button>
              </div>
            </div>
          </div>
        )}
      </div>
    </ModalDialog>
  );
}

export function CanvasTurnDetailModal({
  card,
  session,
  isBusy,
  callsById,
  activeModel,
  retryNotice,
  nodeNameById,
  multiNode,
  onClose,
  onFollowUp,
  onOpenInChat,
}: {
  card: GraphCardView | null;
  session: SessionInfo;
  isBusy: boolean;
  callsById: Map<string, LlmCallInfo>;
  activeModel?: ModelInfo;
  retryNotice: RetryNotice | null;
  nodeNameById?: Map<string, string>;
  multiNode?: boolean;
  onClose: () => void;
  onFollowUp: (headNodeId: string) => void;
  onOpenInChat: (headNodeId: string) => void;
}) {
  const { t } = useI18n();
  const [data, setData] = useState<TurnDetailResp | null>(null);
  const [loading, setLoading] = useState(false);
  const [err, setErr] = useState("");

  useEffect(() => {
    if (!card) return;
    const ctrl = new AbortController();
    setData(null);
    setErr("");
    setLoading(true);
    void apiFetch<TurnDetailResp>(
      `/sessions/${encodeURIComponent(session.id)}/graph/turns/${encodeURIComponent(card.card_id)}`,
      { signal: ctrl.signal }
    )
      .then((resp) => {
        if (!ctrl.signal.aborted) setData(resp);
      })
      .catch((e) => {
        if (!ctrl.signal.aborted) setErr(errorMessage(e));
      })
      .finally(() => {
        if (!ctrl.signal.aborted) setLoading(false);
      });
    return () => ctrl.abort();
  }, [session.id, card]);

  const items: HistoryItem[] = data?.items ?? [];
  const isLive = Boolean(card) && card?.head_node_id === session.active_head && isBusy;

  return (
    <ModalDialog
      open={Boolean(card)}
      onClose={onClose}
      ariaLabel={t("Turn details")}
      className="modal canvas-detail-modal"
    >
      <div class="modal-head">
        <div class="row gap-1 truncate">
          <span class="modal-title">{t("Turn details")}</span>
          {card && <span class="mono xs muted">{card.head_node_id.slice(0, 14)}</span>}
        </div>
        <div class="row gap-1">
          {card && !isBusy && (
            <button
              type="button"
              class="btn-ghost btn-xs"
              onClick={() => onFollowUp(card.head_node_id)}
            >
              <Icon n="plus" s={12} />
              <span>{t("Follow up")}</span>
            </button>
          )}
          {card && (
            <button
              type="button"
              class="btn-ghost btn-xs"
              onClick={() => onOpenInChat(card.head_node_id)}
            >
              <Icon n="chat" s={12} />
              <span>{t("Chat")}</span>
            </button>
          )}
          <button type="button" class="btn-icon btn-xs" onClick={onClose}>
            <Icon n="x" s={14} />
          </button>
        </div>
      </div>
      <div class="modal-body canvas-detail-body">
        {loading && (
          <div class="muted" style="padding:16px">
            {t("Loading…")}
          </div>
        )}
        {!loading && err && <div class="err-inline">{err}</div>}
        {!loading && !err && items.length === 0 && (
          <div class="muted" style="padding:16px">
            {t("No items in this turn.")}
          </div>
        )}
        {!loading && !err && items.length > 0 && (
          <Timeline
            session={session}
            items={items}
            hasMore={false}
            loadingMore={false}
            queuedIds={EMPTY_SET}
            liveDraft={isLive}
            retryNotice={isLive ? retryNotice : null}
            callsById={callsById}
            activeModel={activeModel}
            effortLabel={session.reasoning_effort}
            nodeNameById={nodeNameById}
            multiNode={multiNode}
            onLoadMore={NOOP}
            onWithdraw={NOOP}
          />
        )}
      </div>
    </ModalDialog>
  );
}

export function CanvasCheckpointModal({
  card,
  onClose,
  onRecallInChat,
}: {
  card: GraphCardView | null;
  onClose: () => void;
  onRecallInChat: () => void;
}) {
  const { t } = useI18n();

  return (
    <ModalDialog
      open={Boolean(card)}
      onClose={onClose}
      ariaLabel={t("Checkpoint")}
      className="modal modal-compact"
    >
      <div class="modal-head">
        <span class="modal-title">{card?.title || t("Checkpoint")}</span>
        <div class="row gap-1">
          <button type="button" class="btn-ghost btn-xs" onClick={onRecallInChat}>
            <Icon n="chat" s={12} />
            <span>{t("Recall in chat")}</span>
          </button>
          <button type="button" class="btn-icon btn-xs" onClick={onClose}>
            <Icon n="x" s={14} />
          </button>
        </div>
      </div>
      <div class="modal-body">
        <pre class="code-box" style="white-space:pre-wrap;max-height:60vh;overflow:auto">
          {typeof card?.payload?.summary === "string"
            ? card.payload.summary
            : card?.text_preview || "—"}
        </pre>
      </div>
    </ModalDialog>
  );
}
