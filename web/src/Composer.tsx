import type { TargetedClipboardEvent, TargetedDragEvent, TargetedKeyboardEvent } from "preact";
import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import { formatCost, formatTokens, totalCallTokens, totalInputTokens } from "./api.ts";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type {
  ActiveTask,
  CallsSummary,
  ComposerDraft,
  ModelInfo,
  ProviderInfo,
  SessionInfo,
} from "./types.ts";
import { MenuSelect, useImeGuard } from "./ui.tsx";
import type { MenuSelectOption } from "./ui.tsx";

function formatRem(sec: number | null | undefined): string {
  if (sec == null) return "";
  if (sec < 60) return `${sec}s`;
  if (sec < 3600) return `${Math.floor(sec / 60)}m`;
  return `${Math.floor(sec / 3600)}h${Math.floor((sec % 3600) / 60)}m`;
}

export interface ClusterNodeOption {
  id: string;
  name: string;
  online: boolean;
  isSelf: boolean;
}

export interface ComposerProps {
  session: SessionInfo;
  providers: ProviderInfo[];
  models: ModelInfo[];
  draft: ComposerDraft;
  uploading: boolean;
  sending: boolean;
  tasks: ActiveTask[];
  tasksOpen: boolean;
  onToggleTasksOpen: (open: boolean) => void;
  queuedCount: number;
  summary: CallsSummary | null;
  clusterNodes?: ClusterNodeOption[];
  runNode?: string;
  onChangeRunNode?: (sid: string, node: string) => void;
  onChangeText: (sid: string, text: string) => void;
  onUploadFiles: (sid: string, files: FileList | null) => void;
  onRemoveAttachment: (sid: string, aid: string) => void;
  onSubmit: (sid: string, startRun: boolean) => void;
  onPause: (mode: "soft" | "hard") => void;
  onKillTask: (tid: string) => void;
  onPatchSession: (
    sid: string,
    patch: Partial<Pick<SessionInfo, "model_id" | "reasoning_effort">>
  ) => void;
  onOpenUsage: (sid: string) => void;
  onOpenModels?: () => void;
}

const RING_CIRCUMFERENCE = 2 * Math.PI * 5.5;

export function Composer({
  session,
  providers,
  models,
  draft,
  uploading,
  sending,
  tasks,
  tasksOpen,
  onToggleTasksOpen,
  queuedCount,
  summary,
  clusterNodes = [],
  runNode = "",
  onChangeRunNode,
  onChangeText,
  onUploadFiles,
  onRemoveAttachment,
  onSubmit,
  onPause,
  onKillTask,
  onPatchSession,
  onOpenUsage,
  onOpenModels,
}: ComposerProps) {
  const { t } = useI18n();
  const [dragging, setDragging] = useState(false);
  const dragDepthRef = useRef(0);
  const fileRef = useRef<HTMLInputElement>(null);
  const taRef = useRef<HTMLTextAreaElement>(null);
  const tasksAnchorRef = useRef<HTMLDivElement>(null);
  const ime = useImeGuard();

  const running = session.status === "running" || session.status === "pausing";
  const text = draft.text || "";
  const attachments = draft.attachments || [];
  const error = draft.error || "";
  const hasPayload = Boolean(text.trim() || attachments.length > 0);
  const busy = uploading || sending;

  const availableModels = useMemo(
    () => models.filter((m) => !m.archived_at && !m.provider_archived_at),
    [models]
  );
  const activeProviders = useMemo(
    () => providers.filter((p) => !p.archived_at),
    [providers]
  );
  const currentModel = models.find((m) => m.id === session.model_id);
  const efforts = currentModel?.reasoning_efforts || [];
  const ctxLimit = currentModel?.context_window_tokens;
  const lastIn = summary?.last_input_tokens;
  const ctxPct =
    lastIn != null && ctxLimit ? Math.min(100, Math.round((lastIn / ctxLimit) * 100)) : null;
  const totalTokens = totalCallTokens(summary);
  const totalInput = totalInputTokens(summary);
  const cachePct =
    totalInput > 0 && summary ? Math.round((summary.cache_read_tokens / totalInput) * 100) : null;
  const ringLevel = ctxPct == null ? "" : ctxPct >= 90 ? "danger" : ctxPct >= 75 ? "warn" : "";

  useEffect(() => {
    dragDepthRef.current = 0;
    setDragging(false);
  }, [session.id]);

  useEffect(() => {
    if (!tasksOpen) return;
    const onDown = (e: MouseEvent) => {
      if (tasksAnchorRef.current && !tasksAnchorRef.current.contains(e.target as Node)) {
        onToggleTasksOpen(false);
      }
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") onToggleTasksOpen(false);
    };
    document.addEventListener("mousedown", onDown);
    document.addEventListener("keydown", onKey);
    return () => {
      document.removeEventListener("mousedown", onDown);
      document.removeEventListener("keydown", onKey);
    };
  }, [tasksOpen, onToggleTasksOpen]);

  useLayoutEffect(() => {
    const el = taRef.current;
    if (!el) return;
    el.style.height = "auto";
    el.style.height = `${Math.min(el.scrollHeight, 200)}px`;
  }, [session.id, text]);

  const nodeOptions = useMemo<MenuSelectOption[]>(
    () =>
      clusterNodes.map((n) => ({
        value: n.isSelf ? "" : n.id,
        label: n.isSelf ? `${t("This node")} (${n.name})` : n.name,
        sublabel: !n.online ? t("Offline") : undefined,
        dot: n.isSelf ? "self" : n.online ? "online" : "offline",
        disabled: !n.online,
      })),
    [clusterNodes, t]
  );

  const selectedNodeValue = session.runner_node_id
    ? session.runner_node_id === clusterNodes.find((n) => n.isSelf)?.id
      ? ""
      : session.runner_node_id
    : runNode;
  const nodeLocked = running || Boolean(session.runner_node_id);

  const modelOptions = useMemo<MenuSelectOption[]>(() => {
    const provById = new Map(activeProviders.map((p) => [p.id, p.name]));
    const useGroups = activeProviders.length > 1;
    const opts: MenuSelectOption[] = [];
    if (useGroups) {
      for (const p of activeProviders) {
        for (const m of availableModels) {
          if (m.provider_id !== p.id) continue;
          opts.push({
            value: m.id,
            label: m.model_key,
            group: p.name,
            sublabel: m.context_window_tokens ? `${formatTokens(m.context_window_tokens)} ${t("ctx")}` : undefined,
          });
        }
      }
    } else {
      for (const m of availableModels) {
        opts.push({
          value: m.id,
          label: m.model_key,
          sublabel: m.context_window_tokens
            ? `${formatTokens(m.context_window_tokens)} ${t("ctx")}`
            : provById.get(m.provider_id),
        });
      }
    }
    if (currentModel && (currentModel.archived_at || currentModel.provider_archived_at)) {
      opts.push({
        value: currentModel.id,
        label: `${currentModel.model_key} (${t("archived")})`,
      });
    }
    return opts;
  }, [activeProviders, availableModels, currentModel, t]);

  const effortOptions = useMemo<MenuSelectOption[]>(
    () => [
      { value: "", label: t("auto") },
      ...efforts.map((ef) => ({ value: ef, label: ef })),
    ],
    [efforts, t]
  );

  const effortValue = session.reasoning_effort ?? "";
  const effortIncompatible =
    Boolean(effortValue) && efforts.length > 0 && !efforts.includes(effortValue);

  const onKeyDown = (e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
    if (ime.isImeEnter(e)) return;
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      if (hasPayload && !busy) onSubmit(session.id, !running);
    }
  };

  const onPaste = (e: TargetedClipboardEvent<HTMLTextAreaElement>) => {
    const files = e.clipboardData?.files;
    if (files?.length) onUploadFiles(session.id, files);
  };

  const onDragEnter = (e: TargetedDragEvent<HTMLDivElement>) => {
    if (!e.dataTransfer?.types?.includes("Files")) return;
    e.preventDefault();
    dragDepthRef.current += 1;
    setDragging(true);
  };

  const onDragLeave = (e: TargetedDragEvent<HTMLDivElement>) => {
    if (dragDepthRef.current === 0) return;
    e.preventDefault();
    dragDepthRef.current = Math.max(0, dragDepthRef.current - 1);
    if (dragDepthRef.current === 0) setDragging(false);
  };

  const onDrop = (e: TargetedDragEvent<HTMLDivElement>) => {
    e.preventDefault();
    dragDepthRef.current = 0;
    setDragging(false);
    if (e.dataTransfer?.files?.length) onUploadFiles(session.id, e.dataTransfer.files);
  };

  const primaryTask = tasks[0];

  return (
    <div class="composer-wrap">
      {tasks.length > 0 && (
        <div class="tasks-anchor" ref={tasksAnchorRef}>
          {tasksOpen && (
            <div class="tasks-popover no-scrollbar" role="region" aria-label={t("active codemode")}>
              <div class="tasks-list">
                {tasks.map((task) => (
                  <div key={task.id} class="task-row">
                    <div class="task-row-head">
                      <span class="mono small">{task.id}</span>
                      {task.label && <span class="small">{task.label}</span>}
                      <span class="pill">{task.delivery}</span>
                      {task.remaining_seconds != null && (
                        <span class="pill mono task-ttl">
                          <Icon n="clock" s={11} />
                          <span>{formatRem(task.remaining_seconds)}</span>
                        </span>
                      )}
                      <button
                        type="button"
                        class="btn-danger btn-xs"
                        disabled={task.state === "stopping"}
                        onClick={() => onKillTask(task.id)}
                      >
                        <Icon n="stop" s={11} />
                        <span>{task.state === "stopping" ? t("Stopping…") : t("Kill")}</span>
                      </button>
                    </div>
                    {task.running_commands?.map((c) => (
                      <div key={c.id} class="task-cmd">
                        <div class="mono muted xs">
                          {c.node ? `[${c.node}] ` : ""}$ {c.program}
                        </div>
                        {c.stdout && <pre class="code-box">{c.stdout}</pre>}
                        {c.stderr && <pre class="code-box err-text">{c.stderr}</pre>}
                      </div>
                    ))}
                    {task.console?.output && (
                      <div>
                        {task.console.truncated && (
                          <div class="muted xs">
                            {t("Console tail")} ({task.console.total_bytes || 0} B)
                          </div>
                        )}
                        <pre class="code-box">{task.console.output}</pre>
                      </div>
                    )}
                  </div>
                ))}
              </div>
            </div>
          )}

          <button
            type="button"
            class={`tasks-bar-head ${tasksOpen ? "is-open" : ""}`}
            aria-expanded={tasksOpen}
            onClick={() => onToggleTasksOpen(!tasksOpen)}
          >
            <span class="pulse-dot" />
            <span class="tasks-bar-count">
              {tasks.length} {t("active codemode")} {tasks.length === 1 ? t("task") : t("tasks")}
            </span>
            {primaryTask?.label && (
              <span class="muted truncate">{primaryTask.label}</span>
            )}
            {primaryTask?.remaining_seconds != null && (
              <span class="muted small mono" style="flex-shrink:0">
                {formatRem(primaryTask.remaining_seconds)}
              </span>
            )}
            <span class="card-spacer" />
            <span class="muted small" style="flex-shrink:0">
              {tasksOpen ? t("Hide") : t("Inspect")}
            </span>
            <Icon n="chevronDown" s={12} cls={`chev-flip ${tasksOpen ? "open" : ""}`} />
          </button>
        </div>
      )}

      {error && <div class="composer-err">{error}</div>}

      <div
        class={`composer-box ${dragging ? "dragging" : ""}`}
        onDragEnter={onDragEnter}
        onDragOver={(e) => e.preventDefault()}
        onDragLeave={onDragLeave}
        onDrop={onDrop}
      >
        {dragging && <div class="drop-overlay">{t("Drop image, audio, or video to attach")}</div>}

        {attachments.length > 0 && (
          <div class="attach-strip">
            {attachments.map((a) => (
              <div key={a.id} class="attach-chip">
                {a.preview ? (
                  <img src={a.preview} alt={a.name} />
                ) : (
                  <span class="attach-kind mono">{a.kind}</span>
                )}
                <span class="truncate">{a.name}</span>
                <button
                  type="button"
                  aria-label={`Remove ${a.name}`}
                  onClick={() => onRemoveAttachment(session.id, a.id)}
                >
                  <Icon n="x" s={12} />
                </button>
              </div>
            ))}
          </div>
        )}

        <textarea
          ref={taRef}
          class="no-scrollbar"
          rows={1}
          value={text}
          placeholder={
            running
              ? t("Steer running session (queues for next step)…")
              : t("Message MyGo… (Enter to send, Shift+Enter for newline)")
          }
          onCompositionStart={ime.onCompositionStart}
          onCompositionEnd={ime.onCompositionEnd}
          onInput={(e) => onChangeText(session.id, e.currentTarget.value)}
          onKeyDown={onKeyDown}
          onPaste={onPaste}
        />

        <div class="composer-actions">
          <div class="row gap-1 composer-left">
            <input
              ref={fileRef}
              type="file"
              accept="image/*,audio/*,video/*"
              multiple
              hidden
              onChange={(e) => {
                onUploadFiles(session.id, e.currentTarget.files);
                e.currentTarget.value = "";
              }}
            />
            <button
              type="button"
              class="composer-icon-btn"
              disabled={uploading}
              title={uploading ? t("Uploading…") : t("Add media")}
              aria-label={t("Add media")}
              onClick={() => fileRef.current?.click()}
            >
              <Icon n="plus" s={15} />
            </button>

            {queuedCount > 0 && (
              <span class="pill pill-queued">
                {queuedCount} {t("queued")}
              </span>
            )}

            {!running && hasPayload && (
              <button
                type="button"
                class="composer-chip-btn"
                disabled={busy}
                title={t("Add message to queue without starting a run")}
                onClick={() => onSubmit(session.id, false)}
              >
                {sending ? t("Sending…") : t("Queue")}
              </button>
            )}

            {running && (
              <>
                <button
                  type="button"
                  class="composer-chip-btn"
                  disabled={session.status === "pausing"}
                  title={t("Pause after the current step finishes")}
                  onClick={() => onPause("soft")}
                >
                  <Icon n="pause" s={12} />
                  <span>{session.status === "pausing" ? t("Pausing…") : t("Pause")}</span>
                </button>
                {hasPayload && (
                  <button
                    type="button"
                    class="composer-chip-btn danger"
                    title={t("Stop the active run immediately")}
                    onClick={() => onPause("hard")}
                  >
                    <Icon n="stop" s={11} />
                    <span>{t("Stop")}</span>
                  </button>
                )}
              </>
            )}
          </div>

          <div class="row gap-1 composer-right">
            {clusterNodes.length > 1 && (
              <MenuSelect
                compact
                placement="top"
                align="right"
                value={selectedNodeValue}
                options={nodeOptions}
                disabled={nodeLocked}
                title={nodeLocked ? t("Locked while running") : t("Execution Node")}
                ariaLabel={t("Execution Node")}
                emptyText={t("No options")}
                onChange={(val) => onChangeRunNode?.(session.id, val)}
              />
            )}

            <MenuSelect
              compact
              placement="top"
              align="right"
              value={session.model_id}
              options={modelOptions}
              placeholder={t("No available models")}
              title={t("Session Model")}
              ariaLabel={t("Session Model")}
              searchable={availableModels.length > 5}
              searchPlaceholder={t("Filter models…")}
              emptyText={t("No available models")}
              footerAction={
                onOpenModels
                  ? { label: t("Manage models…"), icon: "sliders", onClick: onOpenModels }
                  : undefined
              }
              onChange={(val) => {
                if (!val) return;
                onPatchSession(session.id, { model_id: val, reasoning_effort: null });
              }}
            />

            {efforts.length > 0 && (
              <MenuSelect
                compact
                placement="top"
                align="right"
                value={effortValue}
                options={effortOptions}
                fallbackLabel={
                  effortIncompatible ? `${effortValue} (${t("Incompatible")})` : undefined
                }
                fallbackMuted={effortIncompatible}
                title={t("Reasoning Effort")}
                ariaLabel={t("Reasoning Effort")}
                emptyText={t("No options")}
                onChange={(val) => onPatchSession(session.id, { reasoning_effort: val || null })}
              />
            )}

            {running && !hasPayload ? (
              <button
                type="button"
                class="send-circle stop"
                title={t("Stop the active run immediately")}
                aria-label={t("Stop")}
                onClick={() => onPause("hard")}
              >
                <Icon n="stop" s={13} />
              </button>
            ) : running ? (
              <button
                type="button"
                class="send-circle"
                disabled={busy}
                title={t("Queue message for the next step")}
                aria-label={t("Steer")}
                onClick={() => onSubmit(session.id, false)}
              >
                <Icon n="arrowUp" />
              </button>
            ) : hasPayload ? (
              <button
                type="button"
                class="send-circle"
                disabled={busy}
                title={t("Send & Run")}
                aria-label={t("Send & Run")}
                onClick={() => onSubmit(session.id, true)}
              >
                <Icon n="arrowUp" />
              </button>
            ) : (
              <button
                type="button"
                class="send-circle"
                disabled={busy || (session.status !== "paused" && queuedCount === 0)}
                title={session.status === "paused" ? t("Resume") : t("Run")}
                aria-label={session.status === "paused" ? t("Resume") : t("Run")}
                onClick={() => onSubmit(session.id, true)}
              >
                <Icon n="play" s={13} />
              </button>
            )}
          </div>
        </div>
      </div>

      {summary && summary.call_count > 0 && (
        <button type="button" class="telemetry-bar" onClick={() => onOpenUsage(session.id)}>
          <span>{summary.call_count} {t("calls")}</span>
          <span class="meta-div" aria-hidden="true" />
          <span class="row gap-1">
            <Icon n="database" s={12} />
            <span>{formatTokens(totalTokens)} tok</span>
            {cachePct != null && (
              <span class="muted">{t("cache hit")} {cachePct}%</span>
            )}
          </span>
          <span class="meta-div" aria-hidden="true" />
          <span class="mono">{formatCost(summary.cost_nano_usd)}</span>
          {ctxPct != null && (
            <>
              <span class="meta-div" aria-hidden="true" />
              <span class={`row gap-1 ${ringLevel}`}>
                <svg width="14" height="14" viewBox="0 0 14 14" class="ring-meter" aria-hidden="true">
                  <circle cx="7" cy="7" r="5.5" class="ring-track" />
                  <circle
                    cx="7"
                    cy="7"
                    r="5.5"
                    class={`ring-fill ${ringLevel}`}
                    stroke-dasharray={RING_CIRCUMFERENCE}
                    stroke-dashoffset={RING_CIRCUMFERENCE * (1 - ctxPct / 100)}
                  />
                </svg>
                <span class="mono">{ctxPct}%</span>
              </span>
            </>
          )}
        </button>
      )}
    </div>
  );
}
