import { listenWorkspace } from "../shared/eventsBus.ts";
import type { TargetedClipboardEvent, TargetedDragEvent, TargetedKeyboardEvent } from "preact";
import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import { PROXIED_NODE_ID } from "../api/http.ts";
import { errorMessage } from "../shared/errors.ts";
import { formatTokens } from "../shared/format.ts";
import { useI18n } from "../shared/i18n.ts";
import { Icon, type IconName } from "../ui/Icons.tsx";
import { SavePart } from "./MessagePart.tsx";
import { MenuSelect, Spinner, useImeGuard } from "../ui/ui.tsx";
import type { MenuSelectOption } from "../ui/ui.tsx";
import type {
  ActiveTask,
  BranchInfo,
  CallsSummary,
  ComposerAttachment,
  ComposerDraft,
  ComposerNodeRef,
  HistoryItem,
  LlmCallInfo,
  ModelInfo,
  ProviderInfo,
} from "../shared/types.ts";
import * as skillsApi from "../api/skills.ts";
import * as vfsApi from "../api/vfs.ts";
import { ComposerTasks } from "./ComposerTasks.tsx";
import { ComposerTelemetry } from "./ComposerTelemetry.tsx";

export interface ClusterNodeOption {
  id: string;
  name: string;
  online: boolean;
  isSelf: boolean;
}

interface MentionTrigger {
  kind: "/" | "@";
  start: number;
  end: number;
  query: string;
}

type MentionOption =
  | { kind: "skill"; key: string; name: string; subtitle: string }
  | { kind: "entry"; key: string; node: ComposerNodeRef; subtitle: string };

function detectMentionTrigger(text: string, caret: number): MentionTrigger | null {
  const safeCaret = Math.max(0, Math.min(caret, text.length));
  const before = text.slice(0, safeCaret);
  const m = /(?:^|[\s\n])([/@])([^\s\n]*)$/.exec(before);
  if (!m) return null;
  const sym = m[1] as "/" | "@";
  const query = m[2] || "";
  const start = safeCaret - query.length - 1;
  return { kind: sym, start, end: safeCaret, query };
}

function nodeRefIcon(kind: string): IconName {
  if (kind === "artifact") return "layout";
  if (kind === "doc") return "fileText";
  if (kind === "file") return "paperclip";
  if (kind === "dir") return "folder";
  if (kind.includes("pr")) return "gitPr";
  if (kind.includes("issue")) return "circleDot";
  return "box";
}

export interface ComposerProps {
  branch: BranchInfo;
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
  items?: HistoryItem[];
  callsById?: Map<string, LlmCallInfo>;

  clusterNodes?: ClusterNodeOption[];
  hostNodeId?: string;
  nodeNameById?: Map<string, string>;
  runNode?: string;
  onChangeRunNode?: (bid: string, node: string) => void;
  onChangeText: (bid: string, text: string) => void;
  onUploadFiles: (
    bid: string,
    files: FileList | File[] | null
  ) => Promise<ComposerAttachment[]> | void;
  onRemoveAttachment: (bid: string, aid: string) => void;
  onAttachNodeRef?: (bid: string, node: ComposerNodeRef) => void;
  onRemoveNodeRef?: (bid: string, nodeId: string) => void;
  onSubmit: (bid: string, startRun: boolean) => void;
  onPause: (mode: "soft" | "hard") => void;
  onKillTask: (tid: string) => void;
  onPatchBranch: (
    bid: string,
    patch: Partial<Pick<BranchInfo, "model_id" | "reasoning_effort" | "cache_ttl">>
  ) => void;
  onOpenUsage: (bid: string) => void;
  onOpenContextXRay?: () => void;
  onOpenModels?: () => void;
}

export function Composer({
  branch,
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
  items = [],
  callsById,

  clusterNodes = [],
  hostNodeId,

  runNode = "",
  onChangeRunNode,
  onChangeText,
  onUploadFiles,
  onRemoveAttachment,
  onAttachNodeRef,
  onRemoveNodeRef,
  onSubmit,
  onPause,
  onKillTask,
  onPatchBranch,
  onOpenUsage,
  onOpenContextXRay,
  onOpenModels,
}: ComposerProps) {
  const { locale, t } = useI18n();
  const [dragging, setDragging] = useState(false);
  const [caretPos, setCaretPos] = useState(0);

  const [dismissedSig, setDismissedSig] = useState("");
  const [mentionIdx, setMentionIdx] = useState(0);
  const [candidates, setCandidates] = useState<MentionOption[]>([]);
  const [mentionError, setMentionError] = useState("");
  const [mentionLoading, setMentionLoading] = useState(false);
  const dragDepthRef = useRef(0);
  const fileRef = useRef<HTMLInputElement>(null);
  const taRef = useRef<HTMLTextAreaElement>(null);
  const mentionBoxRef = useRef<HTMLDivElement>(null);
  const ime = useImeGuard();

  const running = branch.status === "running" || branch.status === "pausing";
  const text = draft.text || "";
  const attachments = draft.attachments || [];
  const nodeRefs = draft.nodeRefs || [];
  const error = draft.error || "";
  const hasPayload = Boolean(text.trim() || attachments.length > 0 || nodeRefs.length > 0);
  const busy = uploading || sending || branch.heads.length > 1;
  const hasUnansweredUserInput = useMemo(() => {
    const last = items.at(-1);
    return !!last && ["user", "external_event", "tool_result", "tool_call", "context_delta"].includes(last.kind);
  }, [items]);

  const mentionTrigger = useMemo(() => detectMentionTrigger(text, caretPos), [text, caretPos]);
  const triggerSig = mentionTrigger ? [branch.id, mentionTrigger.kind, mentionTrigger.start, mentionTrigger.query].join(":") : "";
  const mentionOpen = Boolean(mentionTrigger && triggerSig !== dismissedSig);
  const menuKind = mentionOpen ? mentionTrigger?.kind : undefined;
  useEffect(() => {
    if (!menuKind) return;
    let request: AbortController;
    const load = async () => {
      request?.abort();
      const ctrl = new AbortController();
      request = ctrl;
      setMentionLoading(true);
      setMentionError("");
      try {
        let options: MentionOption[];
        if (menuKind === "/") {
          const { skills } = await skillsApi.listVfsSkills({ signal: ctrl.signal });
          options = skills.map((s) => ({ kind: "skill", key: s.path, name: s.name, subtitle: s.description || s.path }));
        } else {
          const { entries } = await vfsApi.listVfsEntries({ recursive: true }, { signal: ctrl.signal });
          options = entries.flatMap((entry) => entry.entry_id ? [{ kind: "entry", key: entry.entry_id,
            node: { id: entry.entry_id, title: entry.name, kind: entry.entry_type }, subtitle: entry.path }] : []);
        }
        if (!ctrl.signal.aborted) setCandidates(options);
      } catch (err) {
        if (!ctrl.signal.aborted) setMentionError(errorMessage(err));
      } finally {
        if (!ctrl.signal.aborted) setMentionLoading(false);
      }
    };
    const invalidate = listenWorkspace((name, data) => {
      if (name === "resync" || (menuKind === "/" ? name === "skills.updated" : name === "workspace.changed" && data.directory_ids?.length)) void load();
    });
    setCandidates([]);
    void load();
    return () => { request.abort(); invalidate(); };
  }, [menuKind, branch.id]);

  const mentionOptions = useMemo(() => {
    const q = mentionTrigger?.query.toLowerCase() || "";
    return candidates.filter((c) => (menuKind === "/" ? c.kind === "skill" : c.kind === "entry") &&
      (!q || c.subtitle.toLowerCase().includes(q) || (c.kind === "entry" ? c.node.title : c.name).toLowerCase().includes(q))).slice(0, 18);
  }, [menuKind, candidates, mentionTrigger?.query]);
  useEffect(() => setMentionIdx(0), [triggerSig, mentionOptions.length]);
  useEffect(() => {
    if (!mentionOpen) return;
    const outside = (e: PointerEvent) => {
      if (!mentionBoxRef.current?.contains(e.target as Node) && e.target !== taRef.current) setDismissedSig(triggerSig);
    };
    document.addEventListener("pointerdown", outside);
    return () => document.removeEventListener("pointerdown", outside);
  }, [mentionOpen, triggerSig]);

  const replaceAtCaret = (start: number, end: number, insert: string) => {
    const el = taRef.current;
    onChangeText(branch.id, text.slice(0, start) + insert + text.slice(end));
    const pos = start + insert.length;
    setCaretPos(pos);
    setDismissedSig("");
    requestAnimationFrame(() => {
      if (!el || taRef.current !== el || el.dataset.branch !== branch.id) return;
      el.focus();
      el.setSelectionRange(pos, pos);
    });
  };
  const applyMentionOption = (opt: MentionOption) => {
    if (!mentionTrigger) return;
    if (opt.kind === "entry" && onAttachNodeRef) onAttachNodeRef(branch.id, opt.node);
    const inserted = opt.kind === "skill" ? "/" + opt.name + " " : onAttachNodeRef ? "" : "entry://" + opt.node.id + " ";
    replaceAtCaret(mentionTrigger.start, mentionTrigger.end, inserted);
  };
  const triggerAtMenu = () => {
    const el = taRef.current;
    const pos = el?.selectionStart ?? text.length;
    replaceAtCaret(pos, el?.selectionEnd ?? pos, pos && !/\s/.test(text[pos - 1]) ? " @" : "@");
  };

  const availableModels = useMemo(
    () => models.filter((m) => !m.archived_at && !m.provider_archived_at),
    [models]
  );
  const activeProviders = useMemo(
    () => providers.filter((p) => !p.archived_at),
    [providers]
  );
  const currentModel = models.find((m) => m.id === branch.model_id);
  const efforts = currentModel?.reasoning_efforts || [];
  const cacheTtls = currentModel?.cache_ttls || [];

  useEffect(() => {
    dragDepthRef.current = 0;
    setDragging(false);
    setCaretPos(0);
    setDismissedSig("");
    if (
      items.length === 0 &&
      typeof window !== "undefined" &&
      window.innerWidth > 768 &&
      !document.querySelector("dialog[open]")
    ) {
      requestAnimationFrame(() => taRef.current?.focus({ preventScroll: true }));
    }
  }, [branch.id]);

  useLayoutEffect(() => {
    const el = taRef.current;
    if (!el) return;
    el.style.height = "auto";
    el.style.height = `${Math.min(el.scrollHeight, 200)}px`;
  }, [branch.id, text]);

  const nodeOptions = useMemo<MenuSelectOption[]>(
    () =>
      clusterNodes.map((n) => ({
        value: n.isSelf ? "" : n.id,
        label: n.isSelf
          ? `${PROXIED_NODE_ID ? t("Current view") : t("This node")} (${n.name})`
          : n.name,
        sublabel: !n.online
          ? t("Offline")
          : PROXIED_NODE_ID && hostNodeId && n.id === hostNodeId
            ? t("Browser host")
            : undefined,
        dot: n.isSelf ? "self" : n.online ? "online" : "offline",
        disabled: !n.online,
      })),
    [clusterNodes, hostNodeId, t]
  );

  const selectedNodeValue = branch.runner_node_id
    ? branch.runner_node_id === clusterNodes.find((n) => n.isSelf)?.id
      ? ""
      : branch.runner_node_id
    : runNode;
  const nodeLocked = running || Boolean(branch.runner_node_id);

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

  const effortValue = branch.reasoning_effort ?? "";
  const effortIncompatible =
    Boolean(effortValue) && efforts.length > 0 && !efforts.includes(effortValue);

  const cacheTtlOptions = useMemo<MenuSelectOption[]>(
    () => [
      { value: "", label: t("auto") },
      ...cacheTtls.map((ttl) => ({ value: ttl, label: `TTL ${ttl}` })),
    ],
    [cacheTtls, t]
  );
  const cacheTtlValue = branch.cache_ttl ?? "";
  const cacheTtlIncompatible =
    Boolean(cacheTtlValue) && cacheTtls.length > 0 && !cacheTtls.includes(cacheTtlValue);

  const onKeyDown = (e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
    if (ime.isImeEnter(e)) return;
    if (mentionOpen) {
      if (e.key === "ArrowDown" && mentionOptions.length > 0) {
        e.preventDefault();
        setMentionIdx((i) => (i + 1) % mentionOptions.length);
        return;
      }
      if (e.key === "ArrowUp" && mentionOptions.length > 0) {
        e.preventDefault();
        setMentionIdx((i) => (i - 1 + mentionOptions.length) % mentionOptions.length);
        return;
      }
      if (e.key === "Escape") {
        e.preventDefault();
        setDismissedSig(triggerSig);
        return;
      }
      if ((e.key === "Enter" || e.key === "Tab") && !e.shiftKey && mentionOptions[mentionIdx]) {
        e.preventDefault();
        applyMentionOption(mentionOptions[mentionIdx]);
        return;
      }
    }
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      if (hasPayload && !busy) onSubmit(branch.id, !running);
    }
  };

  const onPaste = (e: TargetedClipboardEvent<HTMLTextAreaElement>) => {
    const files = e.clipboardData?.files;
    if (files?.length) {
      e.preventDefault();
      onUploadFiles(branch.id, files);
    }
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
    dragDepthRef.current = 0;
    setDragging(false);
    if (!e.defaultPrevented && e.dataTransfer?.files?.length) {
      e.preventDefault();
      onUploadFiles(branch.id, e.dataTransfer.files);
    }
  };

  return (
    <div class="composer-wrap">
      <ComposerTasks tasks={tasks} tasksOpen={tasksOpen} onToggleTasksOpen={onToggleTasksOpen} onKillTask={onKillTask} />

      {error && <div class="composer-err" role="alert">{error}</div>}

      <div
        class={`composer-box ${dragging ? "dragging" : ""}`}
        onDragEnter={onDragEnter}
        onDragOver={(e) => { if (e.dataTransfer?.types.includes("Files")) e.preventDefault(); }}
        onDragLeave={onDragLeave}
        onDrop={onDrop}
      >
        {dragging && (
          <div class="drop-overlay">
            {locale === "zh" ? "松开以添加附件" : "Drop to attach files"}
          </div>
        )}

        {mentionOpen && mentionTrigger && (
          <div
            ref={mentionBoxRef}
            class="mention-popover no-scrollbar"
            role="listbox"
            id={"mentions-" + branch.id}
            aria-label={mentionTrigger.kind === "/" ? t("Skills") : t("Files")}
          >
            <div class="mention-head"><span>{mentionTrigger.kind === "/" ? t("Skills") : t("Files")}</span><span class="muted xs">↑↓ ↵</span></div>
            {mentionError || !mentionOptions.length ? <div class="mention-empty muted small" role="status">
              {mentionError || (mentionLoading ? t("Loading…") : mentionTrigger.kind === "/" ? t("No matching skills") : t("No matching nodes or files"))}
            </div> : mentionOptions.map((opt, idx) => (
              <button key={opt.key} type="button" role="option" aria-selected={idx === mentionIdx}
                id={"mention-" + branch.id + "-" + idx} tabIndex={-1}
                class={"mention-item" + (idx === mentionIdx ? " is-active" : "")}
                onMouseEnter={() => setMentionIdx(idx)} onMouseDown={(e) => e.preventDefault()} onClick={() => applyMentionOption(opt)}>
                <span class="mention-ic"><Icon n={opt.kind === "skill" ? "bookOpen" : nodeRefIcon(opt.node.kind)} s={13} /></span>
                <span class="mention-body"><span class="mention-title truncate">{opt.kind === "skill" ? "/" + opt.name : opt.node.title}</span>
                  <span class="mention-sub truncate">{opt.subtitle}</span></span>
              </button>
            ))}
          </div>
        )}

        {(attachments.length > 0 || nodeRefs.length > 0) && (
          <div class="attach-strip">
            {nodeRefs.map((nr) => (
              <div key={nr.id} class="attach-chip is-node-ref" title={nr.title}>
                <Icon n={nodeRefIcon(nr.kind)} s={12} />
                <span class="truncate">{nr.title}</span>
                <button
                  type="button"
                  aria-label={`${t("Remove reference")} ${nr.title}`}
                  onClick={() => onRemoveNodeRef?.(branch.id, nr.id)}
                >
                  <Icon n="x" s={12} />
                </button>
              </div>
            ))}
            {attachments.map((a) => (
              <div key={a.id} class="attach-chip">
                {a.preview ? (
                  <img src={a.preview} alt={a.name} />
                ) : (
                  <span class="attach-kind mono">{a.kind}</span>
                )}
                <span class="truncate">{a.name}</span>
                <SavePart path={`/uploads/${encodeURIComponent(a.id)}`} filename={a.name} />
                <button
                  type="button"
                  aria-label={`Remove ${a.name}`}
                  onClick={() => onRemoveAttachment(branch.id, a.id)}
                >
                  <Icon n="x" s={12} />
                </button>
              </div>
            ))}
          </div>
        )}


          <textarea
            ref={taRef}
            data-branch={branch.id}
            aria-label={locale === "zh" ? "消息" : "Message"}
            aria-autocomplete="list"
            aria-controls={mentionOpen ? "mentions-" + branch.id : undefined}
            aria-activedescendant={mentionOpen && mentionOptions[mentionIdx] ? "mention-" + branch.id + "-" + mentionIdx : undefined}
            class="no-scrollbar"
            rows={1}
            value={text}
            placeholder={
              running
                ? t("Steer running chat…")
                : t("Type / for skills, @ for nodes or files")
            }
            onCompositionStart={ime.onCompositionStart}
            onCompositionEnd={ime.onCompositionEnd}
            onInput={(e) => {
              onChangeText(branch.id, e.currentTarget.value);
              setCaretPos(e.currentTarget.selectionStart ?? e.currentTarget.value.length);
              setDismissedSig("");
            }}
            onSelect={(e) => setCaretPos(e.currentTarget.selectionStart ?? 0)}
            onClick={(e) => setCaretPos(e.currentTarget.selectionStart ?? 0)}
            onKeyDown={onKeyDown}
            onPaste={onPaste}
          />

        <div class="composer-actions">
          <div class="row gap-1 composer-left">
            <input
              ref={fileRef}
              type="file"
              multiple
              hidden
              onChange={(e) => {
                const picked = e.currentTarget.files;
                if (picked && picked.length > 0) {
                  onUploadFiles(branch.id, picked);
                }
                e.currentTarget.value = "";
              }}
            />

            <button
              type="button"
              class="composer-icon-btn"
              disabled={uploading}
              title={
                uploading
                  ? t("Uploading…")
                  : locale === "zh"
                    ? "添加图片或文件"
                    : "Attach an image or file"
              }
              aria-label={locale === "zh" ? "插入图片或文件" : "Upload file"}
              onClick={() => fileRef.current?.click()}
            >
              <Icon n="paperclip" s={14} />
            </button>
            <button
              type="button"
              class="composer-icon-btn"
              title={locale === "zh" ? "引用工作区条目 (@)" : "Reference workspace entry (@)"}
              aria-label={locale === "zh" ? "引用工作区条目" : "Reference workspace entry"}
              onClick={triggerAtMenu}
            >
              <Icon n="atSign" s={14} />
            </button>

            {onOpenContextXRay && (
              <button
                type="button"
                class="composer-icon-btn"
                title={locale === "zh" ? "预览当前上下文" : "Preview current context"}
                aria-label={locale === "zh" ? "上下文透视" : "Context X-Ray"}
                onClick={onOpenContextXRay}
              >
                <Icon n="eye" s={14} />
              </button>
            )}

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
                onClick={() => onSubmit(branch.id, false)}
              >
                {sending ? t("Sending…") : t("Queue")}
              </button>
            )}

            {running && (
              <>
                <button
                  type="button"
                  class="composer-chip-btn"
                  disabled={branch.status === "pausing"}
                  title={t("Pause after the current step finishes")}
                  onClick={() => onPause("soft")}
                >
                  <Icon n="pause" s={12} />
                  <span>{branch.status === "pausing" ? t("Pausing…") : t("Pause")}</span>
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
                onChange={(val) => onChangeRunNode?.(branch.id, val)}
              />
            )}

            <MenuSelect
              compact
              placement="top"
              align="right"
              value={branch.model_id}
              options={modelOptions}
              placeholder={t("No available models")}
              title={t("Branch Model")}
              ariaLabel={t("Branch Model")}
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
                onPatchBranch(branch.id, { model_id: val, reasoning_effort: null, cache_ttl: null });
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
                onChange={(val) => onPatchBranch(branch.id, { reasoning_effort: val || null })}
              />
            )}

            {(cacheTtls.length > 0 || Boolean(cacheTtlValue)) && (
              <MenuSelect
                compact
                placement="top"
                align="right"
                value={cacheTtlValue}
                options={cacheTtlOptions}
                fallbackLabel={
                  cacheTtlIncompatible ? `${cacheTtlValue} (${t("Incompatible")})` : undefined
                }
                fallbackMuted={cacheTtlIncompatible}
                title={t("Cache TTL")}
                ariaLabel={t("Cache TTL")}
                emptyText={t("No options")}
                onChange={(val) => onPatchBranch(branch.id, { cache_ttl: val || null })}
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
                onClick={() => onSubmit(branch.id, false)}
              >
                {busy ? <Spinner size={14} /> : <Icon n="arrowUp" />}
              </button>
            ) : hasPayload ? (
              <button
                type="button"
                class="send-circle"
                disabled={busy}
                title={t("Send & Run")}
                aria-label={t("Send & Run")}
                onClick={() => onSubmit(branch.id, true)}
              >
                {busy ? <Spinner size={14} /> : <Icon n="arrowUp" />}
              </button>
            ) : (
              <button
                type="button"
                class="send-circle"
                disabled={busy || (branch.status !== "paused" && queuedCount === 0 && !hasUnansweredUserInput)}
                title={branch.status === "paused" ? t("Resume") : t("Run")}
                aria-label={branch.status === "paused" ? t("Resume") : t("Run")}
                onClick={() => onSubmit(branch.id, true)}
              >
                {busy ? <Spinner size={14} /> : <Icon n="play" s={13} />}
              </button>
            )}
          </div>
        </div>
      </div>

      <ComposerTelemetry
        branch={branch} summary={summary} items={items} callsById={callsById} currentModel={currentModel}
        onOpenUsage={onOpenUsage} onOpenContextXRay={onOpenContextXRay}
      />
    </div>
  );
}
