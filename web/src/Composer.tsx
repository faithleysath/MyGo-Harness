import type { TargetedClipboardEvent, TargetedDragEvent, TargetedKeyboardEvent } from "preact";
import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import {
  PROXIED_NODE_ID,
  apiFetch,
  errorMessage,
  formatBytesCompact,
  formatCost,
  formatDuration,
  formatTokens,
  formatTps,
  getBranchDiagnostics,
  totalCallTokens,
  totalInputTokens,
} from "./api.ts";
import { useI18n } from "./i18n.ts";
import { Icon, type IconName } from "./Icons.tsx";
import {
  collectEmbeddedRefs,
  markdownToPmDoc,
  normalizeBlobKey,
  normalizeVfsKey,
} from "./pm/codec.ts";
import {
  NotionEditor,
  type NotionEditorHandle,
  type PmMentionSignal,
} from "./pm/NotionEditor.tsx";
import { CopyBtn, MenuSelect, Spinner, useImeGuard } from "./ui.tsx";
import type { MenuSelectOption } from "./ui.tsx";

import type {
  ActiveTask,
  BlockView,
  BranchDiagnostics,
  BranchInfo,
  CallsSummary,
  ComposerAttachment,
  ComposerDraft,
  ComposerNodeRef,
  HistoryItem,
  LlmCallInfo,
  ModelInfo,
  ProviderInfo,
  SkillSummary,
  VfsEntryInfo,
} from "./types.ts";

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

interface MentionTrigger {
  kind: "/" | "@";
  start: number;
  end: number;
  query: string;
}

type MentionOption =
  | { kind: "skill"; key: string; name: string; subtitle: string }
  | { kind: "node"; key: string; node: ComposerNodeRef; subtitle: string }
  | { kind: "file"; key: string; path: string; name: string };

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
  if (kind === "canvas") return "network";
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
  graphRefreshNonce?: number;
  vfsRefreshNonce?: number;
  skillsRefreshNonce?: number;
  clusterNodes?: ClusterNodeOption[];
  hostNodeId?: string;
  nodeNameById?: Map<string, string>;
  runNode?: string;
  onChangeRunNode?: (bid: string, node: string) => void;
  onChangeText: (bid: string, text: string) => void;
  onUploadFiles: (
    bid: string,
    files: FileList | File[] | null,
    insertAt?: number,
    skipTextInsert?: boolean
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

const RING_CIRCUMFERENCE = 2 * Math.PI * 5.5;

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
  graphRefreshNonce = 0,
  vfsRefreshNonce = 0,
  skillsRefreshNonce = 0,
  clusterNodes = [],
  hostNodeId,
  nodeNameById,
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
  const [diagOpen, setDiagOpen] = useState(false);
  const [diag, setDiag] = useState<BranchDiagnostics | null>(null);
  const [diagLoading, setDiagLoading] = useState(false);
  const [diagErr, setDiagErr] = useState("");
  const [caretPos, setCaretPos] = useState(0);
  const [composerMode, setComposerMode] = useState<"blocks" | "markdown">(() => {
    try {
      return localStorage.getItem("mygo_composer_mode") === "markdown" ? "markdown" : "blocks";
    } catch {
      return "blocks";
    }
  });
  const pmEditorRef = useRef<NotionEditorHandle | null>(null);
  const lastEmittedMdRef = useRef<string>(draft.text || "");
  const [pmMention, setPmMention] = useState<PmMentionSignal | null>(null);
  const [inlineRefs, setInlineRefs] = useState<{ vfsPaths: Set<string>; blobHashes: Set<string> }>(
    () => collectEmbeddedRefs(markdownToPmDoc(draft.text || ""))
  );
  const prevInlineRefsRef = useRef(inlineRefs);
  const [dismissedSig, setDismissedSig] = useState("");
  const [mentionIdx, setMentionIdx] = useState(0);
  const [skillsCache, setSkillsCache] = useState<{ nonce: number; list: SkillSummary[] }>({
    nonce: -1,
    list: [],
  });
  const [atCache, setAtCache] = useState<{
    key: string;
    nodes: BlockView[];
    files: VfsEntryInfo[];
  }>({ key: "", nodes: [], files: [] });
  const dragDepthRef = useRef(0);
  const fileRef = useRef<HTMLInputElement>(null);
  const taRef = useRef<HTMLTextAreaElement>(null);
  const tasksAnchorRef = useRef<HTMLDivElement>(null);
  const diagAnchorRef = useRef<HTMLDivElement>(null);
  const mentionBoxRef = useRef<HTMLDivElement>(null);
  const ime = useImeGuard();

  const running = branch.status === "running" || branch.status === "pausing";
  const text = draft.text || "";
  const attachments = draft.attachments || [];
  const nodeRefs = draft.nodeRefs || [];
  const error = draft.error || "";
  const hasPayload = Boolean(text.trim() || attachments.length > 0 || nodeRefs.length > 0);
  const busy = uploading || sending;
  const hasUnansweredUserInput = useMemo(() => {
    for (let i = items.length - 1; i >= 0; i -= 1) {
      const k = items[i]?.kind;
      if (!k || k === "withdrawal") continue;
      return k === "user_message" || k === "codemode_event" || k === "external_event";
    }
    return false;
  }, [items]);

  // Sync ProseMirror view ONLY on external resets (clear after send, branch switch) — NEVER overwrite while user is typing!
  const prevBranchIdRef = useRef(branch.id);
  useEffect(() => {
    if (composerMode !== "blocks") return;
    const branchChanged = prevBranchIdRef.current !== branch.id;
    prevBranchIdRef.current = branch.id;
    if (branchChanged) {
      lastEmittedMdRef.current = text;
      pmEditorRef.current?.setMarkdown(text);
      const doc = pmEditorRef.current?.getDoc();
      const refs = collectEmbeddedRefs(doc || markdownToPmDoc(text));
      prevInlineRefsRef.current = refs;
      setInlineRefs(refs);
      return;
    }
    if (text === "" && lastEmittedMdRef.current !== "") {
      lastEmittedMdRef.current = "";
      pmEditorRef.current?.setMarkdown("");
      const emptyRefs = { vfsPaths: new Set<string>(), blobHashes: new Set<string>() };
      prevInlineRefsRef.current = emptyRefs;
      setInlineRefs(emptyRefs);
    }
  }, [branch.id, text, composerMode]);

  const toggleComposerMode = () => {
    setComposerMode((prev) => {
      const next = prev === "blocks" ? "markdown" : "blocks";
      try {
        localStorage.setItem("mygo_composer_mode", next);
      } catch {}
      setPmMention(null);
      if (next === "blocks") {
        lastEmittedMdRef.current = text;
        const refs = collectEmbeddedRefs(markdownToPmDoc(text));
        prevInlineRefsRef.current = refs;
        setInlineRefs(refs);
        requestAnimationFrame(() => pmEditorRef.current?.focus());
      } else {
        requestAnimationFrame(() => taRef.current?.focus());
      }
      return next;
    });
  };

  const uploadIntoPm = async (files: FileList | File[] | null) => {
    const res = await onUploadFiles(branch.id, files, undefined, true);
    if (!Array.isArray(res) || res.length === 0) return [];
    return res
      .map((a) => {
        const uri = a.vfs_path
          ? `vfs://${a.vfs_path}`
          : a.blob_hash
            ? `blob://${a.blob_hash}`
            : "";
        return uri
          ? { uri, caption: a.name, vfsPath: a.vfs_path ?? null, blobHash: a.blob_hash ?? null }
          : null;
      })
      .filter((x): x is NonNullable<typeof x> => Boolean(x));
  };

  const visibleAttachments = useMemo(
    () =>
      composerMode === "blocks"
        ? attachments.filter((a) => {
            const vp = normalizeVfsKey(a.vfs_path);
            if (vp && inlineRefs.vfsPaths.has(vp)) return false;
            const bh = normalizeBlobKey(a.blob_hash);
            if (bh && inlineRefs.blobHashes.has(bh)) return false;
            return true;
          })
        : attachments,
    [composerMode, attachments, inlineRefs]
  );

  const mentionTrigger = useMemo<MentionTrigger | null>(() => {
    if (composerMode === "blocks") {
      if (!pmMention) return null;
      return {
        kind: pmMention.kind,
        start: pmMention.from,
        end: pmMention.to,
        query: pmMention.query,
      };
    }
    return detectMentionTrigger(text, caretPos);
  }, [composerMode, pmMention, text, caretPos]);
  const triggerSig = mentionTrigger
    ? `${composerMode}:${mentionTrigger.kind}:${mentionTrigger.start}:${mentionTrigger.query}`
    : "";
  const mentionOpen = Boolean(mentionTrigger && triggerSig !== dismissedSig);

  useEffect(() => {
    if (!mentionOpen || !mentionTrigger) return;
    let alive = true;
    if (mentionTrigger.kind === "/") {
      if (skillsCache.nonce !== skillsRefreshNonce) {
        apiFetch<SkillSummary[] | { skills?: SkillSummary[] }>("/skills")
          .then((res) => {
            if (alive) {
              const list = Array.isArray(res) ? res : Array.isArray(res?.skills) ? res.skills : [];
              setSkillsCache({ nonce: skillsRefreshNonce, list });
            }
          })
          .catch(() => {});
      }
    } else {
      const nextKey = `${graphRefreshNonce}:${vfsRefreshNonce}`;
      if (atCache.key !== nextKey) {
        Promise.all([
          apiFetch<{ blocks?: BlockView[] }>("/blocks?recursive=true").catch(() => ({ blocks: [] as BlockView[] })),
          apiFetch<VfsEntryInfo[] | { entries?: VfsEntryInfo[] }>("/vfs?recursive=true").catch(() => []),
        ]).then(([blocksRes, filesRes]) => {
          if (!alive) return;
          const allBlocks = Array.isArray(blocksRes?.blocks) ? blocksRes.blocks : [];
          const topBlocks = allBlocks.filter(
            (b) =>
              b.kind === "doc" ||
              b.kind === "artifact" ||
              b.kind === "file" ||
              b.kind === "canvas" ||
              b.kind.startsWith("ext:")
          );
          const files = Array.isArray(filesRes)
            ? filesRes
            : Array.isArray(filesRes?.entries)
              ? filesRes.entries
              : [];
          const sortedNodes = [...topBlocks].sort(
            (a, b) => (b.updated_at || 0) - (a.updated_at || 0)
          );
          const filteredFiles = files.filter(
            (f) =>
              f.entry_type === "file" &&
              !f.path.startsWith("/skills/") &&
              !f.path.startsWith("/artifacts/")
          );
          setAtCache({ key: nextKey, nodes: sortedNodes, files: filteredFiles });
        });
      }
    }
    return () => {
      alive = false;
    };
  }, [mentionOpen, mentionTrigger?.kind, skillsRefreshNonce, graphRefreshNonce, vfsRefreshNonce, skillsCache.nonce, atCache.key]);

  const mentionOptions = useMemo<MentionOption[]>(() => {
    if (!mentionOpen || !mentionTrigger) return [];
    const q = mentionTrigger.query.trim().toLowerCase();
    if (mentionTrigger.kind === "/") {
      return skillsCache.list
        .filter(
          (s) =>
            !q ||
            s.name.toLowerCase().includes(q) ||
            (s.description || "").toLowerCase().includes(q)
        )
        .slice(0, 12)
        .map((s) => ({
          kind: "skill",
          key: `skill:${s.name}`,
          name: s.name,
          subtitle: s.description || s.path,
        }));
    }
    const opts: MentionOption[] = [];
    for (const n of atCache.nodes) {
      const title = n.title || n.kind;
      if (q && !title.toLowerCase().includes(q) && !n.kind.toLowerCase().includes(q)) continue;
      opts.push({
        kind: "node",
        key: `node:${n.id}`,
        node: { id: n.id, title, kind: n.kind },
        subtitle: n.kind,
      });
      if (opts.length >= 10) break;
    }
    for (const f of atCache.files) {
      if (q && !f.path.toLowerCase().includes(q) && !f.name.toLowerCase().includes(q)) continue;
      opts.push({
        kind: "file",
        key: `file:${f.path}`,
        path: f.path,
        name: f.name,
      });
      if (opts.length >= 18) break;
    }
    return opts;
  }, [mentionOpen, mentionTrigger, skillsCache.list, atCache.nodes, atCache.files]);

  useEffect(() => {
    setMentionIdx(0);
  }, [triggerSig, mentionOptions.length]);

  useEffect(() => {
    if (!mentionOpen) return;
    const onDown = (e: MouseEvent) => {
      const target = e.target as HTMLElement | null;
      if (
        mentionBoxRef.current &&
        target &&
        !mentionBoxRef.current.contains(target) &&
        !target.closest(".composer-block-flow") &&
        (!taRef.current || !taRef.current.contains(target))
      ) {
        setDismissedSig(triggerSig);
      }
    };
    document.addEventListener("mousedown", onDown);
    return () => document.removeEventListener("mousedown", onDown);
  }, [mentionOpen, triggerSig]);

  const applyMentionOption = (opt: MentionOption) => {
    if (!mentionTrigger) return;
    if (composerMode === "blocks" && pmMention) {
      if (opt.kind === "skill") {
        pmEditorRef.current?.replaceRange(pmMention.from, pmMention.to, `/${opt.name} `);
        setPmMention(null);
        setDismissedSig("");
        return;
      }
      if (opt.kind === "file") {
        pmEditorRef.current?.replaceRangeWithEmbed(pmMention.from, pmMention.to, {
          uri: `vfs://${opt.path}`,
          caption: opt.name || opt.path.split("/").pop() || "file",
          vfsPath: opt.path,
        });
        setPmMention(null);
        setDismissedSig("");
        return;
      }
      onAttachNodeRef?.(branch.id, opt.node);
      pmEditorRef.current?.replaceRange(pmMention.from, pmMention.to, "");
      setPmMention(null);
      setDismissedSig("");
      return;
    }

    const before = text.slice(0, mentionTrigger.start);
    const after = text.slice(mentionTrigger.end);
    if (opt.kind === "skill") {
      const inserted = `/${opt.name} `;
      const next = `${before}${inserted}${after}`;
      const nextCaret = before.length + inserted.length;
      onChangeText(branch.id, next);
      setDismissedSig("");
      setCaretPos(nextCaret);
      requestAnimationFrame(() => {
        taRef.current?.focus();
        taRef.current?.setSelectionRange(nextCaret, nextCaret);
      });
      return;
    }
    if (opt.kind === "file") {
      const label = opt.name || opt.path.split("/").pop() || "file";
      const inserted = `![${label}](vfs://${opt.path}) `;
      const next = `${before}${inserted}${after}`;
      const nextCaret = before.length + inserted.length;
      onChangeText(branch.id, next);
      setDismissedSig("");
      setCaretPos(nextCaret);
      requestAnimationFrame(() => {
        taRef.current?.focus();
        taRef.current?.setSelectionRange(nextCaret, nextCaret);
      });
      return;
    }
    // Canvas node: attach structured node ref & remove raw @query trigger cleanly
    onAttachNodeRef?.(branch.id, opt.node);
    const trimmedAfter = after.startsWith(" ") ? after.slice(1) : after;
    const next = `${before}${trimmedAfter}`;
    const nextCaret = before.length;
    onChangeText(branch.id, next);
    setDismissedSig("");
    setCaretPos(nextCaret);
    requestAnimationFrame(() => {
      taRef.current?.focus();
      taRef.current?.setSelectionRange(nextCaret, nextCaret);
    });
  };

  const triggerAtMenu = () => {
    if (composerMode === "blocks") {
      pmEditorRef.current?.insertAtCaret("@");
      setDismissedSig("");
      return;
    }
    const el = taRef.current;
    const pos = el ? el.selectionStart ?? text.length : text.length;
    const prefix = pos > 0 && !/[\s\n]$/.test(text.slice(0, pos)) ? " @" : "@";
    const next = `${text.slice(0, pos)}${prefix}${text.slice(pos)}`;
    const nextCaret = pos + prefix.length;
    onChangeText(branch.id, next);
    setDismissedSig("");
    setCaretPos(nextCaret);
    requestAnimationFrame(() => {
      el?.focus();
      el?.setSelectionRange(nextCaret, nextCaret);
    });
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
  const ctxLimit = currentModel?.context_window_tokens;
  const lastIn = summary?.last_input_tokens;
  const ctxPct =
    lastIn != null && ctxLimit ? Math.min(100, Math.round((lastIn / ctxLimit) * 100)) : null;
  const totalTokens = totalCallTokens(summary);
  const totalInput = totalInputTokens(summary);
  const cachePct =
    totalInput > 0 && summary ? Math.round((summary.cache_read_tokens / totalInput) * 100) : null;
  const ringLevel = ctxPct == null ? "" : ctxPct >= 90 ? "danger" : ctxPct >= 75 ? "warn" : "";

  const { turnCount, latestTps } = useMemo(() => {
    const withdrawn = new Set<string>();
    for (const it of items) {
      if (it.kind === "withdrawal" && it.target_id) withdrawn.add(it.target_id);
    }
    let turns = 0;
    let tps: number | null = null;
    for (let i = items.length - 1; i >= 0; i -= 1) {
      const it = items[i];
      if (it.kind === "user_message" && !withdrawn.has(it.id)) turns += 1;
      if (tps == null && it.llm_call_id && callsById) {
        const c = callsById.get(it.llm_call_id);
        if (c && c.net_tps != null && c.net_tps > 0) tps = c.net_tps;
      }
    }
    if (tps == null && summary?.avg_net_tps != null && summary.avg_net_tps > 0) {
      tps = summary.avg_net_tps;
    }
    return { turnCount: turns, latestTps: tps };
  }, [items, callsById, summary?.avg_net_tps]);

  useEffect(() => {
    dragDepthRef.current = 0;
    setDragging(false);
    setDiagOpen(false);
    setDiag(null);
    setDiagErr("");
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

  useEffect(() => {
    if (!diagOpen) return;
    const ctrl = new AbortController();
    setDiagLoading(true);
    setDiagErr("");
    getBranchDiagnostics(branch.id, ctrl.signal)
      .then((res) => {
        if (!ctrl.signal.aborted) setDiag(res);
      })
      .catch((e) => {
        if (!ctrl.signal.aborted) setDiagErr(errorMessage(e));
      })
      .finally(() => {
        if (!ctrl.signal.aborted) setDiagLoading(false);
      });
    const onDown = (e: MouseEvent) => {
      if (diagAnchorRef.current && !diagAnchorRef.current.contains(e.target as Node)) {
        setDiagOpen(false);
      }
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") setDiagOpen(false);
    };
    document.addEventListener("mousedown", onDown);
    document.addEventListener("keydown", onKey);
    return () => {
      ctrl.abort();
      document.removeEventListener("mousedown", onDown);
      document.removeEventListener("keydown", onKey);
    };
  }, [diagOpen, branch.id]);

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
      onUploadFiles(branch.id, files, taRef.current?.selectionStart ?? text.length);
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
    if (e.defaultPrevented) return;
    e.preventDefault();
    if (e.dataTransfer?.files?.length) {
      if (composerMode === "blocks") {
        void uploadIntoPm(e.dataTransfer.files).then((embeds) => {
          for (const em of embeds) pmEditorRef.current?.insertEmbed(em);
        });
      } else {
        onUploadFiles(branch.id, e.dataTransfer.files, taRef.current?.selectionStart ?? text.length);
      }
    }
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
                    {(task.js_memory || task.host_calls || task.io_slots_used != null) && (
                      <div class="task-metrics-row mono xs muted">
                        {task.js_memory && (
                          <span class="pill">
                            JS {formatBytesCompact(task.js_memory.malloc_size)} / {formatBytesCompact(task.js_memory.malloc_limit)}
                          </span>
                        )}
                        {task.io_slots_limit != null && (
                          <span class="pill">
                            I/O {task.io_slots_used ?? 0}/{task.io_slots_limit}
                          </span>
                        )}
                        {task.host_calls && (
                          <span>
                            {[
                              task.host_calls.fs ? `fs:${task.host_calls.fs}` : "",
                              task.host_calls.http ? `http:${task.host_calls.http}` : "",
                              task.host_calls.proc ? `proc:${task.host_calls.proc}` : "",
                              task.host_calls.mcp ? `mcp:${task.host_calls.mcp}` : "",
                              task.host_calls.mygo ? `mygo:${task.host_calls.mygo}` : "",
                            ]
                              .filter(Boolean)
                              .join(" ") || "0 host calls"}
                            {task.host_calls.io_bytes > 0 ? ` (${formatBytesCompact(task.host_calls.io_bytes)})` : ""}
                          </span>
                        )}
                      </div>
                    )}
                    {(task.js_memory || (task.running_mcp_calls && task.running_mcp_calls.length > 0)) && (
                      <details class="obs-l3-details">
                        <summary class="obs-l3-summary xs" style="justify-content:flex-start">
                          <Icon n="chevron" s={11} cls="chev" />
                          <span>{t("JS Kernel")}</span>
                        </summary>
                        <div class="meta-inline mono xs muted" style="padding-top:4px">
                          {task.js_memory && (
                            <>
                              <span>used {formatBytesCompact(task.js_memory.memory_used_size)}</span>
                              <span>objs {task.js_memory.obj_count}</span>
                              <span>str {formatBytesCompact(task.js_memory.str_size)}</span>
                              <span>atoms {task.js_memory.atom_count}</span>
                            </>
                          )}
                          {task.completed_commands != null && task.completed_commands > 0 && (
                            <span>cmds {task.completed_commands}</span>
                          )}
                        </div>
                        {task.running_mcp_calls?.map((mc) => (
                          <div key={mc.id} class="mono xs muted" style="padding-top:3px">
                            MCP [{mc.node}] {mc.server || ""} {mc.tool || mc.operation} ({mc.phase}, {formatDuration(mc.elapsed_ms)})
                          </div>
                        ))}
                      </details>
                    )}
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
        {dragging && (
          <div class="drop-overlay">
            {locale === "zh" ? "松开以上传并内联插入文件或图片" : "Drop any file or media to upload & embed inline"}
          </div>
        )}

        {mentionOpen && mentionTrigger && (
          <div
            ref={mentionBoxRef}
            class="mention-popover no-scrollbar"
            role="listbox"
            aria-label={mentionTrigger.kind === "/" ? t("Skills") : t("Canvas Nodes")}
          >
            <div class="mention-head">
              <span>{mentionTrigger.kind === "/" ? t("Skills") : `${t("Canvas Nodes")} / ${t("Files")}`}</span>
              <span class="muted xs">↑↓ ↵</span>
            </div>
            {mentionOptions.length === 0 ? (
              <div class="mention-empty muted small">
                {mentionTrigger.kind === "/" ? t("No matching skills") : t("No matching nodes or files")}
              </div>
            ) : (
              mentionOptions.map((opt, idx) => {
                const active = idx === mentionIdx;
                if (opt.kind === "skill") {
                  return (
                    <button
                      key={opt.key}
                      type="button"
                      role="option"
                      aria-selected={active}
                      class={`mention-item ${active ? "is-active" : ""}`}
                      onMouseEnter={() => setMentionIdx(idx)}
                      onMouseDown={(e) => {
                        e.preventDefault();
                        applyMentionOption(opt);
                      }}
                    >
                      <span class="mention-ic"><Icon n="bookOpen" s={13} /></span>
                      <span class="mention-body">
                        <span class="mention-title mono">/{opt.name}</span>
                        {opt.subtitle && <span class="mention-sub truncate">{opt.subtitle}</span>}
                      </span>
                    </button>
                  );
                }
                if (opt.kind === "node") {
                  return (
                    <button
                      key={opt.key}
                      type="button"
                      role="option"
                      aria-selected={active}
                      class={`mention-item ${active ? "is-active" : ""}`}
                      onMouseEnter={() => setMentionIdx(idx)}
                      onMouseDown={(e) => {
                        e.preventDefault();
                        applyMentionOption(opt);
                      }}
                    >
                      <span class="mention-ic"><Icon n={nodeRefIcon(opt.node.kind)} s={13} /></span>
                      <span class="mention-body">
                        <span class="mention-title truncate">{opt.node.title}</span>
                        <span class="mention-sub">{t("Canvas Nodes")}</span>
                      </span>
                    </button>
                  );
                }
                return (
                  <button
                    key={opt.key}
                    type="button"
                    role="option"
                    aria-selected={active}
                    class={`mention-item ${active ? "is-active" : ""}`}
                    onMouseEnter={() => setMentionIdx(idx)}
                    onMouseDown={(e) => {
                      e.preventDefault();
                      applyMentionOption(opt);
                    }}
                  >
                    <span class="mention-ic"><Icon n="fileText" s={13} /></span>
                    <span class="mention-body">
                      <span class="mention-title truncate">{opt.name}</span>
                      <span class="mention-sub mono truncate">{opt.path}</span>
                    </span>
                  </button>
                );
              })
            )}
          </div>
        )}

        {(visibleAttachments.length > 0 || nodeRefs.length > 0) && (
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
            {visibleAttachments.map((a) => (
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
                  onClick={() => onRemoveAttachment(branch.id, a.id)}
                >
                  <Icon n="x" s={12} />
                </button>
              </div>
            ))}
          </div>
        )}

        {composerMode === "blocks" ? (
          <div class="composer-block-flow no-scrollbar">
            <NotionEditor
              key={`pm-composer:${branch.id}`}
              mode="composer"
              initialMarkdown={text}
              readOnly={sending}
              showGutter={false}
              compact
              placeholder={
                running
                  ? t("Steer running chat…")
                  : locale === "zh"
                    ? "输入消息…（粘贴/拖入图片或文件即图文混排，/ 技能，@ 引用，Shift+Enter 换行）"
                    : "Message… (paste/drop media inline, / skills, @ refs, Shift+Enter newline)"
              }
              editorRef={pmEditorRef}
              onChange={(pmDoc, md) => {
                lastEmittedMdRef.current = md;
                const nextRefs = collectEmbeddedRefs(pmDoc);
                const prevRefs = prevInlineRefsRef.current;
                // If an inline embed was deleted via Backspace/Cut/Undo, prune its backing draft attachment too.
                if (attachments.length > 0) {
                  for (const a of attachments) {
                    const vp = normalizeVfsKey(a.vfs_path);
                    const bh = normalizeBlobKey(a.blob_hash);
                    const wasVfs = Boolean(vp && prevRefs.vfsPaths.has(vp));
                    const stillVfs = Boolean(vp && nextRefs.vfsPaths.has(vp));
                    const wasBlob = Boolean(bh && prevRefs.blobHashes.has(bh));
                    const stillBlob = Boolean(bh && nextRefs.blobHashes.has(bh));
                    if ((wasVfs && !stillVfs) || (wasBlob && !stillBlob)) {
                      onRemoveAttachment(branch.id, a.id);
                    }
                  }
                }
                prevInlineRefsRef.current = nextRefs;
                setInlineRefs(nextRefs);
                onChangeText(branch.id, md);
              }}
              onSubmit={() => {
                if (hasPayload && !busy) onSubmit(branch.id, !running);
              }}
              onUploadFiles={(files) => uploadIntoPm(files)}
              onRemoveEmbed={(attrs) => {
                const vp = normalizeVfsKey(attrs.vfsPath || (attrs.uri?.startsWith("vfs://") ? attrs.uri : null));
                const bh = normalizeBlobKey(attrs.blobHash || (attrs.uri?.startsWith("blob://") ? attrs.uri : null));
                const matched = attachments.find(
                  (a) =>
                    (vp && normalizeVfsKey(a.vfs_path) === vp) ||
                    (bh && normalizeBlobKey(a.blob_hash) === bh)
                );
                if (matched) onRemoveAttachment(branch.id, matched.id);
              }}
              onMentionChange={(sig) => {
                setPmMention(sig);
                if (!sig) setDismissedSig("");
              }}
              mentionOpen={mentionOpen}
              onMentionKeyDown={(e) => {
                if (!mentionOpen) return false;
                if (e.key === "ArrowDown" && mentionOptions.length > 0) {
                  e.preventDefault();
                  setMentionIdx((i) => (i + 1) % mentionOptions.length);
                  return true;
                }
                if (e.key === "ArrowUp" && mentionOptions.length > 0) {
                  e.preventDefault();
                  setMentionIdx((i) => (i - 1 + mentionOptions.length) % mentionOptions.length);
                  return true;
                }
                if (e.key === "Escape") {
                  e.preventDefault();
                  setDismissedSig(triggerSig);
                  return true;
                }
                if ((e.key === "Enter" || e.key === "Tab") && !e.shiftKey && mentionOptions[mentionIdx]) {
                  e.preventDefault();
                  applyMentionOption(mentionOptions[mentionIdx]);
                  return true;
                }
                return false;
              }}
            />
          </div>
        ) : (
          <textarea
            ref={taRef}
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
        )}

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
                  if (composerMode === "blocks") {
                    void uploadIntoPm(picked).then((embeds) => {
                      for (const em of embeds) pmEditorRef.current?.insertEmbed(em);
                    });
                  } else {
                    onUploadFiles(branch.id, picked, taRef.current?.selectionStart ?? text.length);
                  }
                }
                e.currentTarget.value = "";
              }}
            />
            {composerMode === "blocks" && (
              <button
                type="button"
                class="composer-icon-btn"
                title={locale === "zh" ? "插入块（标题 / 待办 / 代码 / 图片 / 文件 / Block）" : "Insert block (heading, todo, code, media, block)"}
                aria-label={locale === "zh" ? "插入块" : "Insert block"}
                onMouseDown={(e) => e.preventDefault()}
                onClick={(e) => {
                  pmEditorRef.current?.openInsertMenu(e.currentTarget.getBoundingClientRect());
                }}
              >
                <Icon n="plus" s={14} />
              </button>
            )}
            <button
              type="button"
              class="composer-icon-btn"
              disabled={uploading}
              title={
                uploading
                  ? t("Uploading…")
                  : locale === "zh"
                    ? "插入图片或任意文件（同步存入 VFS /tmp/uploads）"
                    : "Upload & embed image or file (saved to VFS /tmp/uploads)"
              }
              aria-label={locale === "zh" ? "插入图片或文件" : "Upload file"}
              onClick={() => fileRef.current?.click()}
            >
              <Icon n="paperclip" s={14} />
            </button>
            <button
              type="button"
              class="composer-icon-btn"
              title={locale === "zh" ? "引用块或 VFS 文件 (@)" : "Reference block or VFS file (@)"}
              aria-label={locale === "zh" ? "引用块或 VFS 文件" : "Reference block or VFS file"}
              onClick={triggerAtMenu}
            >
              <Icon n="atSign" s={14} />
            </button>
            <button
              type="button"
              class={`composer-icon-btn ${composerMode === "blocks" ? "is-active-toggle" : ""}`}
              title={
                composerMode === "blocks"
                  ? locale === "zh"
                    ? "当前：所见即所得块流（点击切换为 Markdown 源码）"
                    : "Mode: Rich Blocks (click for Markdown source)"
                  : locale === "zh"
                    ? "当前：Markdown 源码（点击切换为所见即所得块流）"
                    : "Mode: Markdown Source (click for Rich Blocks)"
              }
              aria-label={locale === "zh" ? "切换块流/源码模式" : "Toggle block flow / markdown mode"}
              onClick={toggleComposerMode}
            >
              <Icon n={composerMode === "blocks" ? "layers" : "code"} s={14} />
            </button>
            {onOpenContextXRay && (
              <button
                type="button"
                class="composer-icon-btn"
                title={locale === "zh" ? "上下文透视 (查看模型实际可见的全部内容)" : "Context X-Ray (inspect 100% of model context)"}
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

      {summary && summary.call_count > 0 && (
        <div class="telemetry-anchor" ref={diagAnchorRef}>
          {diagOpen && (
            <div class="diag-popover no-scrollbar" role="dialog" aria-label={t("Context Diagnostics")}>
              <div class="diag-popover-head">
                <div class="row gap-1">
                  <strong>{t("Context Diagnostics")}</strong>
                  {diag && <span class="pill mono">{diag.protocol}</span>}
                </div>
                <div class="row gap-1">
                  {diag && <CopyBtn text={JSON.stringify(diag, null, 2)} label={t("Copy JSON")} />}
                  <button type="button" class="btn-icon btn-xs" aria-label={t("Close")} onClick={() => setDiagOpen(false)}>
                    <Icon n="x" s={12} />
                  </button>
                </div>
              </div>
              {diagErr && <div class="err-inline small">{diagErr}</div>}
              {diagLoading && !diag && <div class="muted small">{t("Loading…")}</div>}
              {diag && (() => {
                const cb = diag.context_breakdown;
                const kinds = Object.entries(cb.by_kind).sort((a, b) => b[1].payload_bytes - a[1].payload_bytes);
                const totalBytes = Math.max(1, cb.total_payload_bytes);
                return (
                  <div class="diag-body small">
                    <div class="obs-section">
                      <div class="obs-sec-head">
                        <span class="muted">{t("Context composition")}</span>
                        <span class="mono muted">
                          {cb.total_items} {t("items")} / {formatBytesCompact(cb.total_payload_bytes)}
                          {cb.total_attachment_bytes > 0 ? ` + ${formatBytesCompact(cb.total_attachment_bytes)} ${t("media")}` : ""}
                        </span>
                      </div>
                      {kinds.length > 0 && (
                        <>
                          <div class="stage-bar">
                            {kinds.map(([k, v]) => (
                              <div
                                key={k}
                                class={`stage-seg kind-seg-${k}`}
                                style={`flex:${Math.max(1, v.payload_bytes)}`}
                                title={`${k}: ${v.count} (${formatBytesCompact(v.payload_bytes)}, ${Math.round((v.payload_bytes / totalBytes) * 100)}%)`}
                              />
                            ))}
                          </div>
                          <div class="stage-legend">
                            {kinds.map(([k, v]) => (
                              <span key={k} class="stage-chip">
                                <i class={`stage-dot kind-seg-${k}`} />
                                <span class="mono">{k}</span>
                                <span class="muted mono">{v.count} ({formatBytesCompact(v.payload_bytes)})</span>
                              </span>
                            ))}
                          </div>
                        </>
                      )}
                    </div>

                    {cb.skipped_reasoning.count > 0 && (
                      <div class="obs-warn-row xs">
                        <Icon n="alert" s={12} />
                        <span>
                          {t("Skipped cross-protocol reasoning")}:{" "}
                          <strong class="mono">{cb.skipped_reasoning.count}</strong> (
                          <span class="mono">{formatBytesCompact(cb.skipped_reasoning.payload_bytes)}</span>)
                        </span>
                      </div>
                    )}

                    {cb.missing_attachment_ids.length > 0 && (
                      <div class="obs-warn-row xs">
                        <Icon n="alert" s={12} />
                        <span>
                          {t("Missing attachments")}:{" "}
                          <strong class="mono">{cb.missing_attachment_ids.length}</strong>
                        </span>
                      </div>
                    )}

                    {cb.cache_breaks.length > 0 && (() => {
                      const lastBreak = cb.cache_breaks[cb.cache_breaks.length - 1];
                      const attr = lastBreak.attribution
                        ? `, ${lastBreak.attribution}${lastBreak.first_diff_position != null ? ` @#${lastBreak.first_diff_position}` : ""}`
                        : "";
                      return (
                        <div class="obs-warn-row xs">
                          <Icon n="alert" s={12} />
                          <span>
                            {t("Prompt cache breaks")}:{" "}
                            <strong class="mono">{cb.cache_breaks.length}</strong> (last pos #
                            {lastBreak.input_end_position ?? "?"}, prev cached{" "}
                            {formatTokens(lastBreak.prev_cache_read_tokens)}
                            {attr})
                          </span>
                        </div>
                      );
                    })()}

                    {diag.state_machine.pending_codemode_events.length > 0 && (
                      <div class="obs-section">
                        <div class="muted xs">
                          {t("Pending background events")} ({diag.state_machine.pending_codemode_events.length})
                        </div>
                        {diag.state_machine.pending_codemode_events.slice(0, 5).map((ev) => (
                          <div key={ev.id} class="meta-inline mono xs muted">
                            <span>{ev.task_id}</span>
                            <span>{ev.event} #{ev.sequence}</span>
                          </div>
                        ))}
                      </div>
                    )}

                    <div class="meta-inline mono xs muted">
                      <span>needs_model:{diag.state_machine.needs_model ? "yes" : "no"}</span>
                      <span>subs:{diag.state_machine.active_subscribers}</span>
                      <span>sync_vec:{diag.sync_vectors.length}</span>
                    </div>

                    {cb.top_items.length > 0 && (
                      <details class="obs-l3-details">
                        <summary class="obs-l3-summary xs" style="justify-content:flex-start">
                          <Icon n="chevron" s={11} cls="chev" />
                          <span>{t("Top heavy items")} ({cb.top_items.length})</span>
                        </summary>
                        <div class="diag-top-list">
                          {cb.top_items.map((it) => {
                            const nodeLabel = nodeNameById?.get(it.origin_node_id) || it.origin_node_id.slice(0, 8);
                            return (
                              <div key={it.item_id} class="diag-top-row xs">
                                <div class="row gap-1" style="justify-content:space-between">
                                  <span class="row gap-1" style="min-width:0">
                                    <span class="pill mono">#{it.position}</span>
                                    <span class={`kind-badge kind-${it.kind} mono`}>{it.kind}</span>
                                    {clusterNodes.length > 1 && <span class="muted mono">@{nodeLabel}</span>}
                                  </span>
                                  <span class="mono muted" style="flex-shrink:0">
                                    {formatBytesCompact(it.payload_bytes)}
                                    {it.attachment_bytes > 0 ? ` + ${formatBytesCompact(it.attachment_bytes)}` : ""}
                                  </span>
                                </div>
                                {it.preview && <div class="muted truncate">{it.preview}</div>}
                              </div>
                            );
                          })}
                        </div>
                      </details>
                    )}
                  </div>
                );
              })()}
            </div>
          )}

          <div class="telemetry-bar-wrap">
            <button type="button" class="telemetry-bar" onClick={() => onOpenUsage(branch.id)}>
              <span class="telemetry-group">
                <Icon n="activity" s={12} />
                <span class="mono">
                  {turnCount > 0
                    ? locale === "zh"
                      ? `${turnCount} ${t("turns")} ${summary.call_count} ${t("steps")}`
                      : `${turnCount} ${turnCount === 1 ? t("turn") : t("turns")} ${summary.call_count} ${summary.call_count === 1 ? t("step") : t("steps")}`
                    : `${summary.call_count} ${summary.call_count === 1 ? t("step") : t("steps")}`}
                </span>
                {latestTps != null && (
                  <span class="telemetry-sub mono">{formatTps(latestTps)}</span>
                )}
              </span>

              <span class="telemetry-group">
                <Icon n="database" s={12} />
                <span class="mono">{formatTokens(totalTokens)} tok</span>
                {cachePct != null && (
                  <span class={`telemetry-sub ${cachePct >= 50 ? "is-good" : ""}`}>
                    {t("cache hit")} {cachePct}%
                  </span>
                )}
                {summary.cost_nano_usd > 0 && (
                  <span class="telemetry-sub mono">{formatCost(summary.cost_nano_usd)}</span>
                )}
              </span>
            </button>

            {onOpenContextXRay && (
              <button
                type="button"
                class="telemetry-bar telemetry-diag-btn"
                title={locale === "zh" ? "上下文透视 (0% 黑箱)" : "Context X-Ray (0% Black-Box)"}
                onClick={onOpenContextXRay}
              >
                <Icon n="eye" s={12} />
                <span>{locale === "zh" ? "透视" : "X-Ray"}</span>
              </button>
            )}

            <button
              type="button"
              class={`telemetry-bar telemetry-diag-btn ${diagOpen ? "is-open" : ""} ${ringLevel}`}
              title={t("Inspect context diagnostics")}
              aria-expanded={diagOpen}
              onClick={() => setDiagOpen((v) => !v)}
            >
              {ctxPct != null ? (
                <>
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
                </>
              ) : (
                <Icon n="layers" s={12} />
              )}
            </button>
          </div>
        </div>
      )}
    </div>
  );
}
