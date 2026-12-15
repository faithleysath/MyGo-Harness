import { type VNode } from "preact";
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import { copyText } from "../shared/clipboard.ts";
import { formatAbsTime, formatTokens } from "../shared/format.ts";
import { useDraft } from "../app/appStore.ts";
import { BranchHistoryControls, useHeadHistory } from "./BranchHistory.tsx";
import { RunDialog } from "./CallTelemetry.tsx";
import { formatShortTimeLoc, useI18n } from "../shared/i18n.ts";
import { BrandMark, Icon } from "../ui/Icons.tsx";
import { Markdown } from "../preview/markdown.tsx";
import { ContextMenu, CopyBtn, Lightbox, shouldAllowNativeContextMenu } from "../ui/ui.tsx";
import type { ContextMenuItem, ContextMenuState } from "../ui/ui.tsx";
import type { BranchInfo, HistoryItem, LlmCallInfo, ModelInfo, RetryNotice } from "../shared/types.ts";
import {
  InspectRun,
  ContentBlocks,
  extractMessageText,
  extractReasoningText,
  MessageDetails,
  AssistantMetaFooter,
} from "./TimelineMessage.tsx";
import {
  ProcessGroup,
  ReasoningBlock,
  StreamingToolCard,
  renderProcessHistoryEntry,
  type ProcessHistoryEntry,
} from "./ProcessGroup.tsx";

type TimelineSegment =
  | { kind: "item"; item: HistoryItem }
  | { kind: "process"; key: string; entries: ProcessHistoryEntry[] };

export interface TimelineProps {
  branch: BranchInfo | null;
  items: HistoryItem[];
  hasMore: boolean;
  loadingMore: boolean;
  queuedIds: Set<string>;
  liveDraft?: boolean;
  retryNotice: RetryNotice | null;
  callsById: Map<string, LlmCallInfo>;

  highlightItem?: { id: string; nonce: number } | null;
  activeModel?: ModelInfo;
  effortLabel?: string | null;
  runNodeName?: string | null;
  nodeNameById?: Map<string, string>;
  multiNode?: boolean;
  onLoadMore: () => void;
  onWithdraw: (mid: string) => void;
  onOpenSettings?: () => void;
  onOpenContextXRay?: () => void;
  onForkFromItem?: (itemId: string) => void;
  onPinToCanvas?: (text: string) => void;
  onToast?: (text: string, tone?: "default" | "ok" | "danger") => void;
}

export function Timeline({
  branch,
  items: projection,
  hasMore: hasEarlierProjection,
  loadingMore: loadingProjection,
  liveDraft = true,
  retryNotice,
  callsById,

  highlightItem,
  activeModel,
  effortLabel,
  runNodeName,
  nodeNameById,
  multiNode,
  onLoadMore: loadProjection,
  onWithdraw,
  onOpenSettings,
  onOpenContextXRay,
  onForkFromItem,
  onPinToCanvas,
  onToast,
}: TimelineProps) {
  const { locale, t } = useI18n();
  const draft = useDraft(liveDraft);
  const [chosenHead, setChosenHead] = useState("");
  const head = branch && branch.heads.length > 1 ? (branch.heads.includes(chosenHead) ? chosenHead : branch.heads[0]) : null;
  const prefix = useHeadHistory(head);
  const items = useMemo(() => head ? prefix.items.concat(projection.filter((row) => row.inbox_id)) : projection,
    [head, prefix.items, projection]);
  const hasMore = head ? prefix.hasMore : hasEarlierProjection;
  const loadingMore = head ? prefix.busy : loadingProjection;
  const onLoadMore = head ? prefix.loadMore : loadProjection;
  const [inspection, setInspection] = useState<{ bid: string; rid: string } | null>(null);
  const openRun = useCallback((id: string) => { if (branch) setInspection({ bid: branch.id, rid: id }); }, [branch?.id]);
  const scrollRef = useRef<HTMLDivElement>(null);
  const stickRef = useRef(true);
  const rafRef = useRef(0);
  const prevBranchIdRef = useRef<string | null>(null);
  const prevFirstIdRef = useRef<string | null>(null);
  const prevScrollHeightRef = useRef<number>(0);
  const [showJump, setShowJump] = useState(false);
  const [activeTurn, setActiveTurn] = useState(0);
  const [lightbox, setLightbox] = useState<{ url: string; alt: string } | null>(null);
  const [ctxMenu, setCtxMenu] = useState<ContextMenuState | null>(null);
  const closeLightbox = useCallback(() => setLightbox(null), []);

  useEffect(() => {
    const el = scrollRef.current;
    if (!el || typeof ResizeObserver === "undefined") return;
    const ro = new ResizeObserver(() => {
      if (stickRef.current) el.scrollTop = el.scrollHeight;
    });
    ro.observe(el);
    return () => {
      ro.disconnect();
      if (rafRef.current) cancelAnimationFrame(rafRef.current);
    };
  }, []);

  const updateActiveTurn = () => {
    rafRef.current = 0;
    const el = scrollRef.current;
    if (!el) return;
    const nodes = el.querySelectorAll<HTMLElement>("[data-turn-idx]");
    if (!nodes.length) return;
    const rectTop = el.getBoundingClientRect().top + 80;
    let best = 0;
    for (const n of nodes) {
      const top = n.getBoundingClientRect().top;
      const idx = Number(n.dataset.turnIdx);
      if (top <= rectTop) best = idx;
      else break;
    }
    setActiveTurn(best);
  };

  const onScroll = () => {
    const el = scrollRef.current;
    if (!el) return;
    const nearBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 72;
    stickRef.current = nearBottom;
    setShowJump(!nearBottom);
    if (!rafRef.current) rafRef.current = requestAnimationFrame(updateActiveTurn);
  };

  useLayoutEffect(() => {
    const el = scrollRef.current;
    if (!el) return;
    const bid = branch?.id ?? null;
    const firstId = items[0]?.id ?? null;

    if (bid !== prevBranchIdRef.current) {
      prevBranchIdRef.current = bid;
      prevFirstIdRef.current = firstId;
      prevScrollHeightRef.current = 0;
      stickRef.current = true;
      setShowJump(false);
      el.scrollTop = el.scrollHeight;
      updateActiveTurn();
      return;
    }

    if (
      prevFirstIdRef.current !== null &&
      firstId !== null &&
      firstId !== prevFirstIdRef.current && items.some((i) => i.id === prevFirstIdRef.current) &&
      !stickRef.current &&
      prevScrollHeightRef.current > 0
    ) {
      el.scrollTop += el.scrollHeight - prevScrollHeightRef.current;
      prevScrollHeightRef.current = 0;
    } else if (stickRef.current) {
      el.scrollTop = el.scrollHeight;
    }
    prevFirstIdRef.current = firstId;
    updateActiveTurn();
  }, [branch?.id, items, retryNotice]);

  // Pin scroll bottom during streaming deltas without triggering turn-rail layout reads.
  useLayoutEffect(() => {
    const el = scrollRef.current;
    if (el && stickRef.current && draft) {
      el.scrollTop = el.scrollHeight;
    }
  }, [draft]);

  const handleLoadMore = () => {
    stickRef.current = false;
    if (scrollRef.current) prevScrollHeightRef.current = scrollRef.current.scrollHeight;
    onLoadMore();
  };

  const jumpBottom = () => {
    const el = scrollRef.current;
    if (!el) return;
    stickRef.current = true;
    el.scrollTo({ top: el.scrollHeight, behavior: "smooth" });
    setShowJump(false);
  };

  const { pairedOutputs, outputsByCall, turns, turnIdxByItemId } = useMemo(() => {
    const callsByWireId = new Map<string, string>();
    const visibleCalls = new Set<string>();
    const outputsByCall = new Map<string, HistoryItem>();
    const pairedOutputs = new Set<string>();
    for (const item of items) {
      const call = item.payload.call_id;
      if (item.kind === "tool_call" && call) {
        callsByWireId.set(call, item.id);
        visibleCalls.add(item.id);
      } else if (item.kind === "tool_result" && call) {
        const target = item.payload.call_message_id || callsByWireId.get(call);
        if (target && visibleCalls.has(target) && !outputsByCall.has(target)) {
          outputsByCall.set(target, item);
          pairedOutputs.add(item.id);
        }
      }
    }

    const turnList: Array<{ id: string; role: "user" | "assistant"; label: string }> = [];
    const turnIdx = new Map<string, number>();
    for (const item of items) {
      if (item.kind === "user") {
        const txt = extractMessageText(item.payload?.content).replace(/\s+/g, " ").trim();
        turnIdx.set(item.id, turnList.length);
        turnList.push({ id: item.id, role: "user", label: txt.slice(0, 64) || item.id });
      } else if (item.kind === "assistant") {
        const txt = extractMessageText(item.payload?.content).replace(/\s+/g, " ").trim();
        if (txt) {
          turnIdx.set(item.id, turnList.length);
          turnList.push({ id: item.id, role: "assistant", label: txt.slice(0, 64) });
        }
      }
    }
    return {
      pairedOutputs, outputsByCall,
      turns: turnList,
      turnIdxByItemId: turnIdx,
    };
  }, [items]);

  const { prefixSegments, trailingProcessSegment } = useMemo(() => {
    const segments: TimelineSegment[] = [];
    let currentProcess: ProcessHistoryEntry[] = [];
    const flushProcess = () => {
      if (currentProcess.length > 0) {
        segments.push({
          kind: "process",
          key: currentProcess[0].item.id,
          entries: currentProcess,
        });
        currentProcess = [];
      }
    };

    for (const item of items) {
      if (pairedOutputs.has(item.id)) continue;
      if (item.kind === "reasoning") {
        if (!extractReasoningText(item.payload || {})) continue;
        currentProcess.push({ kind: "reasoning", item });
        continue;
      }
      if (item.kind === "tool_call") {
        currentProcess.push({
          kind: "function_call",
          item,
          outputItem: outputsByCall.get(item.id),
        });
        continue;
      }
      if (item.kind === "codemode_event" || item.kind === "external_event") {
        currentProcess.push({ kind: "codemode_event", item });
        continue;
      }
      flushProcess();
      segments.push({ kind: "item", item });
    }
    flushProcess();

    const last = segments[segments.length - 1];
    if (last && last.kind === "process") {
      return {
        prefixSegments: segments.slice(0, -1),
        trailingProcessSegment: last,
      };
    }
    return { prefixSegments: segments, trailingProcessSegment: null };
  }, [items, pairedOutputs, outputsByCall]);

  useEffect(() => {
    if (!highlightItem) return;
    const container = scrollRef.current;
    if (!container) return;
    const esc = CSS.escape(highlightItem.id);
    const selector = `[data-item-id="${esc}"], [data-output-item-id="${esc}"]`;
    let timer = 0;
    let raf = 0;
    let highlightedEl: HTMLElement | null = null;
    const apply = () => {
      const el = container.querySelector<HTMLElement>(selector);
      if (!el) return false;
      highlightedEl = el;
      stickRef.current = false;
      el.scrollIntoView({ behavior: "smooth", block: "center" });
      el.classList.add("is-jump-highlight");
      timer = window.setTimeout(() => el.classList.remove("is-jump-highlight"), 2000);
      return true;
    };
    if (!apply()) {
      // Wait one frame for collapsed ProcessGroup auto-expand to mount its children
      raf = window.requestAnimationFrame(() => {
        apply();
      });
    }
    return () => {
      if (raf) window.cancelAnimationFrame(raf);
      if (timer) window.clearTimeout(timer);
      highlightedEl?.classList.remove("is-jump-highlight");
    };
  }, [highlightItem?.id, highlightItem?.nonce]);

  const prefixNodes = useMemo(
    () =>
      prefixSegments.flatMap((seg): VNode[] => {

        if (seg.kind === "process") {
          const node =
            seg.entries.length === 1 ? (
              renderProcessHistoryEntry(seg.entries[0], setLightbox)
            ) : (
              <ProcessGroup
                key={`grp-${seg.key}`}
                entries={seg.entries}
                isLive={false}
                onPreviewImage={setLightbox}
                highlightItem={highlightItem}
              />
            );
          return [node];
        }

        const item = seg.item;
        const tIdx = turnIdxByItemId.get(item.id);
        if (item.kind === "user") {
          const isQueued = Boolean(item.inbox_id);
          const msgText = extractMessageText(item.payload?.content);
          const canFork = Boolean(onForkFromItem && !isQueued);
          const userTime = item.created_at ? formatShortTimeLoc(item.created_at, locale) : "";
          return [
            <div
              key={item.id}
              data-item-id={item.id}
              data-turn-idx={tIdx}
              class="msg-row msg-user"
              onContextMenu={(e) => {
                if (shouldAllowNativeContextMenu(e)) return;
                const menuItems: ContextMenuItem[] = [];
                if (msgText) {
                  menuItems.push({
                    key: "copy",
                    label: t("Copy text"),
                    icon: "copy",
                    onSelect: () => {
                      void copyText(msgText).then((ok) => {
                        if (ok) onToast?.(t("Copied to clipboard"), "ok");
                      });
                    },
                  });
                }
                if (canFork) {
                  menuItems.push({
                    key: "fork",
                    label: t("Fork from here"),
                    icon: "gitBranch",
                    onSelect: () => onForkFromItem?.(item.id),
                  });
                }
                if (isQueued) {
                  if (menuItems.length > 0) menuItems.push({ type: "separator", key: "sep-w" });
                  menuItems.push({
                    key: "withdraw",
                    label: t("Withdraw"),
                    icon: "trash",
                    danger: true,
                    onSelect: () => onWithdraw(item.inbox_id!),
                  });
                }
                if (menuItems.length === 0) return;
                e.preventDefault();
                e.stopPropagation();
                setCtxMenu({ x: e.clientX, y: e.clientY, ariaLabel: t("Context menu"), items: menuItems });
              }}
            >
              <div class="user-bubble">
                <ContentBlocks itemId={item.id} blocks={item.payload?.content} markdown onPreviewImage={setLightbox} />
              </div>
              {(isQueued || msgText || canFork || userTime) && (
                <div class="msg-foot">
                  {(msgText || canFork) && (
                    <span class="msg-copy-wrap">
                      {msgText && <CopyBtn text={msgText} />}
                      {canFork && (
                        <button
                          type="button"
                          class="copy-btn msg-action-btn"
                          title={t("Fork from here")}
                          aria-label={t("Fork from here")}
                          onClick={() => onForkFromItem?.(item.id)}
                        >
                          <Icon n="gitBranch" s={12} />
                        </button>
                      )}
                    </span>
                  )}

                  {userTime && (
                    <span class="meta-time" title={formatAbsTime(item.created_at)}>
                      {userTime}
                    </span>
                  )}

                  {isQueued && (
                    <>
                      <span class="pill pill-queued">{t("queued")}</span>
                      <button type="button" class="btn-ghost btn-xs" onClick={() => onWithdraw(item.inbox_id!)}>
                        {t("Withdraw")}
                      </button>
                    </>
                  )}
                </div>
              )}
            </div>,
          ];
        }

        if (item.kind === "assistant") {
          const msgText = extractMessageText(item.payload?.content);
          const call = item.run_id != null ? callsById.get(item.run_id) : undefined;
          return [
            <div
              key={item.id}
              data-item-id={item.id}
              data-turn-idx={tIdx}
              class="msg-row msg-assistant"
              onContextMenu={(e) => {
                if (shouldAllowNativeContextMenu(e)) return;
                const menuItems: ContextMenuItem[] = [];
                if (msgText) {
                  menuItems.push({
                    key: "copy",
                    label: t("Copy text"),
                    icon: "copy",
                    onSelect: () => {
                      void copyText(msgText).then((ok) => {
                        if (ok) onToast?.(t("Copied to clipboard"), "ok");
                      });
                    },
                  });
                }
                if (onForkFromItem) {
                  menuItems.push({
                    key: "fork",
                    label: t("Fork from here"),
                    icon: "gitBranch",
                    onSelect: () => onForkFromItem(item.id),
                  });
                }
                if (msgText && onPinToCanvas) {
                  menuItems.push({
                    key: "pin",
                    label: t("Pin to Canvas"),
                    icon: "pin",
                    onSelect: () => onPinToCanvas(msgText),
                  });
                }
                if (menuItems.length === 0) return;
                e.preventDefault();
                e.stopPropagation();
                setCtxMenu({ x: e.clientX, y: e.clientY, ariaLabel: t("Context menu"), items: menuItems });
              }}
            >
              <ContentBlocks itemId={item.id} blocks={item.payload?.content} markdown onPreviewImage={setLightbox} />
              {(msgText || call || onForkFromItem || onPinToCanvas || item.created_at) && (
                <AssistantMetaFooter
                  item={item}
                  msgText={msgText}
                  call={call}
                  nodeNameById={nodeNameById}
                  multiNode={multiNode}
                  onForkFromItem={onForkFromItem}
                  onPinToCanvas={onPinToCanvas}
                />
              )}
            </div>,
          ];
        }

        return [<details key={item.id} data-item-id={item.id} class="card">
          <summary class="card-head"><Icon n="chevron" s={13} cls="chev" />
            <strong>{item.kind === "merge_import" ? (locale === "zh" ? "合流导入" : "Merge import") : item.kind}</strong>
            <span class="muted mono truncate">{item.payload.source_message_id || item.payload.covered_head || item.id}</span></summary>
          <div class="card-body"><MessageDetails item={item} onPreview={setLightbox} onFork={onForkFromItem} /></div>
        </details>];
      }),
    [
      prefixSegments,

      turnIdxByItemId,

      callsById,
      nodeNameById,
      multiNode,
      locale,
      t,
      onWithdraw,
      onForkFromItem,
      onPinToCanvas,
      onToast,
      highlightItem,
    ]
  );

  const isRunning = branch?.status === "running" || branch?.status === "pausing";
  const showWorking = isRunning && (!draft || draft.items.length === 0) && !retryNotice;

  const tailNodes: VNode[] = [];
  const draftItems = draft?.items ?? [];
  let firstNonStepIdx = draftItems.length;
  for (let i = 0; i < draftItems.length; i += 1) {
    const kind = draftItems[i].kind;
    if (kind !== "reasoning" && kind !== "function_call") {
      firstNonStepIdx = i;
      break;
    }
  }
  const draftLeadingSteps = firstNonStepIdx > 0 ? draftItems.slice(0, firstNonStepIdx) : [];
  const draftAfter = firstNonStepIdx < draftItems.length ? draftItems.slice(firstNonStepIdx) : [];
  const tailHistoryEntries = trailingProcessSegment?.entries ?? [];
  const totalTailSteps = tailHistoryEntries.length + draftLeadingSteps.length;
  const hasRunningTool = tailHistoryEntries.some(
    (entry) => entry.kind === "function_call" && !entry.outputItem
  );
  const isTailLive =
    draftAfter.length === 0 && (isRunning || hasRunningTool || draftLeadingSteps.length > 0);

  if (totalTailSteps >= 2) {
    const groupKey = trailingProcessSegment
      ? `grp-${trailingProcessSegment.key}`
      : `grp-d-${draft?.run_id ?? "draft"}-${draftLeadingSteps[0].output_index}`;
    tailNodes.push(
      <ProcessGroup
        key={groupKey}
        entries={tailHistoryEntries}
        draftSteps={draftLeadingSteps.length > 0 ? draftLeadingSteps : undefined}
        isLive={isTailLive}
        onPreviewImage={setLightbox}
        highlightItem={highlightItem}
      />
    );
  } else if (tailHistoryEntries.length === 1) {
    tailNodes.push(renderProcessHistoryEntry(tailHistoryEntries[0], setLightbox));
  } else if (draftLeadingSteps.length === 1) {
    const d = draftLeadingSteps[0];
    tailNodes.push(
      d.kind === "reasoning" ? (
        <ReasoningBlock key={`d-${d.output_index}`} streaming text={d.reasoning} />
      ) : (
        <StreamingToolCard key={`d-${d.output_index}`} item={d} />
      )
    );
  }

  for (const d of draftAfter) {
    if (d.kind === "reasoning") {
      tailNodes.push(<ReasoningBlock key={`d-${d.output_index}`} streaming text={d.reasoning} />);
    } else if (d.kind === "function_call") {
      tailNodes.push(<StreamingToolCard key={`d-${d.output_index}`} item={d} />);
    } else {
      tailNodes.push(
        <div key={`d-${d.output_index}`} class="msg-row msg-assistant streaming">
          {d.text ? <Markdown text={d.text} streaming /> : <span class="cursor" />}
        </div>
      );
    }
  }

  const timelineNodes = tailNodes.length > 0 ? [...prefixNodes, ...tailNodes] : prefixNodes;

  return (
    <InspectRun.Provider value={openRun}><div class="timeline-wrap">
      <div class="timeline no-scrollbar" ref={scrollRef} onScroll={onScroll}>
        <div class="timeline-inner">
          {hasMore && (
            <div class="load-more">
              <button type="button" class="btn-ghost btn-sm" disabled={loadingMore} onClick={handleLoadMore}>
                {loadingMore ? t("Loading…") : t("Load earlier")}
              </button>
            </div>
          )}

          {branch && <BranchHistoryControls key={branch.id} branch={branch} head={head} selectHead={setChosenHead}
            fork={onForkFromItem} inspect={openRun} preview={onOpenContextXRay} />}
          {head && prefix.error && <p class="err-inline" role="alert">{prefix.error}</p>}
          {items.length === 0 && !head && !draft && !showWorking && (
            <div class="empty-chat">
              <BrandMark size={32} />
              <h3>{branch?.title || t("Untitled branch")}</h3>
              <div class="empty-badges">
                {activeModel ? (
                  <>
                    <span class="pill mono">{activeModel.model_key}</span>
                    {effortLabel && <span class="pill">{effortLabel}</span>}
                    {multiNode && runNodeName && <span class="pill">@{runNodeName}</span>}
                  </>
                ) : (
                  <>
                    <span class="pill pill-paused">{t("No model selected")}</span>
                    {onOpenSettings && (
                      <button type="button" class="btn-ghost btn-xs" onClick={onOpenSettings}>
                        {t("Configure model")}
                      </button>
                    )}
                  </>
                )}
              </div>
              {activeModel?.context_window_tokens != null && (
                <div class="empty-caps">
                  <span class="mono">{formatTokens(activeModel.context_window_tokens)} {t("ctx")}</span>
                </div>
              )}
            </div>
          )}

          {timelineNodes}

          {showWorking && (
            <div class="thinking-row">
              <span class="dots" aria-hidden="true">
                <i />
                <i />
                <i />
              </span>
              <span>{branch?.status === "pausing" ? t("Pausing after current step…") : t("Working…")}</span>
            </div>
          )}

          {retryNotice && (
            <div class="retry-banner">
              <Icon n="alert" s={14} />
              <span>{t("Upstream retry")} #{retryNotice.attempt}: {retryNotice.reason}</span>
            </div>
          )}
        </div>
      </div>

      {turns.length >= 2 && (
        <nav class="turn-rail" aria-label={t("Conversation turns")}>
          {turns.map((turn, idx) => (
            <button
              key={turn.id}
              type="button"
              class={`turn-tick ${turn.role} ${activeTurn === idx ? "active" : ""}`}
              aria-label={turn.label}
              aria-current={activeTurn === idx ? "location" : undefined}
              onClick={() => {
                scrollRef.current
                  ?.querySelector(`[data-turn-idx="${idx}"]`)
                  ?.scrollIntoView({ behavior: "smooth", block: "start" });
              }}
            >
              <span class="turn-tick-tip" aria-hidden="true">{turn.label}</span>
            </button>
          ))}
        </nav>
      )}

      {showJump && (
        <button
          type="button"
          class={`jump-btn ${Boolean(draft?.items?.length) ? "is-streaming" : ""}`}
          title={t("Jump to latest")}
          aria-label={t("Jump to latest")}
          onClick={jumpBottom}
        >
          {Boolean(draft?.items?.length) && <span class="pulse-dot" />}
          <Icon n="chevronDown" s={15} />
        </button>
      )}

      {inspection && inspection.bid === branch?.id && <RunDialog key={inspection.rid} id={inspection.rid} nodeNameById={nodeNameById} onClose={() => setInspection(null)} />}
      <Lightbox directSrc={lightbox} onClose={closeLightbox} />
      <ContextMenu menu={ctxMenu} onClose={() => setCtxMenu(null)} />
    </div></InspectRun.Provider>
  );
}
