import { useEffect, useState } from "preact/hooks";
import { errorMessage, formatTokens, getContextPreview } from "./api.ts";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { Markdown } from "./markdown.tsx";
import type { ContextPreviewResp, ContextPreviewSegment } from "./types.ts";
import { ModalDialog } from "./ui.tsx";

export interface ContextXRayModalProps {
  branchId: string;
  onClose: () => void;
  onOpenBlock?: (blockId: string) => void;
  onJumpToItem?: (itemId: string) => void;
  onLocateTurn?: (turnId: string) => void;
}

function categoryMeta(cat: string, zh: boolean): { label: string; color: string } {
  switch (cat) {
    case "pointer":
      return { label: zh ? "指针快照" : "Pointer", color: "#8b5cf6" };
    case "delta":
      return { label: zh ? "增量通知" : "Delta", color: "#f59e0b" };
    case "skills":
      return { label: zh ? "技能目录" : "Skills", color: "#06b6d4" };
    case "checkpoint":
      return { label: zh ? "压缩检查点" : "Checkpoint", color: "#10b981" };
    case "tool":
      return { label: zh ? "工具调用" : "Tool", color: "#6366f1" };
    case "ephemeral":
      return { label: zh ? "临时钩子" : "Ephemeral", color: "#ec4899" };
    case "skipped":
      return { label: zh ? "已跳过" : "Skipped", color: "#64748b" };
    default:
      return { label: zh ? "对话消息" : "Message", color: "#3b82f6" };
  }
}

function pctLabel(tok: number, total: number): string {
  if (total <= 0 || tok <= 0) return "0%";
  const p = (tok / total) * 100;
  return p < 0.1 ? "<0.1%" : `${p.toFixed(1)}%`;
}

export function ContextXRayModal({
  branchId,
  onClose,
  onOpenBlock,
  onJumpToItem,
  onLocateTurn,
}: ContextXRayModalProps) {
  const { locale } = useI18n();
  const zh = locale === "zh";
  const [data, setData] = useState<ContextPreviewResp | null>(null);
  const [loading, setLoading] = useState(true);
  const [err, setErr] = useState("");
  const [expanded, setExpanded] = useState<Set<string>>(() => new Set(["sys-0"]));
  const [rawKeys, setRawKeys] = useState<Set<string>>(() => new Set());
  const [filterCat, setFilterCat] = useState<string>("all");

  const load = () => {
    setLoading(true);
    setErr("");
    getContextPreview(branchId)
      .then((res) => setData(res))
      .catch((e) => setErr(errorMessage(e)))
      .finally(() => setLoading(false));
  };

  useEffect(() => {
    load();
  }, [branchId]);

  const toggle = (key: string) => {
    setExpanded((prev) => {
      const next = new Set(prev);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });
  };

  const toggleRaw = (key: string) => {
    setRawKeys((prev) => {
      const next = new Set(prev);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });
  };

  const budget = data?.budget;
  const totalTok = budget?.total_tokens || 0;
  const maxWin = data?.context_window_tokens || Math.max(totalTok, 1);
  const denom = Math.max(totalTok, 1);
  const pctUsed = data?.context_window_tokens
    ? Math.min(100, (totalTok / data.context_window_tokens) * 100)
    : null;

  const segments: ContextPreviewSegment[] = data?.segments || [];
  const filteredSegments =
    filterCat === "all"
      ? segments
      : segments.filter((s) =>
          filterCat === "pointers"
            ? s.category === "pointer" || s.category === "delta" || s.category === "skills"
            : filterCat === "history"
              ? s.category === "history" || s.category === "user" || s.category === "checkpoint"
              : s.category === filterCat
        );

  const cacheBreakIdx = budget?.cache_breakpoint_index ?? null;

  return (
    <ModalDialog
      open
      onClose={onClose}
      ariaLabel={zh ? "模型上下文透视 (0% 黑箱)" : "Model Context X-Ray (0% Black-Box)"}
      className="modal xray-modal"
    >
      <div class="modal-head">
        <div class="row gap-2">
          <Icon n="eye" s={16} />
          <h3>{zh ? "模型上下文透视 (0% 黑箱)" : "Model Context X-Ray (0% Black-Box)"}</h3>
        </div>
        <button type="button" class="btn-icon btn-xs" aria-label="Close" onClick={onClose}>
          <Icon n="x" s={15} />
        </button>
      </div>
      <div class="xray-wrap">
        <div class="xray-toolbar">
          <div class="row gap-2" style={{ flexWrap: "wrap" }}>
            {data && (
              <>
                <span class="pill xs mono">{data.model_key}</span>
                <span class="pill xs">{data.protocol}</span>
                {data.context_window_tokens && (
                  <span class="pill xs mono">
                    {formatTokens(totalTok)} / {formatTokens(data.context_window_tokens)}
                    {pctUsed !== null ? ` (${pctUsed.toFixed(1)}%)` : ""}
                  </span>
                )}
              </>
            )}
          </div>
          <button type="button" class="btn-ghost btn-xs" onClick={load} disabled={loading}>
            <Icon n="refresh" s={12} /> {zh ? "刷新" : "Refresh"}
          </button>
        </div>

        {err && <div class="err-box">{err}</div>}
        {loading && !data && (
          <div class="muted text-sm" style={{ padding: "24px 0", textAlign: "center" }}>
            {zh ? "正在计算下一次请求将发送给模型的完整上下文…" : "Computing exact wire context…"}
          </div>
        )}

        {data && budget && (
          <>
            {/* Proportional Token Budget Bar */}
            <div class="xray-budget-card">
              <div class="xray-budget-bar" title={`Total ~${formatTokens(totalTok)} tokens`}>
                {[
                  { label: zh ? "系统提示词" : "System", val: budget.system_tokens, color: "#3b82f6" },
                  { label: zh ? "工具定义" : "Tools", val: budget.tools_tokens, color: "#6366f1" },
                  {
                    label: zh ? "指针/增量/技能" : "Pointers & Deltas",
                    val: budget.pointers_and_deltas_tokens,
                    color: "#8b5cf6",
                  },
                  { label: zh ? "对话历史" : "History", val: budget.history_tokens, color: "#10b981" },
                  { label: zh ? "临时钩子" : "Ephemeral", val: budget.ephemeral_tokens, color: "#ec4899" },
                ]
                  .filter((x) => x.val > 0)
                  .map((seg) => (
                    <div
                      key={seg.label}
                      class="xray-bar-seg"
                      style={{
                        width: `${Math.max(1.5, (seg.val / denom) * 100)}%`,
                        background: seg.color,
                      }}
                      title={`${seg.label}: ~${formatTokens(seg.val)} tokens (${pctLabel(seg.val, denom)})`}
                    />
                  ))}
              </div>
              <div class="xray-budget-legend">
                <span>
                  <i style={{ background: "#3b82f6" }} /> {zh ? "系统" : "System"} {formatTokens(budget.system_tokens)} ({pctLabel(budget.system_tokens, denom)})
                </span>
                <span>
                  <i style={{ background: "#6366f1" }} /> {zh ? "工具" : "Tools"} {formatTokens(budget.tools_tokens)} ({pctLabel(budget.tools_tokens, denom)})
                </span>
                <span>
                  <i style={{ background: "#8b5cf6" }} /> {zh ? "指针/增量" : "Pointers/Deltas"}{" "}
                  {formatTokens(budget.pointers_and_deltas_tokens)} ({pctLabel(budget.pointers_and_deltas_tokens, denom)})
                </span>
                <span>
                  <i style={{ background: "#10b981" }} /> {zh ? "历史" : "History"} {formatTokens(budget.history_tokens)} ({pctLabel(budget.history_tokens, denom)})
                </span>
                {budget.ephemeral_tokens > 0 && (
                  <span>
                    <i style={{ background: "#ec4899" }} /> {zh ? "临时" : "Ephemeral"}{" "}
                    {formatTokens(budget.ephemeral_tokens)} ({pctLabel(budget.ephemeral_tokens, denom)})
                  </span>
                )}
                <span class="xray-cache-pill">
                  ⚡ {zh ? "已缓存前缀" : "Cached prefix"} ~{formatTokens(budget.cached_prefix_tokens)}
                </span>
              </div>
              {data.context_window_tokens && (
                <div class="xray-win-meter">
                  <div
                    class="xray-win-fill"
                    style={{ width: `${Math.min(100, (totalTok / maxWin) * 100)}%` }}
                  />
                </div>
              )}
            </div>

            {/* System Prompt & Tools (always part of cached prefix) */}
            <div class="xray-section">
              <div class="xray-section-title">
                {zh ? "1. 系统提示词与工具（静态前缀，命中 Prompt Cache）" : "1. System Prompt & Tools (Static Cached Prefix)"}
              </div>
              {data.system_segments.map((ss, idx) => {
                const key = `sys-${idx}`;
                const open = expanded.has(key);
                const isRaw = rawKeys.has(key);
                return (
                  <div key={key} class="xray-seg-card cached">
                    <div class="xray-seg-head" onClick={() => toggle(key)}>
                      <div class="row gap-2">
                        <Icon n={open ? "chevronDown" : "chevron"} s={13} />
                        <span class="pill xs" style={{ background: "#3b82f622", color: "#3b82f6" }}>
                          SYSTEM
                        </span>
                        <strong>{ss.label}</strong>
                        <span class="muted text-xs mono">{ss.source}</span>
                      </div>
                      <div class="row gap-2">
                        {open && (
                          <button
                            type="button"
                            class="btn-ghost btn-xs"
                            onClick={(e) => {
                              e.stopPropagation();
                              toggleRaw(key);
                            }}
                          >
                            {isRaw ? "Markdown" : "Raw"}
                          </button>
                        )}
                        <span class="mono text-xs muted">
                          ~{formatTokens(ss.est_tokens)} tok · {pctLabel(ss.est_tokens, denom)}
                        </span>
                      </div>
                    </div>
                    {open &&
                      (isRaw ? (
                        <pre class="xray-seg-pre">{ss.text}</pre>
                      ) : (
                        <div class="xray-seg-md">
                          <Markdown text={ss.text} />
                        </div>
                      ))}
                  </div>
                );
              })}

              <div class="xray-seg-card cached">
                <div class="xray-seg-head" onClick={() => toggle("tools")}>
                  <div class="row gap-2">
                    <Icon n={expanded.has("tools") ? "chevronDown" : "chevron"} s={13} />
                    <span class="pill xs" style={{ background: "#6366f122", color: "#6366f1" }}>
                      TOOLS ({data.tools_summary.length})
                    </span>
                    <strong>{data.tools_summary.map((t) => t.name).join(", ")}</strong>
                  </div>
                  <span class="mono text-xs muted">
                    ~{formatTokens(budget.tools_tokens)} tok · {pctLabel(budget.tools_tokens, denom)}
                  </span>
                </div>
                {expanded.has("tools") && (
                  <div class="xray-tools-list">
                    {data.tools_summary.map((tool) => (
                      <div key={tool.name} class="xray-tool-item">
                        <div class="row justify-between">
                          <code class="mono">{tool.name}</code>
                          <span class="mono text-xs muted">
                            ~{formatTokens(tool.est_tokens)} tok · {pctLabel(tool.est_tokens, denom)}
                          </span>
                        </div>
                        <div class="muted text-xs" style={{ marginTop: 4, whiteSpace: "pre-wrap" }}>
                          {tool.description}
                        </div>
                      </div>
                    ))}
                  </div>
                )}
              </div>
            </div>

            {/* Ordered Wire Context Segments */}
            <div class="xray-section">
              <div class="xray-section-head">
                <div class="xray-section-title">
                  {zh ? `2. 有序消息流 (${segments.length} 段)` : `2. Ordered Wire Context (${segments.length} segments)`}
                </div>
                <div class="row gap-1">
                  {[
                    { id: "all", label: zh ? "全部" : "All" },
                    { id: "pointers", label: zh ? "指针/增量/技能" : "Pointers & Deltas" },
                    { id: "history", label: zh ? "对话" : "Messages" },
                    { id: "tool", label: zh ? "工具" : "Tools" },
                    { id: "ephemeral", label: zh ? "临时" : "Ephemeral" },
                  ].map((tab) => (
                    <button
                      key={tab.id}
                      type="button"
                      class={filterCat === tab.id ? "btn-primary btn-xs" : "btn-ghost btn-xs"}
                      onClick={() => setFilterCat(tab.id)}
                    >
                      {tab.label}
                    </button>
                  ))}
                </div>
              </div>

              {filteredSegments.length === 0 ? (
                <div class="muted text-xs" style={{ padding: "12px 0" }}>
                  {zh ? "当前筛选下暂无上下文分段。" : "No context segments match this filter."}
                </div>
              ) : (
                filteredSegments.map((seg) => {
                  const key = `seg-${seg.index}`;
                  const open = expanded.has(key);
                  const isRaw = rawKeys.has(key);
                  const meta = categoryMeta(seg.category, zh);
                  const showCacheLineAfter =
                    filterCat === "all" && cacheBreakIdx !== null && seg.index === cacheBreakIdx;
                  return (
                    <div key={key}>
                      <div class={`xray-seg-card ${seg.cached ? "cached" : "uncached"}`}>
                        <div class="xray-seg-head" onClick={() => toggle(key)}>
                          <div class="row gap-2" style={{ minWidth: 0, flexWrap: "wrap" }}>
                            <Icon n={open ? "chevronDown" : "chevron"} s={13} />
                            <span class="mono text-xs muted">#{seg.index + 1}</span>
                            <span
                              class="pill xs"
                              style={{ background: `${meta.color}22`, color: meta.color }}
                            >
                              {meta.label}
                            </span>
                            <span class="pill xs mono">{seg.role}</span>
                            <span class="truncate">{seg.source_label}</span>
                            {seg.block_id && onOpenBlock && (
                              <button
                                type="button"
                                class="btn-ghost btn-xs mono"
                                title={zh ? "打开关联 Block" : "Open linked block"}
                                onClick={(e) => {
                                  e.stopPropagation();
                                  onOpenBlock(seg.block_id!);
                                }}
                              >
                                <Icon n="box" s={11} /> {seg.block_id}
                              </button>
                            )}
                            {seg.pointer_id && !seg.block_id && (
                              <span class="pill xs mono">{seg.pointer_id}</span>
                            )}
                            {seg.item_id && onJumpToItem && (
                              <button
                                type="button"
                                class="btn-ghost btn-xs"
                                title={zh ? "跳转到对话中的该消息" : "Jump to message in chat"}
                                onClick={(e) => {
                                  e.stopPropagation();
                                  onJumpToItem(seg.item_id!);
                                }}
                              >
                                <Icon n="message" s={11} /> {zh ? "定位消息" : "Message"}
                              </button>
                            )}
                            {seg.turn_id && onLocateTurn && (
                              <button
                                type="button"
                                class="btn-ghost btn-xs"
                                title={zh ? "在画布上定位此轮卡片" : "Locate turn card on canvas"}
                                onClick={(e) => {
                                  e.stopPropagation();
                                  onLocateTurn(seg.turn_id!);
                                }}
                              >
                                <Icon n="network" s={11} /> {zh ? "画布卡片" : "Turn"}
                              </button>
                            )}
                          </div>
                          <div class="row gap-2">
                            {open && (
                              <button
                                type="button"
                                class="btn-ghost btn-xs"
                                onClick={(e) => {
                                  e.stopPropagation();
                                  toggleRaw(key);
                                }}
                              >
                                {isRaw ? "Markdown" : "Raw"}
                              </button>
                            )}
                            {seg.cached && (
                              <span class="text-xs" style={{ color: "#10b981" }} title="Prompt cache hit">
                                ⚡
                              </span>
                            )}
                            <span class="mono text-xs muted">
                              ~{formatTokens(seg.est_tokens)} tok · {pctLabel(seg.est_tokens, denom)}
                            </span>
                          </div>
                        </div>

                        {seg.media_items && seg.media_items.length > 0 && (
                          <div class="xray-media-strip">
                            {seg.media_items.map((m, mi) => (
                              <div
                                key={mi}
                                class={`xray-media-badge ${m.degraded ? "is-degraded" : "is-inline"}`}
                                title={m.note || ""}
                              >
                                <Icon n={m.degraded ? "fileText" : "image"} s={11} />
                                <span>{m.filename || m.kind}</span>
                                <span class="mono muted">({m.mime_type})</span>
                                <span class="pill xs">
                                  {m.degraded
                                    ? zh
                                      ? "降级为元数据"
                                      : "Degraded"
                                    : zh
                                      ? "直传模态"
                                      : "Inline"}
                                </span>
                                {m.vfs_path && <span class="mono muted">{m.vfs_path}</span>}
                              </div>
                            ))}
                          </div>
                        )}

                        {open &&
                          (isRaw ? (
                            <pre class="xray-seg-pre">
                              {seg.content_preview || (zh ? "(空内容)" : "(empty)")}
                            </pre>
                          ) : (
                            <div class="xray-seg-md">
                              <Markdown text={seg.content_preview || (zh ? "(空内容)" : "(empty)")} />
                            </div>
                          ))}
                      </div>

                      {showCacheLineAfter && (
                        <div class="xray-cache-divider">
                          <span>
                            ⚡ {zh ? "以上为上次请求已命中的 Prompt Cache 前缀" : "Prompt Cache Prefix Breakpoint (above cached)"}
                          </span>
                        </div>
                      )}
                    </div>
                  );
                })
              )}
            </div>
          </>
        )}
      </div>
    </ModalDialog>
  );
}
