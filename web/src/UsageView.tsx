import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import {
  apiFetch,
  errorMessage,
  formatBytesCompact,
  formatCost,
  formatDuration,
  formatTokens,
  formatTps,
  totalInputTokens,
} from "./api.ts";
import { CallTelemetryDetail } from "./CallTelemetry.tsx";
import { formatRelTimeLoc, statusText, useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type { BranchInfo, CallsSummary, LlmCallInfo, ModelInfo } from "./types.ts";
import { EmptyState, MenuSelect, SkeletonLines, Spinner } from "./ui.tsx";
import type { MenuSelectOption } from "./ui.tsx";

type TimeRange = "all" | "today" | "7d" | "30d";

function sinceForRange(range: TimeRange): number | null {
  const now = Date.now();
  if (range === "today") {
    const d = new Date();
    return new Date(d.getFullYear(), d.getMonth(), d.getDate()).getTime();
  }
  if (range === "7d") return now - 7 * 86400_000;
  if (range === "30d") return now - 30 * 86400_000;
  return null;
}

export interface UsageViewProps {
  models: ModelInfo[];
  branches: BranchInfo[];
  nodeNameById?: Map<string, string>;
  branchFilter: string;
  onChangeBranchFilter: (branchId: string) => void;
  onOpenBranch?: (branchId: string) => void;
  onInspectRun: (branchId: string, runId: string) => void;
}

export function UsageView({
  models,
  branches,
  nodeNameById,
  branchFilter,
  onChangeBranchFilter,
  onOpenBranch,
  onInspectRun,
}: UsageViewProps) {
  const { locale, t } = useI18n();
  const [summary, setSummary] = useState<CallsSummary | null>(null);
  const [calls, setCalls] = useState<LlmCallInfo[]>([]);
  const [range, setRange] = useState<TimeRange>("all");
  const [expandedId, setExpandedId] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [loadingMore, setLoadingMore] = useState(false);
  const [err, setErr] = useState("");
  const request = useRef<AbortController | null>(null);

  const modelsById = useMemo(() => new Map(models.map((m) => [m.id, m])), [models]);
  const branchesById = useMemo(() => new Map(branches.map((b) => [b.id, b])), [branches]);

  const load = async (
    after = "",
    append = false,
    bidOverride?: string,
    rangeOverride?: TimeRange
  ) => {
    request.current?.abort();
    const ctrl = new AbortController();
    request.current = ctrl;
    setErr("");
    if (append) setLoadingMore(true);
    else setLoading(true);
    const bid = (bidOverride !== undefined ? bidOverride : branchFilter).trim();
    const activeRange = rangeOverride !== undefined ? rangeOverride : range;
    const since = sinceForRange(activeRange);

    const sumParams = new URLSearchParams();
    if (bid) sumParams.set("branch_id", bid);
    if (since != null) sumParams.set("since", String(since));
    const sumQ = sumParams.toString() ? `?${sumParams.toString()}` : "";

    const params = new URLSearchParams({ limit: "50" });
    if (bid) params.set("branch_id", bid);
    if (since != null) params.set("since", String(since));
    if (after) params.set("after", after);
    try {
      const [sum, list] = await Promise.all([
        apiFetch<CallsSummary>(`/runs/summary${sumQ}`, { signal: ctrl.signal }),
        apiFetch<LlmCallInfo[]>(`/runs?${params.toString()}`, { signal: ctrl.signal }),
      ]);
      if (ctrl.signal.aborted) return;
      setSummary(sum);
      setCalls((prev) => (append ? [...prev, ...list] : list));
    } catch (e) {
      if (!ctrl.signal.aborted) setErr(errorMessage(e));
    } finally {
      if (!ctrl.signal.aborted) {
        setLoading(false);
        setLoadingMore(false);
      }
    }
  };

  useEffect(() => {
    void load("", false, branchFilter, range);
    return () => request.current?.abort();
  }, [branchFilter, range]);

  const totalInput = totalInputTokens(summary);
  const cacheRate =
    totalInput > 0 && summary ? Math.round((summary.cache_read_tokens / totalInput) * 100) : 0;

  const branchOptions = useMemo<MenuSelectOption[]>(
    () => [
      { value: "", label: t("All branches") },
      ...branches.map((b) => ({
        value: b.id,
        label: b.title || t("Untitled branch"),
        sublabel: b.id.slice(0, 14),
      })),
    ],
    [branches, t]
  );

  const hasFilter = Boolean(branchFilter || range !== "all");

  return (
    <div class="workspace-page no-scrollbar">
      <div class="workspace-page-inner">
        {err && <div class="err-inline" role="alert">{err}</div>}

        <div class="usage-toolbar">
          <MenuSelect
            className="usage-filter-select"
            placement="bottom"
            align="left"
            searchable
            allowCustomValue
            searchPlaceholder={t("Filter or paste branch ID…")}
            emptyText={t("No matching branches")}
            value={branchFilter}
            fallbackLabel={branchFilter || undefined}
            options={branchOptions}
            ariaLabel={t("Branches")}
            onChange={(val) => onChangeBranchFilter(val)}
          />
          <div class="segmented" role="group" aria-label={t("Time range")}>
            {(
              [
                ["today", t("Today")],
                ["7d", t("7d")],
                ["30d", t("30d")],
                ["all", t("All time")],
              ] as const
            ).map(([val, label]) => (
              <button
                key={val}
                type="button"
                class={`seg-btn ${range === val ? "active" : ""}`}
                aria-pressed={range === val}
                onClick={() => setRange(val)}
              >
                {label}
              </button>
            ))}
          </div>
          <button
            type="button"
            class="btn-ghost btn-sm"
            disabled={loading}
            onClick={() => void load("", false)}
          >
            {loading ? <Spinner size={12} /> : <Icon n="refresh" s={12} />}
            <span>{loading ? t("Loading…") : t("Refresh")}</span>
          </button>
        </div>

        {loading && !summary ? (
          <div class="panel">
            <SkeletonLines rows={4} />
          </div>
        ) : summary ? (
          <>
            <div class="kpi-grid">
              <div class="kpi">
                <span class="meta-inline">
                  <span>{t("Total Cost")}</span>
                  {(summary.cache_saved_nano_usd ?? 0) > 0 && (
                    <span class="obs-ok-text xs mono">
                      {t("saved")} {formatCost(summary.cache_saved_nano_usd)}
                    </span>
                  )}
                </span>
                <strong class="mono">{formatCost(summary.cost_nano_usd)}</strong>
              </div>
              <div class="kpi">
                <span class="meta-inline">
                  <span>{t("Calls")}</span>
                  {summary.failed_count > 0 && (
                    <span class="err-text">{summary.failed_count} {t("err")}</span>
                  )}
                  {(summary.retry_total ?? 0) > 0 && (
                    <span class="muted xs">{summary.retry_total} {t("retries")}</span>
                  )}
                </span>
                <strong class="mono">{summary.succeeded_count} / {summary.call_count}</strong>
              </div>
              <div class="kpi">
                <span>{t("Input")} ({cacheRate}% {t("cached")})</span>
                <strong class="mono">{formatTokens(totalInput)}</strong>
              </div>
              <div class="kpi">
                <span class="meta-inline">
                  <span>{t("Output")}</span>
                  {(summary.reasoning_tokens ?? 0) > 0 && (
                    <span class="muted xs mono">
                      {formatTokens(summary.reasoning_tokens)} {t("reasoning")}
                    </span>
                  )}
                </span>
                <strong class="mono">{formatTokens(summary.output_tokens)}</strong>
              </div>
            </div>

            {(summary.avg_ttft_ms != null ||
              summary.avg_net_tps != null ||
              (summary.total_request_bytes ?? 0) > 0 ||
              (summary.total_response_bytes ?? 0) > 0) && (
              <div class="obs-strip mono small">
                {summary.avg_ttft_ms != null && (
                  <span>
                    <span class="muted">{t("Avg TTFT")}</span> {formatDuration(summary.avg_ttft_ms)}
                  </span>
                )}
                {summary.avg_net_tps != null && (
                  <span>
                    <span class="muted">{t("Avg Speed")}</span> {formatTps(summary.avg_net_tps)}
                  </span>
                )}
                {summary.avg_duration_ms != null && (
                  <span>
                    <span class="muted">{t("Avg Duration")}</span> {formatDuration(summary.avg_duration_ms)}
                  </span>
                )}
                {((summary.total_request_bytes ?? 0) > 0 || (summary.total_response_bytes ?? 0) > 0) && (
                  <span>
                    <span class="muted">{t("Traffic")}</span> ↑{formatBytesCompact(summary.total_request_bytes ?? 0)} / ↓{formatBytesCompact(summary.total_response_bytes ?? 0)}
                  </span>
                )}
              </div>
            )}
          </>
        ) : null}

        <section class="panel usage-calls-panel">
          <div class="panel-head">
            <h4>{t("Recent LLM calls")}</h4>
            {branchFilter && onOpenBranch && branchesById.has(branchFilter) && (
              <button
                type="button"
                class="btn-ghost btn-xs"
                onClick={() => onOpenBranch(branchFilter)}
              >
                <Icon n="chat" s={12} />
                <span>{t("Open conversation")}</span>
              </button>
            )}
          </div>

          <div class="item-list">
            {loading && calls.length === 0 ? (
              <SkeletonLines rows={5} compact />
            ) : calls.length === 0 ? (
              <EmptyState
                compact
                icon="chart"
                title={t("No calls recorded for this filter.")}
                description={
                  hasFilter
                    ? t("Adjust the branch or time range to inspect earlier usage.")
                    : t("Send a message in any conversation to track tokens, speed, and cost.")
                }
                actions={
                  hasFilter ? (
                    <button
                      type="button"
                      class="btn-ghost btn-xs"
                      onClick={() => {
                        onChangeBranchFilter("");
                        setRange("all");
                      }}
                    >
                      {t("Reset filters")}
                    </button>
                  ) : undefined
                }
              />
            ) : (
              calls.map((c) => {
                const model = modelsById.get(c.model_id);
                const br = c.branch_id != null ? branchesById.get(c.branch_id) : undefined;
                const durMs =
                  c.duration_ms ??
                  (c.finished_at != null ? Math.max(0, c.finished_at - c.started_at) : null);
                const expanded = expandedId === c.id;
                return (
                  <div key={c.id} class="call-row">
                    <button
                      type="button"
                      class="call-head small"
                      aria-expanded={expanded}
                      onClick={() => setExpandedId(expanded ? null : c.id)}
                    >
                      <div class="call-head-main">
                        <div class="row gap-1" style="flex-wrap:wrap">
                          <span class="mono">{model ? model.model_key : c.model_id}</span>
                          <span class={`pill pill-${c.outcome}`}>{statusText(c.outcome, locale)} · #{c.attempt_no}</span>
                          {c.reasoning_effort && <span class="pill">{c.reasoning_effort}</span>}
                          {c.cache_ttl && <span class="pill">TTL {c.cache_ttl}</span>}
                          {(c.retry_count ?? 0) > 0 && (
                            <span class="pill pill-paused xs">+{c.retry_count} {t("retries")}</span>
                          )}
                        </div>
                        <div class="meta-inline muted">
                          <span class="truncate">
                            {c.branch_id != null ? br?.title || t("Untitled branch") : t("deleted")}
                          </span>
                          {c.ttft_ms != null && <span class="mono">TTFT {formatDuration(c.ttft_ms)}</span>}
                          {c.net_tps != null && c.net_tps > 0 && (
                            <span class="mono">{formatTps(c.net_tps)}</span>
                          )}
                          {durMs != null && <span class="mono">{formatDuration(durMs)}</span>}
                          {(c.request_bytes != null || c.response_bytes != null) && (
                            <span class="mono">
                              ↑{formatBytesCompact(c.request_bytes ?? 0)} ↓{formatBytesCompact(c.response_bytes ?? 0)}
                            </span>
                          )}
                          <span>{formatRelTimeLoc(c.started_at, locale)}</span>
                        </div>
                        {c.error_summary && <div class="err-text truncate">{c.error_summary}</div>}
                      </div>
                      <div class="call-head-metrics mono">
                        <div>{formatCost(c.cost_nano_usd)}</div>
                        <div class="muted small">
                          {formatTokens(totalInputTokens(c))} → {formatTokens(c.output_tokens)}
                        </div>
                      </div>
                    </button>
                    {expanded && <>
                      {c.branch_id && <button class="btn-ghost btn-xs" onClick={() => onInspectRun(c.branch_id!, c.id)}>
                        <Icon n="eye" s={13} />{locale === "zh" ? "查看本次实际输入" : "Inspect sent input"}
                      </button>}
                      <CallTelemetryDetail call={c} nodeNameById={nodeNameById} showRawJson />
                    </>}
                  </div>
                );
              })
            )}
            {calls.length > 0 && calls.length % 50 === 0 && (
              <div class="row" style="justify-content:center;padding-top:12px">
                <button
                  type="button"
                  class="btn-ghost btn-sm"
                  disabled={loadingMore}
                  onClick={() => void load(calls[calls.length - 1].id, true)}
                >
                  {loadingMore && <Spinner size={12} />}
                  <span>{loadingMore ? t("Loading…") : t("Load more")}</span>
                </button>
              </div>
            )}
          </div>
        </section>
      </div>
    </div>
  );
}
