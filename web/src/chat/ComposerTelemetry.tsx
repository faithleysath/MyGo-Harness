import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { errorMessage } from "../shared/errors.ts";
import {
  formatBytesCompact,
  formatCost,
  formatTokens,
  formatTps,
  totalCallTokens,
  totalInputTokens,
} from "../shared/format.ts";
import { getBranchDiagnostics } from "../api/branches.ts";
import { useI18n } from "../shared/i18n.ts";
import { Icon } from "../ui/Icons.tsx";
import { CopyBtn } from "../ui/ui.tsx";
import type { BranchDiagnostics, ModelInfo } from "../shared/types.ts";
import type { ComposerProps } from "./Composer.tsx";

const RING_CIRCUMFERENCE = 2 * Math.PI * 5.5;

type TelemetryProps = Pick<ComposerProps, "branch" | "summary" | "items" | "callsById" | "onOpenUsage" | "onOpenContextXRay"> & {
  currentModel?: ModelInfo;
};

export function ComposerTelemetry({
  branch, summary, items = [], callsById, currentModel, onOpenUsage, onOpenContextXRay,
}: TelemetryProps) {
  const { locale, t } = useI18n();
  const [diagOpen, setDiagOpen] = useState(false);
  const [diag, setDiag] = useState<BranchDiagnostics | null>(null);
  const [diagLoading, setDiagLoading] = useState(false);
  const [diagErr, setDiagErr] = useState("");
  const diagAnchorRef = useRef<HTMLDivElement>(null);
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

    let turns = 0;
    let tps: number | null = null;
    for (let i = items.length - 1; i >= 0; i -= 1) {
      const it = items[i];
      if (it.kind === "user" && !it.inbox_id) turns += 1;
      if (tps == null && it.run_id && callsById) {
        const c = callsById.get(it.run_id);
        if (c && c.net_tps != null && c.net_tps > 0) tps = c.net_tps;
      }
    }
    if (tps == null && summary?.avg_net_tps != null && summary.avg_net_tps > 0) {
      tps = summary.avg_net_tps;
    }
    return { turnCount: turns, latestTps: tps };
  }, [items, callsById, summary?.avg_net_tps]);

  useEffect(() => {
    setDiagOpen(false);
    setDiag(null);
    setDiagErr("");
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

  if (!summary || summary.call_count <= 0) return null;
  return (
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
            const totalBytes = Math.max(1, cb.payload_bytes);
            return (
              <div class="diag-body small">
                <div class="obs-section">
                  <div class="obs-sec-head">
                    <span class="muted">{t("Context composition")}</span>
                    <span class="mono muted">
                      {cb.truncated ? cb.sampled_messages + "/" + cb.total_messages : cb.total_messages} {t("items")} / {formatBytesCompact(cb.payload_bytes)}
                      {cb.referenced_media_bytes > 0 ? ` + ${formatBytesCompact(cb.referenced_media_bytes)} ${t("media")}` : ""}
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

                {cb.missing_parts.length > 0 && (
                  <div class="obs-warn-row xs">
                    <Icon n="alert" s={12} />
                    <span>
                      {t("Missing attachments")}:{" "}
                      <strong class="mono">{cb.missing_parts.length}</strong>
                    </span>
                  </div>
                )}

                {cb.cache_breaks.length > 0 && (() => {
                  const lastBreak = cb.cache_breaks[cb.cache_breaks.length - 1];
                  return (
                    <div class="obs-warn-row xs">
                      <Icon n="alert" s={12} />
                      <span>
                        {t("Prompt cache breaks")}:{" "}
                        <strong class="mono">{cb.cache_breaks.length}</strong> ({locale === "zh" ? "最近位置" : "Last position"} #{lastBreak.input_end_position}, {locale === "zh" ? "上次命中" : "Previously cached"} {formatTokens(lastBreak.prev_cache_read_tokens)} tok)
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
                      <div key={ev.inbox_id} class="meta-inline mono xs muted">
                        <span>{ev.task_id}</span>
                        <span>{ev.event} #{ev.sequence}</span>
                      </div>
                    ))}
                  </div>
                )}

                <div class="meta-inline mono xs muted">
                  <span>needs_model:{diag.state_machine.needs_model ? "yes" : "no"}</span>
                  <span>subs:{diag.state_machine.active_subscribers}</span>
                  <span>{locale === "zh" ? "分支头" : "Heads"} {diag.heads.length}</span>
                </div>

                {cb.top_messages.length > 0 && (
                  <details class="obs-l3-details">
                    <summary class="obs-l3-summary xs" style="justify-content:flex-start">
                      <Icon n="chevron" s={11} cls="chev" />
                      <span>{t("Top heavy items")} ({cb.top_messages.length})</span>
                    </summary>
                    <div class="diag-top-list">
                      {cb.top_messages.map((it) => {
                        return (
                          <div key={it.message_id} class="diag-top-row xs">
                            <div class="row gap-1" style="justify-content:space-between">
                              <span class="row gap-1" style="min-width:0">
                                <span class="pill mono">#{it.position}</span>
                                <span class={`kind-badge kind-${it.kind} mono`}>{it.kind}</span>

                              </span>
                              <span class="mono muted" style="flex-shrink:0">
                                {formatBytesCompact(it.payload_bytes)}
                                {it.media_bytes > 0 ? ` + ${formatBytesCompact(it.media_bytes)}` : ""}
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
            title={locale === "zh" ? "上下文透视" : "Context X-Ray"}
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
  );
}
