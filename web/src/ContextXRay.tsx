import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { ApiError, apiFetch, errorMessage, formatAbsTime, formatBytesCompact, formatTokens } from "./api.ts";
import { onSubmitComposer, selectFrozenPlan, sendFrozenPlan, useAppSelector } from "./appStore.ts";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type { ContextPreviewResp, ContextPreviewSegment } from "./types.ts";
import { CopyBtn, ModalDialog } from "./ui.tsx";

export interface ContextXRayModalProps {
  branchId: string;
  runId?: string;
  planId?: string;
  onClose: () => void;
  onOpenBlock?: (entryId: string) => void;
  onJumpToItem?: (messageId: string) => void;
}

const PAGE = 48;

function Segment({ segment, index, plan, onJump }: {
  segment: ContextPreviewSegment;
  index: number;
  plan: ContextPreviewResp;
  onJump?: (id: string) => void;
}) {
  const { locale } = useI18n();
  const zh = locale === "zh";
  const [open, setOpen] = useState(false);
  return <details class="xray-seg card" open={open} onToggle={(e) => setOpen(e.currentTarget.open)}>
    <summary class="card-head">
      <Icon n="chevron" s={12} cls="chev" />
      <span class="muted mono">#{index + 1}</span>
      <strong>{segment.kind}</strong><span class="muted mono truncate" title={segment.source}>{segment.source}</span>
      <span class="card-spacer" /><span class="pill xs">{segment.status}</span>
      {segment.cache_breakpoint && <span class="pill xs">{zh ? "协议断点" : "Breakpoint"}</span>}
    </summary>
    {open && <div class="card-body">
      <div class="row gap-2"><span class="mono">{segment.role} · {segment.source}</span>
        {onJump && segment.source.startsWith("msg_") && <button class="btn-ghost btn-xs" onClick={() => onJump(segment.source)}>{zh ? "定位消息" : "Locate message"}</button>}
        {segment.wire && <CopyBtn text={segment.wire} />}
      </div>
      {segment.origin && <p class="muted mono">{zh ? "来源" : "Origin"} · {segment.origin}</p>}
      {segment.reason && <p>{segment.reason}</p>}
      {segment.wire && <pre class="code-box">{segment.wire}</pre>}
      {segment.media_sources.map((i) => {
        const file = plan.media[i];
        if (!file) return null;
        const offsets = segment.insertions.filter((x) => x.media === i).map((x) => x.offset);
        return <div key={i} class="xray-media small"><strong>{file.filename}</strong> · {file.mime_type} · {formatBytesCompact(file.byte_len)}
          {offsets.length > 0 && <div>{zh ? "Base64 插入位置（字节）" : "Base64 insertion offsets (bytes)"} · {offsets.join(", ")}</div>}
          <div class="muted mono">{file.blob_hash}</div></div>;
      })}
    </div>}
  </details>;
}

export function ContextXRayModal(props: ContextXRayModalProps) {
  return <PlanDialog key={[props.branchId, props.runId, props.planId].join(":")} {...props} />;
}

function PlanDialog({ branchId, runId, planId, onClose, onOpenBlock, onJumpToItem }: ContextXRayModalProps) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const selected = useAppSelector((s) => s.frozenPlans[branchId]);
  const composer = useAppSelector((s) => s.composers[branchId]);
  const uploading = useAppSelector((s) => Boolean(s.uploadingByBid[branchId]));
  const sending = useAppSelector((s) => Boolean(s.sendingByBid[branchId]));
  const branch = useAppSelector((s) => s.branches.find((b) => b.id === branchId));
  const hasDraft = Boolean(composer?.text.trim() || composer?.attachments.length || composer?.nodeRefs?.length);
  const history = Boolean(runId || planId);
  const [data, setData] = useState<ContextPreviewResp | null>(null);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState("");
  const [filter, setFilter] = useState("");
  const [limit, setLimit] = useState(PAGE);
  const [details, setDetails] = useState(false);
  const [generation, setGeneration] = useState(0);
  const [conflict, setConflict] = useState(false);
  const request = useRef<AbortController | null>(null);
  const writing = useRef(false);
  const staged = useRef<ContextPreviewResp | null>(null);
  const path = runId ? `/runs/${encodeURIComponent(runId)}/plan` : (planId || selected)
    ? `/plans/${encodeURIComponent((planId || selected)!)}` : `/branches/${encodeURIComponent(branchId)}/context-preview`;
  const live = !history && !selected;
  const showError = (error: unknown) => {
    const changed = error instanceof ApiError ? (error.data as { changed_dependencies?: string[] } | null)?.changed_dependencies : null;
    const message = errorMessage(error);
    const extra = changed?.filter((part) => !message.includes(part));
    setErr(message + (extra?.length ? ` (${extra.join(", ")})` : ""));
    if (error instanceof ApiError && error.status === 409) setConflict(true);
  };
  useEffect(() => {
    const cached = staged.current;
    if (!history && selected && cached?.plan_id === selected) {
      staged.current = null;
      setData(cached); setBusy(false); setErr(""); setConflict(false);
      return () => { request.current?.abort(); };
    }
    const ctrl = new AbortController();
    request.current = ctrl;
    setBusy(true);
    setErr("");
    setConflict(false);
    setData(null);
    setLimit(PAGE);
    apiFetch<ContextPreviewResp>(path, { signal: ctrl.signal }).then((value) => {
      if (!ctrl.signal.aborted) setData(value);
    }).catch((e) => { if (!ctrl.signal.aborted) showError(e); })
      .finally(() => { if (!ctrl.signal.aborted) setBusy(false); });
    return () => { ctrl.abort(); request.current?.abort(); };
  }, [path, generation]);

  const watched = useMemo(() => {
    const ids = new Set<string>();
    for (const dep of data?.dependencies ?? []) {
      ids.add(dep.target_id);
      if (Array.isArray(dep.deps_json)) for (const ref of dep.deps_json) {
        if (typeof ref?.target_id === "string") ids.add(ref.target_id);
        if (typeof ref?.entry_id === "string") ids.add(ref.entry_id);
      }
    }
    return ids;
  }, [data]);
  useEffect(() => {
    if (!live) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const changed = (evt: Event) => {
      const { name, data: change } = (evt as CustomEvent).detail;
      if (name === "workspace.changed") {
        const relevant = change.branch_ids?.includes(branchId) || [change.entry_ids, change.directory_ids, change.comment_entry_ids]
          .some((ids: string[] | undefined) => ids?.some((id) => watched.has(id)));
        if (!relevant) return;
      } else if (!["resync", "catalog.updated", "extension.updated", "extension.deleted", "skills.updated"].includes(name)) return;
      clearTimeout(timer);
      timer = setTimeout(() => { if (!writing.current) setGeneration((g) => g + 1); }, 150);
    };
    window.addEventListener("mygo:workspace", changed);
    return () => { window.removeEventListener("mygo:workspace", changed); clearTimeout(timer); };
  }, [branchId, live, watched]);

  const perform = async (action: (signal: AbortSignal) => Promise<void>) => {
    if (busy || writing.current) return;
    request.current?.abort();
    const ctrl = new AbortController();
    request.current = ctrl;
    writing.current = true;
    setBusy(true);
    setErr("");
    try { await action(ctrl.signal); }
    catch (e) { if (!ctrl.signal.aborted) showError(e); }
    finally { writing.current = false; if (!ctrl.signal.aborted) setBusy(false); }
  };
  const refresh = () => {
    if (!history && selected) selectFrozenPlan(branchId, null);
    setGeneration((g) => g + 1);
  };
  const freeze = () => perform(async (signal) => {
    if (!data || data.plan_id) return;
    const frozen = await apiFetch<ContextPreviewResp>(`/branches/${encodeURIComponent(branchId)}/plans`, {
      method: "POST", body: { preview_fingerprint: data.preview_fingerprint }, signal,
    });
    if (!signal.aborted && frozen.plan_id) { staged.current = frozen; selectFrozenPlan(branchId, frozen.plan_id); }
  });
  const send = () => perform(async (signal) => {
    if (!data?.plan_id || data.state !== "staged") return;
    await sendFrozenPlan(branchId, data.plan_id);
    if (!signal.aborted) onClose();
  });
  const queue = () => perform(async (signal) => {
    const queued = await onSubmitComposer(branchId, false);
    if (queued && !signal.aborted) setGeneration((g) => g + 1);
  });
  const segments = useMemo(() => (data?.segments || []).map((segment, index) => ({ segment, index }))
    .filter(({ segment }) => !filter || segment.status === filter), [data, filter]);
  const title = history ? (zh ? "历史输入透视" : "Historical Context X-Ray") : live
    ? (zh ? "实时上下文预览" : "Live context preview") : (zh ? "已冻结输入" : "Frozen input");
  return <ModalDialog open onClose={onClose} ariaLabel={title} className="modal xray-modal">
    <div class="modal-head"><div class="row gap-2"><Icon n="eye" s={16} /><h3>{title}</h3></div>
      <button class="btn-icon btn-xs" aria-label={t("Close")} onClick={onClose}><Icon n="x" s={15} /></button></div>
    <div class="xray-wrap">
      <div class="xray-toolbar row gap-2" style={{ flexWrap: "wrap" }}>
        {!history && live && <button class="btn-primary btn-sm" disabled={busy || !data || conflict || hasDraft} onClick={freeze}>
          {zh ? "冻结此预览" : "Freeze this preview"}</button>}
        {!history && selected && data?.state === "staged" && <button class="btn-primary btn-sm" disabled={busy || conflict} onClick={send}>
          {zh ? "按此计划发送" : "Send frozen plan"}</button>}
        <button class="btn-ghost btn-sm" disabled={busy} onClick={refresh}><Icon n="refresh" s={12} />
          {!history && selected ? (zh ? "返回实时预览" : "Return to live preview") : t("Refresh")}</button>
      </div>
      {live && hasDraft && <div class="card-body"><p>{zh ? "当前草稿还在输入框中。加入收件箱后即可预览并冻结它。" : "The current draft is still in the composer. Queue it to include it in this preview."}</p>
        <button class="btn-ghost btn-sm" disabled={busy || sending || uploading || branch?.status === "running" || branch?.status === "pausing" || (branch?.heads.length ?? 0) > 1} onClick={queue}>
          {zh ? "将草稿加入收件箱并预览" : "Queue draft and preview"}</button>
        {composer?.error && <div role="alert" class="err-inline">{composer.error}</div>}
      </div>}
      {err && <div class="err-box" role="alert">{err}{conflict && !history && <p>{zh ? "请重新打开实时预览，核对更改后再次冻结。" : "Refresh the live preview, review the changes, and freeze it again."}</p>}</div>}
      {busy && <p role="status" class="muted small">{t("Loading…")}</p>}
      {data && <>
        <div class="xray-budget-card"><div class="row gap-2" style={{ flexWrap: "wrap" }}>
          <span class="pill mono">{data.protocol}</span><span class="pill mono">{data.state}</span>
          <span class="mono">≈ {formatTokens(data.est_input_tokens)} tok · {formatBytesCompact(data.wire_bytes)}</span>
        </div>
        <p class="mono small">{data.plan_id || (zh ? "只读估算" : "Read-only estimate")} {data.plan_id && <CopyBtn text={data.plan_id} />}</p>
        {data.expires_at != null && <p>{zh ? "到期时间" : "Expires"} · {formatAbsTime(data.expires_at)}</p>}
        <p class="muted small">{data.model_id} · {zh ? "渲染版本" : "Renderer"} {data.renderer_version} · {zh ? "待投递" : "Queued"} {data.inbox_ids.length}</p>
        </div>
        <div class="xray-budget-card small">
          <p>{zh ? "本机可证明的相同前缀" : "Locally proven prefix"} · <strong>{data.local_prefix.proven_bytes.toLocaleString()} B</strong></p>
          <p>{zh ? "协议缓存断点" : "Protocol cache breakpoints"} · {data.protocol_breakpoints.map((i) => `#${i + 1}`).join(", ") || "—"}</p>
          <p>{zh ? "上游实报缓存读取" : "Upstream cache read"} · {data.upstream_receipt?.cache_read_tokens != null ? `${data.upstream_receipt.cache_read_tokens.toLocaleString()} tok` : (zh ? "无回执" : "No reported usage")}</p>
          {data.upstream_receipt && <p class="mono">{data.upstream_receipt.run_id} · {zh ? "尝试" : "Attempt"} {data.upstream_receipt.attempt_no} · {data.upstream_receipt.outcome}</p>}
        </div>
        <details class="card" open={details} onToggle={(e) => setDetails(e.currentTarget.open)}><summary class="card-head">
          {zh ? "来源与依赖" : "Sources and dependencies"} · {data.dependencies.length}</summary>
          {details && <div class="card-body"><div class="mono small">{data.head_message_id} {data.inbox_ids.join(" ")}</div>
            <pre class="code-box">{JSON.stringify(data.system_sources, null, 2)}</pre>
            {data.dependencies.map((dep) => <details key={dep.target_id}><summary>{dep.target_kind} · {dep.target_id}</summary>
              <div class="row gap-1"><span class="mono small">{dep.seen_revision_id}</span>
                {onOpenBlock && dep.target_kind === "entry" && <button class="btn-ghost btn-xs" onClick={() => onOpenBlock(dep.target_id)}>{zh ? "打开条目" : "Open entry"}</button>}</div>
              <pre class="code-box">{JSON.stringify(dep, null, 2)}</pre></details>)}
          </div>}
        </details>
        <label class="row gap-2 small">{zh ? "协议分段" : "Protocol segments"}
          <select value={filter} onChange={(e) => { setFilter(e.currentTarget.value); setLimit(PAGE); }}>
            <option value="">{zh ? "全部" : "All"}</option>
            {Array.from(new Set(data.segments.map((s) => s.status))).map((v) => <option value={v} key={v}>{v}</option>)}
          </select> {segments.length}</label>
        {segments.slice(0, limit).map(({ segment, index }) => <Segment key={index} index={index} segment={segment} plan={data} onJump={onJumpToItem} />)}
        {limit < segments.length && <button class="btn-ghost btn-sm" onClick={() => setLimit((n) => n + PAGE)}>{zh ? "更多分段" : "More segments"}</button>}
      </>}
    </div>
  </ModalDialog>;
}
