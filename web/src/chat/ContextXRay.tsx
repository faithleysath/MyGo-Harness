import { listenWorkspace } from "../shared/eventsBus.ts";
import { useEffect, useMemo, useState } from "preact/hooks";
import { errorMessage } from "../shared/errors.ts";
import { formatCost, formatBytesCompact, formatTokens } from "../shared/format.ts";
import { useI18n } from "../shared/i18n.ts";
import { Icon } from "../ui/Icons.tsx";
import type { ContextPreviewResp, ContextPreviewSegment } from "../shared/types.ts";
import { CopyBtn, ModalDialog } from "../ui/ui.tsx";
import * as branchesApi from "../api/branches.ts";

export interface ContextXRayModalProps {
  branchId: string;
  onClose: () => void;
  onOpenBlock?: (entryId: string) => void;
  onJumpToItem?: (messageId: string) => void;
}

const PAGE = 48;

function Segment({ segment, index, preview, onJump }: {
  segment: ContextPreviewSegment;
  index: number;
  preview: ContextPreviewResp;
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
      <div class="row gap-2"><span class="mono">{segment.role} / {segment.source}</span>
        {onJump && segment.source.startsWith("msg_") && <button class="btn-ghost btn-xs" onClick={() => onJump(segment.source)}>{zh ? "定位消息" : "Locate message"}</button>}
        {segment.wire && <CopyBtn text={segment.wire} />}
      </div>
      {segment.origin && <p class="muted mono">{zh ? "来源" : "Origin"} / {segment.origin}</p>}
      {segment.reason && <p>{segment.reason}</p>}
      {segment.wire && <pre class="code-box">{segment.wire}</pre>}
      {segment.media_sources.map((i) => {
        const file = preview.media[i];
        if (!file) return null;
        const offsets = segment.insertions.filter((x) => x.media === i).map((x) => x.offset);
        return <div key={i} class="xray-media small"><strong>{file.filename}</strong> / {file.mime_type} / {formatBytesCompact(file.byte_len)}
          {offsets.length > 0 && <div>{zh ? "Base64 插入位置（字节）" : "Base64 insertion offsets (bytes)"} / {offsets.join(", ")}</div>}
          <div class="muted mono">{file.blob_hash}</div></div>;
      })}
    </div>}
  </details>;
}

export function ContextXRayModal({ branchId, onClose, onOpenBlock, onJumpToItem }: ContextXRayModalProps) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const [data, setData] = useState<ContextPreviewResp | null>(null);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState("");
  const [filter, setFilter] = useState("");
  const [limit, setLimit] = useState(PAGE);
  const [details, setDetails] = useState(false);
  const [generation, setGeneration] = useState(0);
  useEffect(() => {
    const ctrl = new AbortController();
    setBusy(true);
    setErr("");
    setData(null);
    setLimit(PAGE);
    branchesApi.previewBranchContext(branchId, { signal: ctrl.signal }).then((value) => {
      if (!ctrl.signal.aborted) setData(value);
    }).catch((e) => { if (!ctrl.signal.aborted) setErr(errorMessage(e)); })
      .finally(() => { if (!ctrl.signal.aborted) setBusy(false); });
    return () => ctrl.abort();
  }, [branchId, generation]);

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
    let timer: ReturnType<typeof setTimeout> | undefined;
    const changed = listenWorkspace((name, change) => {
      if (name === "workspace.changed") {
        const relevant = change.branch_ids?.includes(branchId) || [change.entry_ids, change.directory_ids, change.comment_entry_ids]
          .some((ids: string[] | undefined) => ids?.some((id) => watched.has(id)));
        if (!relevant) return;
      } else if (name === "branch.input") {
        if (change.branch_id !== branchId) return;
      } else if (!["resync", "catalog.updated", "skills.updated", "cluster.updated"].includes(name)) return;
      clearTimeout(timer);
      timer = setTimeout(() => { setGeneration((g) => g + 1); }, 150);
    });
    return () => { changed(); clearTimeout(timer); };
  }, [branchId, watched]);

  const refresh = () => setGeneration((g) => g + 1);
  const segments = useMemo(() => (data?.segments || []).map((segment, index) => ({ segment, index }))
    .filter(({ segment }) => !filter || segment.status === filter), [data, filter]);
  const title = zh ? "实时上下文预览" : "Live context preview";
  return <ModalDialog open onClose={onClose} ariaLabel={title} className="modal xray-modal">
    <div class="modal-head"><div class="row gap-2"><Icon n="eye" s={16} /><h3>{title}</h3></div>
      <button class="btn-icon btn-xs" aria-label={t("Close")} onClick={onClose}><Icon n="x" s={15} /></button></div>
    <div class="xray-wrap">
      <div class="xray-toolbar row gap-2" style={{ flexWrap: "wrap" }}>
        <button class="btn-ghost btn-sm" disabled={busy} onClick={refresh}><Icon n="refresh" s={12} /> {t("Refresh")}</button>
        <span class="muted small">{zh ? "只读预览，不含未入队的草稿。发送时会重新编译。" : "Read-only preview. Unqueued drafts are excluded. Context is rebuilt when sent."}</span>
      </div>
      {err && <div class="err-box" role="alert">{err}</div>}
      {busy && <p role="status" class="muted small">{t("Loading…")}</p>}
      {data && <>
        <div class="xray-budget-card"><div class="row gap-2" style={{ flexWrap: "wrap" }}>
          <span class="pill mono">{data.protocol}</span>
          <span class="mono">{formatBytesCompact(data.wire_bytes)}</span>
          <span>{zh ? "预计文本输入" : "Estimated text input"} ≈ {formatTokens(data.est_input_tokens)} tok</span>
          <span>{zh ? "预计费用" : "Estimated cost"} {formatCost(data.est_input_cost_nano_usd)}</span>
        </div>
        <p class="muted small">{zh ? "按当前未缓存输入价估算，不含媒体与输出。实际用量见调用详情。" : "At current uncached rates, excluding media and output. See call details for reported usage."}</p>
        <p class="muted small">{data.model_id} / {zh ? "待投递" : "Queued"} {data.inbox_ids.length}</p>
          <p>{zh ? "协议缓存断点" : "Protocol cache breakpoints"} / {data.protocol_breakpoints.map((i) => `#${i + 1}`).join(", ") || "—"}</p>
        </div>
        <details class="card" open={details} onToggle={(e) => setDetails(e.currentTarget.open)}><summary class="card-head">
          {zh ? "来源与依赖" : "Sources and dependencies"} / {data.dependencies.length}</summary>
          {details && <div class="card-body"><div class="mono small">{data.head_message_id} {data.inbox_ids.join(" ")}</div>
            <pre class="code-box">{JSON.stringify(data.system_sources, null, 2)}</pre>
            {data.dependencies.map((dep) => <details key={dep.target_id}><summary>{dep.target_kind} / {dep.target_id}</summary>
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
        {segments.slice(0, limit).map(({ segment, index }) => <Segment key={index} index={index} segment={segment} preview={data} onJump={onJumpToItem} />)}
        {limit < segments.length && <button class="btn-ghost btn-sm" onClick={() => setLimit((n) => n + PAGE)}>{zh ? "更多分段" : "More segments"}</button>}
      </>}
    </div>
  </ModalDialog>;
}
