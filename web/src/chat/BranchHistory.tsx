import { useCallback, useEffect, useRef, useState } from "preact/hooks";
import { errorMessage } from "../shared/errors.ts";
import { formatAbsTime } from "../shared/format.ts";
import { useAppSelector } from "../app/appStore.ts";
import { formatShortTimeLoc, statusText, useI18n } from "../shared/i18n.ts";
import { Icon } from "../ui/Icons.tsx";
import type { BranchInfo, HistoryItem, LlmCallInfo } from "../shared/types.ts";
import * as branchesApi from "../api/branches.ts";

const EMPTY_PREFIX: HistoryItem[] = [];

// Multi-head branches have no active branch_context. Inspect the immutable parent chain without changing any head.
export function useHeadHistory(head: string | null) {
  const [page, setPage] = useState<{ head: string; rows: HistoryItem[]; next: string | null } | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const request = useRef<AbortController | null>(null);
  const loadPage = useCallback(async (root: string, from: string) => {
    if (request.current) return;
    const ctrl = new AbortController();
    request.current = ctrl;
    setBusy(true);
    setError("");
    const rows: HistoryItem[] = [];
    let next: string | null = from;
    try {
      for (let i = 0; i < 16 && next; i++) {
        const { inbox_id, ...row } = await branchesApi.getMessage(next, { signal: ctrl.signal });
        if (ctrl.signal.aborted) return;
        rows.push({ ...row, consumed_inbox_id: inbox_id });
        next = row.parent_id;
      }
    } catch (e) { if (!ctrl.signal.aborted) setError(errorMessage(e)); }
    finally {
      if (request.current === ctrl) {
        request.current = null;
        rows.reverse();
        setPage((prev) => ({ head: root, rows: rows.concat(prev?.head === root ? prev.rows : []), next }));
        setBusy(false);
      }
    }
  }, []);
  useEffect(() => {
    setPage(null);
    setError("");
    setBusy(false);
    if (head) void loadPage(head, head);
    return () => { request.current?.abort(); request.current = null; };
  }, [head, loadPage]);
  const current = page?.head === head ? page : null;
  return {
    items: current?.rows ?? EMPTY_PREFIX, hasMore: !!current?.next, busy, error,
    loadMore: () => { if (head && current?.next) void loadPage(head, current.next); },
  };
}

function RunAttempts({ branch, inspect }: { branch: BranchInfo; inspect: (id: string) => void }) {
  const { locale } = useI18n();
  const zh = locale === "zh";
  const [after, setAfter] = useState<string[]>([]);
  const [runs, setRuns] = useState<LlmCallInfo[]>([]);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState("");
  const [refresh, setRefresh] = useState(0);
  useEffect(() => {
    const ctrl = new AbortController();
    const query = new URLSearchParams({ branch_id: branch.id, limit: "40" });
    if (after.length) query.set("after", after[after.length - 1]);
    setBusy(true);
    setErr("");
    branchesApi.listRuns(query, { signal: ctrl.signal }).then((value) => {
      if (!ctrl.signal.aborted) setRuns(value);
    }).catch((e) => { if (!ctrl.signal.aborted) setErr(errorMessage(e)); })
      .finally(() => { if (!ctrl.signal.aborted) setBusy(false); });
    return () => ctrl.abort();
  }, [branch.id, branch.status, branch.head_message_id, after, refresh]);
  return <div class="card-body">
    {err && <p class="err-inline" role="alert">{err}</p>}
    {busy && <span role="status" class="muted small">{zh ? "载入中…" : "Loading…"}</span>}
    {!busy && !err && !runs.length && <p class="muted small">{zh ? "此页没有运行记录。" : "No attempts on this page."}</p>}
    {runs.map((run) => <div key={run.id} class="row gap-2 small" title={formatAbsTime(run.started_at)}>
      <span>{formatShortTimeLoc(run.started_at, locale)}</span><span class="mono">#{run.attempt_no}</span>
      <span class="pill">{run.outcome === "unknown" && zh ? "结果未知" : statusText(run.outcome, locale)}</span>
      <button type="button" class="btn-ghost btn-xs mono" onClick={() => inspect(run.id)} title={run.input_head_message_id}>
        <Icon n="eye" s={12} /> {run.id}</button>
      {run.error_summary && <span class="muted">{run.error_summary}</span>}
    </div>)}
    <div class="row gap-1"><button type="button" class="btn-ghost btn-xs" disabled={busy || !after.length} onClick={() => setAfter((c) => c.slice(0, -1))}>{zh ? "上一页" : "Previous"}</button>
      <button type="button" class="btn-ghost btn-xs" disabled={busy || runs.length < 40} onClick={() => setAfter((c) => [...c, runs[runs.length - 1].id])}>{zh ? "下一页" : "Next"}</button>
      <button type="button" class="btn-ghost btn-xs" disabled={busy} onClick={() => setRefresh((n) => n + 1)}>{zh ? "刷新" : "Refresh"}</button></div>
  </div>;
}

export function BranchHistoryControls({ branch, head, selectHead, fork, inspect, preview }: {
  branch: BranchInfo; head: string | null; selectHead: (id: string) => void;
  fork?: (id: string) => void; inspect: (id: string) => void; preview?: () => void;
}) {
  const { locale } = useI18n();
  const zh = locale === "zh";
  const branches = useAppSelector((s) => s.branches);
  const [showRuns, setShowRuns] = useState(false);
  const [showMerge, setShowMerge] = useState(false);
  const [source, setSource] = useState("");
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const lock = useRef(false);
  const active = useRef(true);
  useEffect(() => { active.current = true; return () => { active.current = false; }; }, []);
  const target = head || branch.head_message_id;
  const sources = branches.flatMap((b) => b.heads.filter((id) => id !== target).map((id) => ({ id, branch: b, key: `${b.id}/${id}` })));
  const selected = sources.find((s) => s.key === source);
  const occupied = branch.status === "running" || branch.status === "pausing";
  const merge = async () => {
    if (lock.current || occupied || !selected) return;
    lock.current = true;
    setBusy(true); setError("");
    try {
      await branchesApi.mergeBranch(branch.id, { source_branch_id: selected.branch.id, source_head: selected.id, target_head: target });
      if (active.current) { setSource(""); setShowMerge(false); }
    } catch (e) { if (active.current) setError(errorMessage(e)); }
    finally { lock.current = false; if (active.current) setBusy(false); }
  };
  const multi = branch.heads.length > 1;
  return <div class="ctx-sys-capsule">
    {multi && <div class="card-body small"><strong>{zh ? `${branch.heads.length} 个分支头` : `${branch.heads.length} branch heads`}</strong>
      <p>{zh ? "选择一个头查看前缀。可从这里分叉，或将另一条记录链合入此头。" : "Choose a head to inspect its history, fork from it, or import another head into it."}</p>
      <div class="row gap-2"><select aria-label={zh ? "查看分支头" : "Inspect branch head"} value={head || ""} disabled={busy} onChange={(e) => { selectHead(e.currentTarget.value); setSource(""); }}>
        {branch.heads.map((id) => <option key={id} value={id}>{id}</option>)}
      </select>{fork && head && <button type="button" class="btn-ghost btn-xs" onClick={() => fork(head)}><Icon n="gitBranch" s={12} />{zh ? "从此头分叉" : "Fork this head"}</button>}</div>
    </div>}
    <div class="row gap-1" style={{ flexWrap: "wrap" }}>
      {preview && !multi && <button type="button" class="btn-ghost btn-xs" onClick={preview}><Icon n="eye" s={12} /> {zh ? "实时预览" : "Live preview"}</button>}
      <button type="button" class="btn-ghost btn-xs" aria-expanded={showRuns} onClick={() => setShowRuns((v) => !v)}>{zh ? "运行尝试" : "Run attempts"}</button>
      {!!sources.length && <button type="button" class="btn-ghost btn-xs" aria-expanded={showMerge} disabled={busy || occupied} onClick={() => setShowMerge((v) => !v)}>{zh ? "合流" : "Merge"}</button>}
    </div>
    {showMerge && <div class="card-body row gap-2">
      <label class="small">{zh ? "来源分支头" : "Source head"} <select value={source} disabled={busy} onChange={(e) => { setError(""); setSource(e.currentTarget.value); }}>
        <option value="">{zh ? "选择…" : "Choose…"}</option>
        {sources.map(({ id, branch: b, key }) => <option key={key} value={key}>{b.title || b.id} · {id}</option>)}
      </select></label>
      <button type="button" class="btn-ghost btn-sm" disabled={busy || occupied || !selected} onClick={merge}>
        {zh ? "导入到当前头" : "Import into current head"}</button>
      {error && <span class="err-inline" role="alert">{error}</span>}
    </div>}
    {showRuns && <RunAttempts branch={branch} inspect={inspect} />}
  </div>;
}
