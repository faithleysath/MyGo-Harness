import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import type { DocumentSaver } from "../documents/documentSaver.ts";
import { lineChanges, mergeLineChanges } from "../documents/documentText.ts";
import { errorMessage } from "../shared/errors.ts";
import { Spinner } from "../ui/ui.tsx";

function useRevision(doc: DocumentSaver, revision: string) {
  const known = revision === doc.baseRevision ? doc.baseText : null;
  const [result, setResult] = useState<{ revision: string; text?: string; error?: string } | null>(null);
  const [attempt, setAttempt] = useState(0);
  useEffect(() => {
    if (!revision || known !== null) return;
    const controller = new AbortController();
    setResult(null);
    doc.readRevision(revision, controller.signal).then(text => {
      if (!controller.signal.aborted) setResult({ revision, text });
    }).catch(error => {
      if (!controller.signal.aborted) setResult({ revision, error: errorMessage(error) });
    });
    return () => controller.abort();
  }, [doc, revision, known, attempt]);
  return { text: known ?? (result?.revision === revision ? result.text : undefined),
    error: (result?.revision === revision && result.error) || "", retry: () => setAttempt(n => n + 1) };
}

function DiffLines({ diff, label, zh }: { diff: ReturnType<typeof lineChanges>; label: string; zh: boolean }) {
  let remaining = 100;
  const rows: string[] = [];
  const show = (sign: string, line: string) => {
    // Make CR and a missing final newline visible in otherwise identical lines.
    const body = line.endsWith("\r\n") ? line.slice(0, -2) + " ␍" : line.endsWith("\r") ? line.slice(0, -1) + " ␍" : line.endsWith("\n") ? line.slice(0, -1) : line + " ⏎∅";
    rows.push(sign + " " + (body.length > 600 ? body.slice(0, 600) + "…" : body));
    remaining--;
  };
  for (const edit of diff.edits) {
    if (!remaining) break;
    rows.push(`@@ ${edit.start + 1} · −${edit.end - edit.start} / +${edit.lines.length} @@`);
    for (let i = edit.start; i < edit.end && remaining; i++) show("−", diff.base[i]);
    for (let j = 0; j < edit.lines.length && remaining; j++) show("+", edit.lines[j]);
  }
  return <details open class="wb-comment-card">
    <summary>{label}</summary>
    <pre class="mono xs" style="white-space:pre-wrap;overflow-wrap:anywhere;max-height:28vh;overflow:auto">{rows.join("\n") || (zh ? "内容相同" : "Identical text")}</pre>
    {diff.coarse && <small class="muted">{zh ? "较大的改动以整段显示。" : "Large changes are shown as a single replacement."}</small>}
    {!remaining && <small class="muted">{zh ? "显示前 100 行差异" : "Showing the first 100 changed lines"}</small>}
  </details>;
}

function RevisionReview({ doc, zh, heads }: { doc: DocumentSaver; zh: boolean; heads: string[] }) {
  const [selected, setSelected] = useState(heads.find(id => id !== doc.baseRevision) ?? heads[0]);
  const [otherHead, setOtherHead] = useState(heads.find(id => id !== selected) ?? "");
  const originalDraft = useRef(doc.text);
  const overlap = doc.overlap?.heads.includes(selected) && (heads.length === 2 || (otherHead !== selected && doc.overlap.heads.includes(otherHead))) ? doc.overlap : null;
  const baseId = overlap?.base_revision ?? doc.baseRevision;
  const base = useRevision(doc, baseId);
  const remote = useRevision(doc, selected);
  const mine = useMemo(() => base.text === undefined ? null : lineChanges(base.text, doc.text), [base.text, doc.text]);
  const theirs = useMemo(() => base.text === undefined || remote.text === undefined ? null : lineChanges(base.text, remote.text), [base.text, remote.text]);
  const merged = useMemo(() => mine && theirs ? mergeLineChanges(mine.base, mine.edits, theirs.edits) : null, [mine, theirs]);
  const direct = useMemo(() => base.error && remote.text !== undefined ? lineChanges(doc.text, remote.text) : null, [base.error, doc.text, remote.text]);
  const locked = doc.saving || doc.merging || doc.awaitingReceipt || doc.loading;
  return <div class="col gap-2" style="margin-block:8px">
    <div class="xs muted" style="overflow-wrap:anywhere">{zh ? "比较基版" : "Comparison base"} <code>{baseId}</code></div>
    <label class="small">{zh ? "服务器版本" : "Server revision"}{" "}
      <select value={selected} onChange={e => setSelected(e.currentTarget.value)}>
        {heads.map((id, i) => <option key={id} value={id}>{heads.length > 1 ? `${i + 1} · ` : ""}{id}</option>)}
      </select>
    </label>
    {heads.length > 2 && <div class="row gap-2" style="flex-wrap:wrap">
      <label class="small">{zh ? "与此版本合并" : "Merge with"}{" "}<select value={otherHead} onChange={e => setOtherHead(e.currentTarget.value)}>
        {heads.map(id => <option key={id} value={id}>{id}</option>)}
      </select></label>
      <button type="button" class="doc-bar-btn" disabled={locked || selected === otherHead}
        onClick={() => void doc.mergeServerHeads([selected, otherHead])}>{zh ? "合并这两个版本头" : "Merge these two heads"}</button>
    </div>}
    {overlap && <div class="small" role="status">{zh ? "服务器报告重叠的基版行范围" : "Overlapping base line ranges reported by the server"}{" "}
      <code>[{overlap.left.start}, {overlap.left.end})</code> / <code>[{overlap.right.start}, {overlap.right.end})</code></div>}
    {overlap && overlap.heads.every(id => heads.includes(id)) && <button type="button" class="doc-bar-btn" disabled={locked}
      onClick={() => void doc.mergeServerHeads(overlap.heads, true)}>{zh ? "带冲突标记合并" : "Merge with conflict markers"}</button>}
    {(base.error || remote.error) && <div class="err-box" role="alert">{base.error || remote.error}{" "}
      <button type="button" class="doc-bar-btn" onClick={() => { base.retry(); remote.retry(); }}>{zh ? "重试读取" : "Retry read"}</button></div>}
    {(base.text === undefined || remote.text === undefined) && !(base.error || remote.error) && <Spinner />}
    {mine && <DiffLines diff={mine} label={zh ? "基版 → 编辑器草稿" : "Base → editor draft"} zh={zh} />}
    {theirs && <DiffLines diff={theirs} label={zh ? "基版 → 服务器版本" : "Base → server revision"} zh={zh} />}
    {direct && <DiffLines diff={direct} label={zh ? "编辑器草稿 → 服务器版本" : "Editor draft → server revision"} zh={zh} />}
    {remote.text !== undefined && <details class="wb-comment-card">
      <summary>{zh ? "查看此版本完整源码" : "Full source of this revision"}</summary>
      <pre class="mono xs" style="white-space:pre-wrap;overflow-wrap:anywhere;max-height:35vh;overflow:auto">{remote.text}</pre>
    </details>}
    <div class="row gap-1" style="flex-wrap:wrap">
      {heads.length === 1 && merged !== null && merged !== doc.text && <button type="button" class="doc-bar-btn" disabled={locked}
        onClick={() => doc.edit(merged)}>{zh ? "把三方合并结果放入编辑器" : "Use three-way merge in editor"}</button>}
      {remote.text !== undefined && remote.text !== doc.text && <button type="button" class="doc-bar-btn" disabled={locked}
        onClick={() => doc.edit(remote.text!)}>{zh ? "把此服务器版本放入编辑器" : "Use server text in editor"}</button>}
      {doc.text !== originalDraft.current && <button type="button" class="doc-bar-btn" disabled={locked}
        onClick={() => doc.edit(originalDraft.current)}>{zh ? "还原我的草稿" : "Restore my draft"}</button>}
    </div>
    <div class="row gap-2" style="flex-wrap:wrap">
      <span class="small">{zh ? "可继续编辑下方源码，再确认最终内容。" : "Edit the source below, then confirm the result."}</span>
      <button type="button" class="btn-primary btn-sm" disabled={locked || remote.text === undefined || !!doc.readError}
        onClick={() => {
          if (heads.length === 1 && doc.text === remote.text) doc.adoptHead(selected, remote.text);
          else void doc.save(heads);
        }}>{heads.length > 1 ? (zh ? `用编辑器内容合并这 ${heads.length} 个版本头` : `Merge these ${heads.length} heads with editor text`)
          : (zh ? "确认使用编辑器内容" : "Resolve with editor text")}</button>
    </div>
  </div>;
}

export function ConflictPanel({ doc, zh, showSource }: { doc: DocumentSaver; zh: boolean; showSource: () => void }) {
  const [open, setOpen] = useState(false);
  const { heads, heads_truncated } = doc.entry!;
  const count = `${heads.length}${heads_truncated ? "+" : ""}`;
  return <section class="wb-comment-card" aria-label={zh ? "版本冲突" : "Revision conflict"}>
    <div class="row gap-2" style="flex-wrap:wrap">
      <strong class="small">{heads.length > 1 ? (zh ? `此文档有 ${count} 个版本头` : `${count} document heads`)
        : (zh ? "草稿的基版已过期" : "Draft is based on an older revision")}</strong>
      <button type="button" class="doc-bar-btn" aria-expanded={open} onClick={() => { if (!open) showSource(); setOpen(!open); }}>
        {open ? (zh ? "收起差异" : "Hide differences") : (zh ? "比较并解决" : "Compare and resolve")}</button>
      {heads.length === 2 && <button type="button" class="doc-bar-btn" disabled={doc.merging || doc.saving || doc.awaitingReceipt}
        onClick={() => { setOpen(true); showSource(); void doc.mergeServerHeads([...heads]); }}>
        {doc.merging ? <Spinner size={12} /> : null}{zh ? "三方合并服务器双头" : "Merge server heads"}</button>}
    </div>
    {open && <RevisionReview key={`${doc.baseRevision}/${heads.join(",")}`} doc={doc} heads={heads} zh={zh} />}
  </section>;
}
