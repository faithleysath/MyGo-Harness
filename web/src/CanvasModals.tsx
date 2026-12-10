import { useEffect, useRef, useState } from "preact/hooks";
import { apiFetch, entryRawPath, downloadAuthPath, errorMessage, makeIdempotencyKey } from "./api.ts";
import type { CanvasCard, CanvasData, CanvasLink, Placement } from "./canvasData.ts";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type { ExtensionSummary, VfsEntryInfo } from "./types.ts";
import { ModalDialog, useImeGuard } from "./ui.tsx";
import { joinVfsPath, parentVfsDir, uniqueVfsName, validateSingleSegmentName } from "./vfsUtils.ts";
import { listenWorkspace } from "./useVfsListing.ts";

export type CanvasDialog =
  | { type: "create" }
  | { type: "link"; link: CanvasLink }
  | { type: "layout" | "connect" | "merge" | "comments" | "remove" | "delete" | "rename"; card: CanvasCard; to?: string };
export type Layout = Partial<Pick<Placement, "x" | "y" | "w" | "h" | "collapsed" | "color">>;

function EntryComments({ card }: { card: CanvasCard }) {
  const { t, locale } = useI18n();
  const ime = useImeGuard();
  const [comments, setComments] = useState<{ id: string; body: string; status: string; revision_id: string; author: string; reply: string }[]>([]);
  const [text, setText] = useState("");
  const [error, setError] = useState("");
  const [version, setVersion] = useState(0);
  const [busy, setBusy] = useState(false);
  const [after, setAfter] = useState("");
  const [next, setNext] = useState<string | null>(null);
  const endpoint = `/entries/${encodeURIComponent(card.target)}/comments`;
  useEffect(() => listenWorkspace((name, data) => {
    if (name === "resync" || name === "ready" || (name === "workspace.changed" && data.comment_entry_ids?.includes(card.target))) setVersion(v => v + 1);
  }), [card.target]);
  useEffect(() => {
    const ac = new AbortController();
    void apiFetch<{ comments: typeof comments; next: string | null }>(`${endpoint}?limit=64${after ? `&after=${encodeURIComponent(after)}` : ""}`, { signal: ac.signal })
      .then(page => { if (!ac.signal.aborted) { setComments(page.comments); setNext(page.next); setError(""); } })
      .catch(e => { if (!ac.signal.aborted) setError(errorMessage(e)); });
    return () => ac.abort();
  }, [endpoint, after, version]);
  const revision = card.entry?.revision_id;
  const action = async (id?: string, status?: string) => {
    if (busy) return;
    setBusy(true);
    try {
      if (id) await apiFetch(`/comments/${encodeURIComponent(id)}`, { method: "PATCH", body: { status } });
      else { await apiFetch(endpoint, { method: "POST", body: { revision_id: revision, body: text } }); setText(""); }
      setVersion(v => v + 1);
    } catch (e) { setError(errorMessage(e)); }
    finally { setBusy(false); }
  };
  return <>
    {comments.map(c => <div key={c.id} class="vfs-field" style="padding:6px 0">
      <span class="xs muted">{c.author} · {c.revision_id === revision ? c.status : locale === "zh" ? "历史版本" : "Earlier revision"}</span>
      <span>{c.body}</span>{c.reply && <span class="xs muted">{c.reply}</span>}
      <button class="btn-ghost btn-xs" disabled={busy} onClick={() => action(c.id, c.status === "open" ? "resolved" : "open")}>{c.status === "open" ? t("Resolve") : t("Reopen")}</button>
    </div>)}
    {(next || after) && <div class="row gap-1">{after && <button class="btn-ghost btn-xs" onClick={() => setAfter("")}>{t("Back")}</button>}{next && <button class="btn-ghost btn-xs" onClick={() => setAfter(next)}>{t("Forward")}</button>}</div>}
    {error && <p role="alert" class="small">{error}</p>}
    <label class="vfs-field"><span>{t("Comment")}</span><textarea value={text} rows={3} onCompositionStart={ime.onCompositionStart} onCompositionEnd={ime.onCompositionEnd} onInput={e => setText(e.currentTarget.value)} /></label>
    <button class="btn-primary btn-sm" disabled={busy || !text.trim() || !revision} onClick={() => action()}>{locale === "zh" ? "添加评论" : "Add comment"}</button>
  </>;
}

export function CanvasActionDialog({ dialog, cards, data, extensions, persist, onClose, onChanged, onOpenDoc }: {
  dialog: CanvasDialog; cards: CanvasCard[]; data: CanvasData; extensions: ExtensionSummary[];
  persist: (card: CanvasCard, patch?: Layout) => Promise<Placement>;
  onClose: () => void; onChanged: () => void; onOpenDoc: (id: string) => void;
}) {
  const { t, locale } = useI18n();
  const zh = locale === "zh";
  const ime = useImeGuard();
  const card = "card" in dialog ? dialog.card : undefined;
  const type = dialog.type;
  const [name, setName] = useState(dialog.type === "link" ? dialog.link.label : type === "rename" ? card?.title || "" : "");
  const [createKind, setCreateKind] = useState("doc");
  const [propsText, setPropsText] = useState("{}");
  const [target, setTarget] = useState(("to" in dialog && dialog.to) || cards.find(other => other.key !== card?.key && (other.kind !== "entry" || !!other.entry?.entry_id || !!other.placement))?.key || "");
  const [sourceHead, setSourceHead] = useState(card?.heads[1] || "");
  const [targetHead, setTargetHead] = useState(card?.heads[0] || "");
  const [layout, setLayout] = useState({ x: String(card?.x ?? 0), y: String(card?.y ?? 0), w: String(card?.w ?? 280), h: String(card?.placement?.h ?? card?.h ?? 180) });
  const [color, setColor] = useState(card?.placement?.color || "");
  const [collapsed, setCollapsed] = useState(card?.placement?.collapsed || false);
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const lock = useRef(false);
  const labels = { create: t("Create"), layout: t("Layout"), connect: zh ? "连接卡片" : "Connect cards", link: zh ? "编辑连线" : "Edit link", merge: zh ? "合流" : "Merge heads", rename: t("Rename"), remove: zh ? "移除摆放" : "Remove placement", delete: t("Delete"), comments: t("Comments") };
  const dir = data.directory?.entry_id || null;
  const dirPath = data.directory?.path || "/";
  const nameInput = (label: string, placeholder?: string) => <label class="vfs-field"><span>{label}</span><input value={name} autoFocus placeholder={placeholder} onCompositionStart={ime.onCompositionStart} onCompositionEnd={ime.onCompositionEnd} onInput={e => setName(e.currentTarget.value)} /></label>;
  async function submit(removeLink = false) {
    if (lock.current) return;
    lock.current = true;
    setBusy(true);
    setError("");
    try {
      if (dialog.type === "create" || dialog.type === "rename") {
        let file = name.trim();
        if (dialog.type === "create") {
          const ext: Record<string, string> = { doc: ".md", csv: ".csv", tsv: ".tsv", html: ".html" };
          if (file && ext[createKind] && !file.toLowerCase().endsWith(ext[createKind])) file += ext[createKind];
        }
        if (validateSingleSegmentName(file)) throw new Error(t("Invalid file or folder name"));
        const path = joinVfsPath(dirPath, file);
        if (dialog.type === "rename" && card?.entry) {
          await apiFetch("/vfs/move", { method: "POST", body: { from: card.entry.path, to: joinVfsPath(card.entry.parent_dir, file) } });
        } else if (createKind === "dir") {
          if (data.entries.some(e => e.name === file)) throw new Error(t("An item with this name already exists"));
          await apiFetch("/vfs/mkdir", { method: "POST", body: { path } });
        } else if (createKind.startsWith("ext:")) {
          await apiFetch("/entries/ext", { method: "POST", body: { parent_id: dir, name: file, ext_kind: createKind, props: JSON.parse(propsText) } });
        } else {
          const content = createKind === "csv" ? "Name,Value\n" : createKind === "tsv" ? "Name\tValue\n" : createKind === "html" ? "<!doctype html>\n<html><head><meta charset=\"utf-8\"></head><body></body></html>\n" : "";
          const entry = await apiFetch<VfsEntryInfo>("/vfs/file", { method: "PUT", body: { command_id: makeIdempotencyKey(), path, content } });
          if (createKind === "doc" && entry.entry_id) onOpenDoc(entry.entry_id);
        }
      } else if (dialog.type === "layout") {
        const { x, y, w, h } = layout;
        if (Object.values(layout).some(v => !v.trim() || !Number.isFinite(Number(v))) || +w <= 0 || +h <= 0) throw new Error(zh ? "需要有效坐标和正的宽高" : "Enter finite coordinates and positive dimensions");
        await persist(dialog.card, { x: +x, y: +y, w: +w, h: +h, collapsed, color });
      } else if (dialog.type === "connect") {
        const to = cards.find(c => c.key === target);
        if (!to || to.key === dialog.card.key) throw new Error(zh ? "请选择另一张卡片" : "Choose another card");
        const [from, dest] = await Promise.all([persist(dialog.card), persist(to)]);
        await apiFetch("/canvas/links", { method: "POST", body: { directory_id: dir, from_placement_id: from.id, to_placement_id: dest.id, label: name } });
      } else if (dialog.type === "link") {
        await apiFetch(`/canvas/links/${encodeURIComponent(dialog.link.id)}`, removeLink ? { method: "DELETE" } : { method: "PATCH", body: { label: name } });
      } else if (dialog.type === "remove" && dialog.card.placement) {
        await apiFetch(`/placements/${encodeURIComponent(dialog.card.placement.id)}`, { method: "DELETE" });
      } else if (dialog.type === "delete" && dialog.card.entry?.entry_id) {
        const entry = dialog.card.entry;
        await apiFetch(`/vfs/file?path=${encodeURIComponent(entry.path)}&recursive=${entry.entry_type === "dir"}`, { method: "DELETE" });
      } else if (dialog.type === "merge") {
        if (dialog.card.kind === "branch") {
          await apiFetch(`/branches/${encodeURIComponent(dialog.card.target)}/merge`, { method: "POST", body: { target_head: targetHead, source_head: sourceHead } });
        } else {
          await apiFetch(`/entries/${encodeURIComponent(dialog.card.target)}/merge`, { method: "POST", body: { parent_ids: [targetHead, sourceHead] } });
        }
      }
      onChanged();
      onClose();
    } catch (e) { setError(errorMessage(e)); }
    finally { lock.current = false; setBusy(false); }
  }
  const canSubmit = (!(["create", "rename"].includes(type)) || !!name.trim()) && (type !== "connect" || !!target) &&
    (type !== "merge" || (!!sourceHead && !!targetHead && sourceHead !== targetHead));
  return <ModalDialog open onClose={() => { if (!lock.current) onClose(); }} ariaLabel={labels[type]} className="modal modal-compact">
    <div class="vfs-dialog-inner"><div class="vfs-dialog-head"><h2 class="modal-title">{labels[type]}</h2><button class="btn-icon btn-xs" disabled={busy} aria-label={t("Close")} onClick={onClose}><Icon n="x" s={14}/></button></div>
    <form onSubmit={e => { e.preventDefault(); if (type !== "comments" && canSubmit) void submit(); }} onKeyDown={e => { if (e.key === "Enter" && ime.isImeEnter(e)) e.preventDefault(); }}>
    <div class="vfs-dialog-body">
      {type === "create" && <><label class="vfs-field"><span>{t("Kind")}</span><select value={createKind} onChange={e => setCreateKind(e.currentTarget.value)}>
        <option value="doc">Markdown</option><option value="dir">{zh ? "文件夹" : "Folder"}</option><option value="file">{zh ? "文件" : "File"}</option><option value="csv">CSV</option><option value="tsv">TSV</option><option value="html">HTML</option>
        {extensions.filter(e => e.enabled).flatMap(e => (e.node_kinds || []).map(k => <option key={`${e.id}:${k.kind}`} value={`ext:${e.id}:${k.kind}`}>{k.label}</option>))}
      </select></label>{nameInput(t("Name"))}{createKind.startsWith("ext:") && <label class="vfs-field"><span>{zh ? "属性 (JSON)" : "Properties (JSON)"}</span><textarea value={propsText} onCompositionStart={ime.onCompositionStart} onCompositionEnd={ime.onCompositionEnd} onInput={e => setPropsText(e.currentTarget.value)}/></label>}</>}
      {type === "rename" && nameInput(t("Name"))}
      {type === "layout" && <>{(["x", "y", "w", "h"] as const).map(key => <label key={key} class="vfs-field"><span>{{ x: "X", y: "Y", w: zh ? "宽" : "Width", h: zh ? "高" : "Height" }[key]}</span><input type="number" value={layout[key]} onCompositionStart={ime.onCompositionStart} onCompositionEnd={ime.onCompositionEnd} onInput={e => setLayout({ ...layout, [key]: e.currentTarget.value })}/></label>)}
        <label class="vfs-field"><span>{zh ? "边框颜色" : "Border color"}</span><input value={color} placeholder="#6b7280" onCompositionStart={ime.onCompositionStart} onCompositionEnd={ime.onCompositionEnd} onInput={e => setColor(e.currentTarget.value)}/></label>
        <label><input type="checkbox" checked={collapsed} onChange={e => setCollapsed(e.currentTarget.checked)}/> {t("Collapse")}</label></>}
      {type === "connect" && <label class="vfs-field"><span>{zh ? "目标卡片" : "Destination card"}</span><select value={target} onChange={e => setTarget(e.currentTarget.value)}>{cards.filter(c => c.key !== card?.key && (c.kind !== "entry" || c.entry?.entry_id || c.placement)).map(c => <option key={c.key} value={c.key}>{c.title}</option>)}</select></label>}
      {(type === "connect" || type === "link") && nameInput(zh ? "连线标签" : "Link label")}
      {type === "merge" && card && (card.kind === "branch" || card.heads.length > 2) && <>
        <label class="vfs-field"><span>{card.kind === "branch" ? (zh ? "保留这条主线" : "Continue this head") : (zh ? "第一个版本头" : "First revision")}</span><select value={targetHead} onChange={e => setTargetHead(e.currentTarget.value)}>{card.heads.map(h => <option key={h}>{h}</option>)}</select></label>
        <label class="vfs-field"><span>{card.kind === "branch" ? (zh ? "导入这条分支的记录" : "Import records from this head") : (zh ? "第二个版本头" : "Second revision")}</span><select value={sourceHead} onChange={e => setSourceHead(e.currentTarget.value)}>{card.heads.map(h => <option key={h}>{h}</option>)}</select></label>
      </>}
      {type === "merge" && card && card.kind !== "branch" && <>{card.heads.map(h => <div key={h} class="row gap-1"><code class="xs">{h}</code><button type="button" class="btn-icon btn-xs" aria-label={t("Download")} onClick={() => downloadAuthPath(entryRawPath(card.target, h), `${h}-${card.title}`).catch(e => setError(errorMessage(e)))}><Icon n="download" s={12}/></button></div>)}<button type="button" class="btn-ghost btn-sm" onClick={() => onOpenDoc(card.target)}>{zh ? "打开文档，比较并解决冲突" : "Compare and resolve in editor"}</button></>}
      {type === "remove" && <p>{zh ? "移除这个摆放及关联连线。" : "Remove this placement and its links?"}</p>}
      {type === "delete" && <p>{card?.entry?.entry_type === "dir" ? t("This permanently deletes selected folders and all files inside them.") : t("This permanently removes the selected files from workspace storage.")} <strong>{card?.title}</strong></p>}
      {type === "comments" && card && <EntryComments card={card} />}
      {error && <p class="small" role="alert">{error}</p>}
    </div>
    {type !== "comments" && <div class="vfs-dialog-foot">
      {type === "link" && <button type="button" class="btn-danger-muted btn-sm" disabled={busy} onClick={() => submit(true)}>{t("Delete")}</button>}
      <button type="button" class="btn-ghost btn-sm" disabled={busy} onClick={onClose}>{t("Cancel")}</button>
      <button type="submit" class="btn-primary btn-sm" disabled={busy || !canSubmit}>{type === "merge" && card?.kind !== "branch" ? (zh ? "尝试三方合并" : "Try three-way merge") : type === "create" || type === "delete" || type === "remove" || type === "merge" ? labels[type] : t("Save")}</button>
    </div>}
    </form></div>
  </ModalDialog>;
}

export async function duplicateEntry(entry: VfsEntryInfo) {
  const parent = parentVfsDir(entry.path);
  const { entries } = await apiFetch<{ entries: VfsEntryInfo[] }>(`/vfs?path=${encodeURIComponent(parent)}`);
  const name = uniqueVfsName(entry.name, new Set(entries.map(e => e.name)), entry.entry_type === "dir");
  return apiFetch("/vfs/copy", { method: "POST", body: { from: entry.path, to: joinVfsPath(parent, name) } });
}
