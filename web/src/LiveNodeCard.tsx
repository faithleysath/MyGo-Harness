import { useEffect, useMemo, useState } from "preact/hooks";
import { apiFetch, errorMessage, formatBytesCompact } from "./api.ts";
import type { CanvasCard } from "./canvasData.ts";
import { ExtFrame, SAFE_MODE } from "./ExtHost.tsx";
import { Icon } from "./Icons.tsx";
import { useI18n } from "./i18n.ts";
import type { ExtensionSummary, Theme, VfsEntryInfo, VfsReadResp } from "./types.ts";
import { ActionMenu } from "./ui.tsx";
import type { ActionMenuItem } from "./ui.tsx";
import { classifyVfsEntry, isTabularFile, parseCsv, tabularFormatMeta } from "./vfsUtils.ts";

export type CardAction = "open" | "merge" | "connect" | "layout" | "remove" | "comments" | "reference" | "duplicate" | "rename" | "delete";
type ExtNode = { id: string; revision_id: string; kind: string; title: string; props: Record<string, unknown> };

function ExtensionBody({ entry, extensions, branchId, theme, onToast }: {
  entry: VfsEntryInfo; extensions: ExtensionSummary[]; branchId: string | null; theme: Theme;
  onToast: (message: string, tone?: "ok" | "danger") => void;
}) {
  const { locale, t } = useI18n();
  const [node, setNode] = useState<ExtNode | null>(null);
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  useEffect(() => {
    const ac = new AbortController();
    setNode(null);
    setError("");
    if (!entry.entry_id || !entry.revision_id) return;
    void apiFetch<ExtNode>(`/entries/${encodeURIComponent(entry.entry_id)}/ext?rev=${encodeURIComponent(entry.revision_id)}`, { signal: ac.signal })
      .then(value => { if (!ac.signal.aborted) setNode(value); })
      .catch(err => { if (!ac.signal.aborted) setError(errorMessage(err)); });
    return () => ac.abort();
  }, [entry.entry_id, entry.revision_id]);
  if (!node || node.revision_id !== entry.revision_id) return <div class="canvas-card-body xs muted">{error || t("Loading…")}</div>;
  const [, extId, subkind] = node.kind.split(":");
  const extension = extensions.find(e => e.id === extId && e.enabled);
  const spec = extension?.node_kinds?.find(k => k.kind === subkind);
  const refresh = async () => {
    if (busy) return;
    setBusy(true);
    try {
      await apiFetch(`/entries/${encodeURIComponent(node.id)}/actions/refresh`, { method: "POST", body: { base_revision: node.revision_id } });
    } catch (e) { onToast(errorMessage(e), "danger"); }
    finally { setBusy(false); }
  };
  return <div class="live-plugin-body" onPointerDown={e => e.stopPropagation()}>
    {extension && spec?.card_ui && !SAFE_MODE && extension.effective_permissions.includes("ui.panel") ?
      <ExtFrame key={`${extension.content_hash}:${node.id}:${node.revision_id}`} extId={extension.id} contentHash={extension.content_hash}
        path={spec.card_ui} nodeId={node.id} node={node} branchId={branchId} theme={theme} locale={locale} title={node.title} className="canvas-plugin-frame" onToast={onToast} /> :
      <div class="canvas-card-body" style="overflow:auto">
        {Object.entries(node.props).slice(0, 6).map(([key, value]) => <div key={key} class="live-plugin-kv"><span class="xs muted">{key}</span><span class="xs truncate">{typeof value === "string" ? value : JSON.stringify(value)}</span></div>)}
      </div>}
    {extension && <button class="btn-ghost btn-xs" title={t("Refresh live data")} disabled={busy} onClick={refresh}><Icon n="refresh" s={12} />{t("Refresh")}</button>}
  </div>;
}

function FileExcerpt({ entry }: { entry: VfsEntryInfo }) {
  const { locale } = useI18n();
  const [text, setText] = useState("");
  const info = classifyVfsEntry(entry);
  useEffect(() => {
    const ac = new AbortController();
    setText("");
    if (!entry.revision_id || !entry.local_present || !info.isTextPreferred) return;
    void apiFetch<VfsReadResp>(`/vfs/file?path=${encodeURIComponent(entry.path)}&max_bytes=1024`, { signal: ac.signal })
      .then(res => { if (!ac.signal.aborted && res.entry.entry_id === entry.entry_id && res.entry.revision_id === entry.revision_id) setText(res.content || ""); })
      .catch(() => {});
    return () => ac.abort();
  }, [entry.entry_id, entry.revision_id, entry.path, entry.local_present, info.isTextPreferred]);
  const table = useMemo(() => isTabularFile(entry.name, entry.mime_type) && text ? parseCsv(text, tabularFormatMeta(entry.name, entry.mime_type).delimiter, 3) : null, [text, entry.name, entry.mime_type]);
  return <div class="canvas-card-body canvas-file-excerpt">
    {table ? <table class="xs"><thead><tr>{table.headers.slice(0, 4).map((h, i) => <th key={i}>{h}</th>)}</tr></thead><tbody>{table.rows.map((r, i) => <tr key={i}>{r.slice(0, 4).map((v, j) => <td key={j}>{v}</td>)}</tr>)}</tbody></table>
      : text ? <div class="small" style="white-space:pre-wrap;overflow-wrap:anywhere">{text}</div>
      : <span class="muted xs">{locale === "zh" ? info.labelZh : info.labelEn} · {formatBytesCompact(entry.byte_len)}{entry.local_present ? "" : locale === "zh" ? " · 待下载" : " · Remote"}</span>}
  </div>;
}

export function LiveNodeCard({ card, selected, dragging, compact, extensions, branchId, theme, canReference, onAction, onSelect, onGesture, onToast }: {
  card: CanvasCard; selected: boolean; dragging: boolean; compact: boolean; extensions: ExtensionSummary[]; branchId: string | null; theme: Theme; canReference: boolean;
  onAction: (action: CardAction, card: CanvasCard) => void; onSelect: () => void;
  onGesture: (event: PointerEvent, type: "move" | "resize" | "wire") => void;
  onToast: (message: string, tone?: "ok" | "danger") => void;
}) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const [external, setExternal] = useState<VfsEntryInfo | null>(null);
  useEffect(() => {
    if (card.kind !== "entry" || card.entry) return;
    const ac = new AbortController();
    void apiFetch<VfsEntryInfo>(`/entries/${encodeURIComponent(card.target)}`, { signal: ac.signal })
      .then(entry => { if (!ac.signal.aborted) setExternal(entry); }).catch(() => {});
    return () => ac.abort();
  }, [card.kind, card.target, card.entry]);
  const entry = card.entry ?? (external?.entry_id === card.target ? external : undefined);
  const heads = entry?.heads || card.heads;
  const headsTruncated = entry?.heads_truncated ?? card.headsTruncated;
  const title = entry?.name || card.title || card.target;
  const item = entry ? { ...card, entry, heads, title } : card;
  const act = (name: CardAction) => onAction(name, item);
  const directory = entry?.entry_type === "dir";
  const canPlace = card.kind !== "entry" || !!entry?.entry_id;
  const doc = !!entry && classifyVfsEntry(entry).category === "markdown";
  const canMerge = heads.length > 1 && (doc || card.kind === "branch");
  const kind = directory ? (zh ? "文件夹" : "Folder") : doc ? t("Doc") : card.kind === "branch" ? t("Branch") : entry?.entry_type === "ext" ? (zh ? "扩展" : "Extension") : entry?.entry_type === "file" ? (zh ? "文件" : "File") : card.kind;
  const open = card.kind === "branch" || card.kind === "run" || (entry && (directory || entry.entry_type === "file"));
  const menu: ActionMenuItem[] = [];
  if (open) menu.push({ label: t("Open"), icon: "arrowRight", onClick: () => act("open") });
  if (canPlace) menu.push({ label: zh ? "布局…" : "Layout…", icon: "layout", onClick: () => act("layout") }, { label: zh ? "连接到…" : "Connect to…", icon: "link", onClick: () => act("connect") });
  if (entry?.entry_id) {
    if (canReference) menu.push({ label: t("Ask AI with this"), icon: "spark", onClick: () => act("reference") });
    if (entry.revision_id) menu.push({ label: t("Comments"), icon: "message", onClick: () => act("comments") });
    menu.push({ label: t("Rename"), icon: "pencil", onClick: () => act("rename") }, { label: t("Duplicate"), icon: "copy", onClick: () => act("duplicate") });
  }
  if (card.placement) menu.push({ label: zh ? "移除摆放" : "Remove placement", onClick: () => act("remove") });
  if (entry?.entry_id) menu.push({ label: t("Delete"), icon: "trash", danger: true, onClick: () => act("delete") });
  const collapsed = card.placement?.collapsed;
  return <article data-card-key={card.key} class={`canvas-card live-node-card ${selected ? "is-selected" : ""} ${dragging ? "is-dragging" : ""}`}
    style={{ width: card.w, height: card.h, transform: `translate3d(${card.x}px,${card.y}px,0)`, ...(card.placement?.color ? { borderColor: card.placement.color } : {}) }}
    onPointerDown={onSelect} onDblClick={e => { if (open && !(e.target as Element).closest("button, input, iframe")) act("open"); }}>
    <div class="canvas-card-head" onPointerDown={e => { if (canPlace && !(e.target as Element).closest("button")) onGesture(e, "move"); }}>
      <div class="canvas-card-head-left"><Icon n={directory ? "folder" : doc ? "bookOpen" : card.kind === "branch" ? "gitBranch" : entry?.entry_type === "ext" ? "box" : "fileText"} s={14} /><span class="canvas-card-title truncate" title={title}>{title}</span></div>
      {heads.length > 1 && <button class="btn-ghost btn-xs canvas-head-count" aria-label={zh ? "查看多个版本" : "View heads"} onClick={() => act(canMerge ? "merge" : "open")} disabled={!canMerge && !open}><Icon n="gitPr" s={12} />{heads.length}{headsTruncated ? "+" : ""} {zh ? "个头" : "heads"}</button>}
      <ActionMenu items={menu} ariaLabel={t("Actions")} align="right" />
    </div>
    {!collapsed && !compact && <>
      {entry?.entry_type === "ext" && entry.revision_id ? <ExtensionBody entry={entry} extensions={extensions} branchId={branchId} theme={theme} onToast={onToast} />
        : entry?.entry_type === "file" && heads.length <= 1 ? <FileExcerpt entry={entry} />
        : <div class="canvas-card-body xs muted" style="flex:1;overflow:auto">{kind}{heads.length > 1 && heads.map(h => <div class="mono truncate" key={h} title={h}>{h}</div>)}</div>}
      <div class="row gap-1" style="padding:4px 10px 9px">
        {open && <button class="btn-ghost btn-xs" onClick={() => act("open")}><Icon n="arrowRight" s={12} />{directory ? t("Open folder") : t("Open")}</button>}
        {canMerge && <button class="btn-primary btn-xs" onClick={() => act("merge")}><Icon n="gitPr" s={12} />{zh ? "合流…" : "Merge…"}</button>}
      </div>
    </>}
    {canPlace && <><button class="canvas-port canvas-port-out" title={zh ? "连接卡片" : "Connect cards"} aria-label={zh ? "连接卡片" : "Connect cards"}
      onPointerDown={e => onGesture(e, "wire")} onClick={e => { if (e.detail === 0) act("connect"); }} />
      {!collapsed && <div class="canvas-resize-handle" title={t("Drag to resize")} onPointerDown={e => onGesture(e, "resize")} />}</>}
  </article>;
}
