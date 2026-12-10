import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import { apiFetch, errorMessage } from "./api.ts";
import { canvasCards, extendCanvas, moreLayout, readCanvas } from "./canvasData.ts";
import type { CanvasCard, CanvasData, Placement } from "./canvasData.ts";
import { CanvasActionDialog, duplicateEntry } from "./CanvasModals.tsx";
import type { CanvasDialog, Layout } from "./CanvasModals.tsx";
import { VfsExplorer } from "./VfsExplorer.tsx";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { LiveNodeCard } from "./LiveNodeCard.tsx";
import type { CardAction } from "./LiveNodeCard.tsx";
import type { BranchInfo, ExtensionSummary, Theme, VfsEntryInfo } from "./types.ts";
import { EmptyState, ModalDialog, Spinner } from "./ui.tsx";
import { classifyVfsEntry } from "./vfsUtils.ts";
import { listenWorkspace } from "./useVfsListing.ts";

export interface CanvasViewProps {
  canvasId: string | null;
  branches: BranchInfo[];
  theme: Theme;
  extensions?: ExtensionSummary[];
  activeBranch?: BranchInfo | null;
  focusTarget?: { id: string; nonce: number } | null;
  onEnterCanvas: (directoryId: string | null) => void;
  onOpenBranchChat: (branchId: string) => void;
  onOpenDoc: (entryId: string) => void;
  onReferenceEntry?: (entry: VfsEntryInfo) => void;
  onCreateBranch?: (options: { directory_id: string | null }) => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}

type Camera = { x: number; y: number; scale: number };
type Gesture = {
  pointer: number; x: number; y: number; toX: number; toY: number; camera: Camera;
  mode: "pan" | "move" | "resize" | "wire"; card?: CanvasCard;
};
const clampScale = (scale: number) => Math.max(0.15, Math.min(2.5, scale));
function geometry(g: Gesture) {
  const dx = (g.toX - g.x) / g.camera.scale;
  const dy = (g.toY - g.y) / g.camera.scale;
  const card = g.card!;
  return g.mode === "resize" ? { w: Math.max(160, Math.round(card.w + dx)), h: Math.max(88, Math.round(card.h + dy)) }
    : { x: Math.round(card.x + dx), y: Math.round(card.y + dy) };
}

export function CanvasView(props: CanvasViewProps) {
  return <DirectoryCanvas key={props.canvasId || "/"} {...props} />;
}

function DirectoryCanvas({ canvasId, branches, theme, extensions, activeBranch, focusTarget, onEnterCanvas, onOpenBranchChat, onOpenDoc, onReferenceEntry, onCreateBranch, onToast }: CanvasViewProps) {
  const { t, locale } = useI18n();
  const zh = locale === "zh";
  const [view, setView] = useState<"board" | "list">("board");
  const [listPath, setListPath] = useState<string | null>(null);
  const [listFile, setListFile] = useState<VfsEntryInfo | null>(null);
  const [data, setData] = useState<CanvasData | null>(null);
  const [error, setError] = useState("");
  const [localExtensions, setLocalExtensions] = useState<ExtensionSummary[]>([]);
  const [dialog, setDialog] = useState<CanvasDialog | null>(null);
  const [runPlan, setRunPlan] = useState<unknown>(null);
  const [selected, setSelected] = useState("");
  const [camera, setCamera] = useState<Camera>({ x: 32, y: 36, scale: 1 });
  const [size, setSize] = useState({ width: 0, height: 0 });
  const [preview, setPreview] = useState<{ key: string; patch: Layout } | null>(null);
  const [wire, setWire] = useState<{ from: CanvasCard; x: number; y: number } | null>(null);
  const viewport = useRef<HTMLDivElement>(null);
  const request = useRef<AbortController | null>(null);
  const pages = useRef(1);
  const [loadingPage, setLoadingPage] = useState(false);
  const life = useRef(new AbortController());
  const gesture = useRef<Gesture | null>(null);
  const frame = useRef(0);
  const writes = useRef(new Map<string, Promise<Placement>>());
  const materialized = useRef(new Map<string, Placement>());
  const focusNonce = useRef<number | null>(null);
  const latest = useRef(data);
  latest.current = data;

  const reload = useCallback(() => {
    if (life.current.signal.aborted) return;
    request.current?.abort();
    const ac = new AbortController();
    request.current = ac;
    setLoadingPage(false);
    void readCanvas(canvasId, ac.signal, pages.current).then(value => {
      if (ac.signal.aborted) return;
      setData(value);
      setError("");
      const ids = new Set(value.placements.map(p => p.id));
      for (const [key, p] of materialized.current) if (!ids.has(p.id)) materialized.current.delete(key);
    }).catch(e => { if (!ac.signal.aborted) setError(errorMessage(e)); });
  }, [canvasId]);
  async function loadNextPage() {
    if (!data || !moreLayout(data) || loadingPage) return;
    request.current?.abort();
    const ac = new AbortController();
    request.current = ac;
    setLoadingPage(true);
    try {
      const next = await extendCanvas(data, ac.signal);
      if (!ac.signal.aborted) { pages.current++; setData(next); }
    } catch (e) { if (!ac.signal.aborted) setError(errorMessage(e)); }
    finally { if (!ac.signal.aborted) setLoadingPage(false); }
  }
  useEffect(() => {
    reload();
    const off = listenWorkspace((name, change) => {
      const id = canvasId || "";
      if (name === "ready" || name === "resync") { reload(); return; }
      if (name !== "workspace.changed" || (change.commit_cursor !== undefined && latest.current && change.commit_cursor <= latest.current.cursor)) return;
      const entryIds = new Set(change.entry_ids);
      const branchIds = new Set(change.branch_ids);
      const current = latest.current;
      if (change.canvas_directory_ids?.includes(id) || change.directory_ids?.includes(id) || entryIds.has(id) ||
          current?.entries.some(e => e.entry_id && entryIds.has(e.entry_id)) ||
          current?.placements.some(p => entryIds.has(p.target_id) || branchIds.has(p.target_id))) reload();
    });
    return () => { off(); request.current?.abort(); life.current.abort(); cancelAnimationFrame(frame.current); };
  }, [canvasId, reload]);
  useEffect(() => {
    if (extensions) return;
    let ac: AbortController | undefined;
    function read() {
      ac?.abort();
      const next = new AbortController();
      ac = next;
      void apiFetch<ExtensionSummary[]>("/extensions", { signal: next.signal }).then(items => { if (!next.signal.aborted) setLocalExtensions(items); })
        .catch(() => { if (!next.signal.aborted) setLocalExtensions([]); });
    }
    read();
    const off = listenWorkspace(name => { if (name === "extension.updated" || name === "extension.deleted" || name === "ready" || name === "resync") { setLocalExtensions([]); read(); } });
    return () => { off(); ac?.abort(); };
  }, [extensions]);

  // Reattach whenever the board DOM is mounted, including a return from the file manager.
  useLayoutEffect(() => {
    const el = viewport.current;
    if (view !== "board" || !el) return;
    const measure = () => setSize({ width: el.clientWidth, height: el.clientHeight });
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(el);
    return () => { observer.disconnect(); cancelAnimationFrame(frame.current); frame.current = 0; gesture.current = null; };
  }, [view]);

  const cards = useMemo(() => data ? canvasCards(data, branches) : [], [data, branches]);
  const displayed = useMemo(() => preview ? cards.map(c => c.key === preview.key ? { ...c, ...preview.patch } : c) : cards, [cards, preview]);
  const byKey = useMemo(() => new Map(displayed.map(c => [c.key, c])), [displayed]);
  const visible = useMemo(() => {
    const padding = 120;
    return displayed.filter(c => (c.x + c.w) * camera.scale + camera.x >= -padding && c.x * camera.scale + camera.x <= size.width + padding &&
      (c.y + c.h) * camera.scale + camera.y >= -padding && c.y * camera.scale + camera.y <= size.height + padding);
  }, [displayed, camera, size]);
  useEffect(() => {
    if (!focusTarget || focusNonce.current === focusTarget.nonce) return;
    const card = cards.find(c => c.target === focusTarget.id || c.key === focusTarget.id);
    if (!card) return;
    if (view !== "board") { setView("board"); return; }
    if (!size.width || !size.height) return;
    focusNonce.current = focusTarget.nonce;
    setSelected(card.key);
    setCamera(prev => ({ ...prev, x: size.width / 2 - (card.x + card.w / 2) * prev.scale, y: size.height / 2 - (card.y + card.h / 2) * prev.scale }));
  }, [focusTarget?.id, focusTarget?.nonce, cards, view, size]);

  function persist(card: CanvasCard, patch: Layout = {}): Promise<Placement> {
    const previous = writes.current.get(card.key);
    const task = (async () => {
      const existing = (previous ? await previous : undefined) ?? card.placement ?? materialized.current.get(card.key);
      if (existing && !Object.keys(patch).length) return existing;
      const placement = existing ? await apiFetch<Placement>(`/placements/${encodeURIComponent(existing.id)}`, { method: "PATCH", body: patch })
        : await apiFetch<Placement>("/placements", { method: "POST", body: { directory_id: canvasId, target_kind: card.kind, target_id: card.target, x: card.x, y: card.y, w: card.w, h: card.h, ...patch } });
      if (!life.current.signal.aborted) {
        if (!card.placement) materialized.current.set(card.key, placement);
        setData(current => current ? { ...current, placements: [...current.placements.filter(p => p.id !== placement.id), placement] } : current);
      }
      return placement;
    })();
    writes.current.set(card.key, task);
    const done = () => { if (writes.current.get(card.key) === task) writes.current.delete(card.key); };
    void task.then(done, done);
    return task;
  }

  function openList(path = data?.directory?.path || "/", file: VfsEntryInfo | null = null) {
    setPreview(null); setWire(null); setListPath(path); setListFile(file); setView("list");
  }
  async function act(action: CardAction, card: CanvasCard) {
    try {
      if (action === "open" && card.kind === "branch") onOpenBranchChat(card.target);
      else if (action === "open" && card.kind === "run") {
        const plan = await apiFetch(`/runs/${encodeURIComponent(card.target)}/plan`, { signal: life.current.signal });
        if (!life.current.signal.aborted) setRunPlan(plan);
      } else if (action === "open" && card.entry) {
        const e = card.entry;
        if (e.entry_type === "dir" && e.entry_id) onEnterCanvas(e.entry_id);
        else if (e.entry_type === "dir") openList(e.path);
        else if (e.entry_id && classifyVfsEntry(e).category === "markdown") onOpenDoc(e.entry_id);
        else openList(e.parent_dir, e);
      } else if (action === "duplicate" && card.entry) { await duplicateEntry(card.entry); reload(); }
      else if (action === "reference" && card.entry) onReferenceEntry?.(card.entry);
      else if (action !== "open" && action !== "reference" && action !== "duplicate") setDialog({ type: action, card });
    } catch (e) { if (!life.current.signal.aborted) onToast(errorMessage(e), "danger"); }
  }
  function zoom(factor: number, x = size.width / 2, y = size.height / 2) {
    setCamera(c => { const scale = clampScale(c.scale * factor); return { scale, x: x - (x - c.x) * scale / c.scale, y: y - (y - c.y) * scale / c.scale }; });
  }
  function fit() {
    if (!cards.length) { setCamera({ x: 32, y: 36, scale: 1 }); return; }
    let left = Infinity, top = Infinity, right = -Infinity, bottom = -Infinity;
    for (const c of cards) { left = Math.min(left, c.x); top = Math.min(top, c.y); right = Math.max(right, c.x + c.w); bottom = Math.max(bottom, c.y + c.h); }
    const scale = clampScale(Math.min(1, (size.width - 64) / (right - left), (size.height - 64) / (bottom - top)));
    setCamera({ scale, x: (size.width - (left + right) * scale) / 2, y: (size.height - (top + bottom) * scale) / 2 });
  }
  function start(event: PointerEvent, mode: Gesture["mode"], card?: CanvasCard) {
    if (gesture.current || (event.button !== 0 && !(mode === "pan" && event.button === 1))) return;
    event.stopPropagation(); event.preventDefault();
    viewport.current?.setPointerCapture(event.pointerId);
    setSelected(card?.key || "");
    gesture.current = { pointer: event.pointerId, mode, card, x: event.clientX, y: event.clientY, toX: event.clientX, toY: event.clientY, camera };
  }
  function draw(g: Gesture) {
    if (g.mode === "pan") setCamera({ ...g.camera, x: g.camera.x + g.toX - g.x, y: g.camera.y + g.toY - g.y });
    else if (g.mode === "wire") {
      const rect = viewport.current!.getBoundingClientRect();
      setWire({ from: g.card!, x: (g.toX - rect.left - g.camera.x) / g.camera.scale, y: (g.toY - rect.top - g.camera.y) / g.camera.scale });
    } else setPreview({ key: g.card!.key, patch: geometry(g) });
  }
  function move(event: PointerEvent) {
    const g = gesture.current;
    if (!g || g.pointer !== event.pointerId) return;
    g.toX = event.clientX; g.toY = event.clientY;
    if (!frame.current) frame.current = requestAnimationFrame(() => { frame.current = 0; if (gesture.current === g) draw(g); });
  }
  function finish(event: PointerEvent, canceled = false) {
    const g = gesture.current;
    if (!g || g.pointer !== event.pointerId) return;
    gesture.current = null;
    cancelAnimationFrame(frame.current); frame.current = 0;
    if (viewport.current?.hasPointerCapture(event.pointerId)) viewport.current.releasePointerCapture(event.pointerId);
    setWire(null);
    if (canceled) { setPreview(null); return; }
    g.toX = event.clientX; g.toY = event.clientY;
    if (g.mode === "pan") { draw(g); return; }
    const moved = Math.hypot(g.toX - g.x, g.toY - g.y) >= 3;
    if (g.mode === "wire") {
      const hit = document.elementFromPoint(g.toX, g.toY)?.closest<HTMLElement>("[data-card-key]");
      const to = hit?.dataset.cardKey;
      if (!moved || (to && to !== g.card!.key)) setDialog({ type: "connect", card: g.card!, to: moved ? to : undefined });
    } else if (moved) {
      const key = g.card!.key;
      const patch = geometry(g);
      const draft = { key, patch };
      setPreview(draft);
      void persist(g.card!, patch).then(() => reload(), e => onToast(errorMessage(e), "danger")).finally(() => setPreview(p => p === draft ? null : p));
    } else setPreview(null);
  }

  if (view === "list") return <VfsExplorer jumpPath={listPath} initialFile={listFile} onOpenDoc={onOpenDoc} onToast={onToast}
    onOpenCanvas={id => { if (id !== canvasId) onEnterCanvas(id); setView("board"); }} />;
  return <div class="canvas-shell">
    <div class="canvas-submode-bar directory-toolbar" role="toolbar" aria-label={zh ? "目录画布" : "Directory canvas"}>
      {canvasId && <button class="canvas-submode-btn" aria-label={t("Parent folder")} disabled={!data} onClick={() => { if (data?.directory?.parent_dir === "/_recovered") openList("/_recovered"); else onEnterCanvas(data?.directory?.parent_id || null); }}><Icon n="arrowUp" s={13}/></button>}
      <span class="small mono truncate" title={data?.directory?.path}>{data?.directory?.path || "/"}</span>
      <span class="canvas-submode-btn active" aria-current="page"><Icon n="network" s={13}/>{zh ? "空间画布" : "Canvas"}</span>
      <button class="canvas-submode-btn" disabled={!data} onClick={() => openList()}><Icon n="listView" s={13}/>{t("List view")}</button>
      <button class="canvas-submode-btn" disabled={!data} onClick={() => setDialog({ type: "create" })}><Icon n="plus" s={13}/>{t("Create")}</button>
      {onCreateBranch && <button class="canvas-submode-btn" onClick={() => onCreateBranch({ directory_id: canvasId })}><Icon n="gitBranch" s={13}/>{zh ? "新建分支" : "New branch"}</button>}
      {data && moreLayout(data) && <button class="canvas-submode-btn" disabled={loadingPage} onClick={() => void loadNextPage()}>{zh ? "加载更多摆放和连线" : "Load more layout"}</button>}
      <button class="canvas-submode-btn" aria-label={zh ? "缩小" : "Zoom out"} onClick={() => zoom(1 / 1.2)}><Icon n="minus" s={13}/></button>
      <button class="canvas-submode-btn mono" title={zh ? "适应窗口" : "Fit to view"} onClick={fit}><Icon n="fit" s={13}/>{Math.round(camera.scale * 100)}%</button>
      <button class="canvas-submode-btn" aria-label={zh ? "放大" : "Zoom in"} onClick={() => zoom(1.2)}><Icon n="plus" s={13}/></button>
    </div>
    {error && <div class="row gap-2" role="alert"><span class="small">{error}</span><button class="btn-ghost btn-xs" onClick={reload}>{t("Retry")}</button></div>}
    {!data && !error && <Spinner size={16}/>}
    <div ref={viewport} class={`canvas-viewport ${wire ? "is-wiring" : ""}`} style={{ backgroundSize: `${24 * camera.scale}px ${24 * camera.scale}px`, backgroundPosition: `${camera.x}px ${camera.y}px` }}
      onPointerDown={e => { if (!(e.target as Element).closest("article,button,svg path")) start(e, "pan"); }} onPointerMove={move}
      onPointerUp={e => finish(e)} onPointerCancel={e => finish(e, true)} onLostPointerCapture={e => finish(e, true)}
      onWheel={e => { e.preventDefault(); const rect = e.currentTarget.getBoundingClientRect(); if (e.ctrlKey || e.metaKey) zoom(Math.exp(-e.deltaY * 0.012), e.clientX - rect.left, e.clientY - rect.top); else setCamera(c => ({ ...c, x: c.x - e.deltaX, y: c.y - e.deltaY })); }}>
      {data && !cards.length && <EmptyState compact icon="layout" title={zh ? "这个目录还没有内容" : "This folder is empty"} actions={<button class="btn-primary btn-sm" onClick={() => setDialog({ type: "create" })}>{t("Create")}</button>} />}
      <div class="canvas-world" style={{ transform: `translate3d(${camera.x}px,${camera.y}px,0) scale(${camera.scale})` }}>
        <svg class="canvas-edges-svg" width="1" height="1">
          {data?.links.map(link => {
            const a = byKey.get(link.from_placement_id), b = byKey.get(link.to_placement_id);
            if (!a || !b) return null;
            const x = a.x + a.w / 2, y = a.y + a.h, endX = b.x + b.w / 2, endY = b.y;
            if (Math.max(x, endX) * camera.scale + camera.x < -100 || Math.min(x, endX) * camera.scale + camera.x > size.width + 100 ||
                Math.max(y, endY) * camera.scale + camera.y < -100 || Math.min(y, endY) * camera.scale + camera.y > size.height + 100) return null;
            const path = `M${x},${y} C${x},${y + 60} ${endX},${endY - 60} ${endX},${endY}`;
            return <g key={link.id} role="button" tabIndex={0} aria-label={link.label || `${a.title} → ${b.title}`} onClick={() => setDialog({ type: "link", link })} onKeyDown={e => { if (e.key === "Enter") setDialog({ type: "link", link }); }}>
              <path d={path} class="canvas-edge edge-primary"/><path d={path} class="canvas-edge-hit"/>
              {link.label && <text x={(x + endX) / 2} y={(y + endY) / 2 - 4} text-anchor="middle" fill="var(--ink)" font-size="12" style="pointer-events:auto;cursor:pointer">{link.label}</text>}
            </g>;
          })}
          {wire && <path class="canvas-edge canvas-edge-preview" d={`M${wire.from.x + wire.from.w / 2},${wire.from.y + wire.from.h} L${wire.x},${wire.y}`}/>}
        </svg>
        {visible.map(card => <LiveNodeCard key={card.key} card={card} selected={selected === card.key} dragging={preview?.key === card.key}
          compact={camera.scale < .32} extensions={extensions || localExtensions} branchId={activeBranch?.id || null} theme={theme} canReference={!!onReferenceEntry}
          onSelect={() => setSelected(card.key)} onGesture={(event, mode) => start(event, mode, card)} onAction={act} onToast={onToast} />)}
      </div>
    </div>
    {dialog && data && <CanvasActionDialog dialog={dialog} cards={cards} data={data} extensions={extensions || localExtensions} persist={persist} onOpenDoc={onOpenDoc} onChanged={reload} onClose={() => setDialog(null)} />}
    {runPlan && <ModalDialog open ariaLabel={zh ? "执行计划" : "Run plan"} onClose={() => setRunPlan(null)} className="modal"><div class="modal-body"><pre>{JSON.stringify(runPlan, null, 2)}</pre><button class="btn-ghost btn-sm" onClick={() => setRunPlan(null)}>{t("Close")}</button></div></ModalDialog>}
  </div>;
}
