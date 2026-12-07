import type { TargetedKeyboardEvent } from "preact";
import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import { apiFetch, errorMessage, formatCost, makeIdempotencyKey, scopedStorageKey } from "./api.ts";
import { CanvasSearchModal, CanvasTurnDetailModal } from "./CanvasModals.tsx";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type {
  BranchInfo,
  GlobalGraphView,
  GraphBranchPointer,
  GraphCardView,
  GraphEdgeView,
  GraphSearchResult,
  LlmCallInfo,
  ModelInfo,
  RetryNotice,
} from "./types.ts";
import { useImeGuard } from "./ui.tsx";

const CARD_W = 296;
const DRAFT_CARD_W = 316;
const MIN_SCALE = 0.16;
const MAX_SCALE = 2.2;
const LOD_ZOOM = 0.36;
const CULL_MARGIN = 360;

type PaletteKind = "draft_turn" | "system_block" | "content_block" | "event_source" | "draft_checkpoint";

interface LocalDraftNode {
  id: string;
  kind: PaletteKind;
  x: number;
  y: number;
  parentIds: string[]; // commit_ids
  title: string;
  text: string;
  source?: string;
  runMode?: "continue" | "new" | null;
  createdAt: number;
}

interface InlineEditState {
  title: string;
  text: string;
  source: string;
  saving: boolean;
}

interface WireDragState {
  fromCardId: string;
  fromCommitId: string;
  startX: number;
  startY: number;
  curX: number;
  curY: number;
  targetId: string | null; // card_id or local draft id
  dropState: "none" | "valid" | "warn" | "invalid";
}

interface PaletteDragState {
  kind: PaletteKind;
  pointerId: number;
  startX: number;
  startY: number;
  clientX: number;
  clientY: number;
  moved: boolean;
  targetCardId: string | null;
}

function isResourceKind(kind: string): boolean {
  return kind === "system_block" || kind === "content_block" || kind === "event_source";
}

function cardWidth(kind: string): number {
  return kind === "draft_turn" ? DRAFT_CARD_W : CARD_W;
}

function estCardHeight(card: GraphCardView): number {
  if (card.kind === "turn") {
    const hasUser = Boolean(card.user_preview);
    const hasAsst = Boolean(card.assistant_preview);
    const steerH = (card.steers?.length || 0) * 44;
    return (hasUser && hasAsst ? 216 : 160) + steerH;
  }
  if (card.kind === "checkpoint" || card.kind === "revert") return 152;
  return 156;
}

function estDraftHeight(d: LocalDraftNode): number {
  if (d.kind === "draft_turn") return 216;
  if (d.kind === "draft_checkpoint") return 134;
  return 236;
}

function bezierEdgePath(
  fromPos: { x: number; y: number },
  fromW: number,
  fromH: number,
  toPos: { x: number; y: number },
  toW: number,
  toH: number,
  isRevertRef = false
): string {
  if (isRevertRef) {
    const sx = fromPos.x;
    const sy = fromPos.y + Math.min(fromH * 0.5, 52);
    const ex = toPos.x;
    const ey = toPos.y + Math.min(toH * 0.5, 52);
    const arcX = Math.min(sx, ex) - Math.min(180, Math.max(60, Math.abs(sy - ey) * 0.25));
    return `M ${sx} ${sy} C ${arcX} ${sy}, ${arcX} ${ey}, ${ex} ${ey}`;
  }

  const bx = fromPos.x + fromW / 2;
  const by = fromPos.y + fromH;
  const tx = toPos.x + toW / 2;
  const ty = toPos.y;

  if (ty >= by + 12) {
    const ctrl = Math.max(36, Math.min(180, (ty - by) * 0.48));
    return `M ${bx} ${by} C ${bx} ${by + ctrl}, ${tx} ${ty - ctrl}, ${tx} ${ty}`;
  }

  const leftToRight = toPos.x >= fromPos.x;
  const sx = leftToRight ? fromPos.x + fromW : fromPos.x;
  const ex = leftToRight ? toPos.x : toPos.x + toW;
  const sy = fromPos.y + Math.min(fromH * 0.5, 64);
  const ey = toPos.y + Math.min(toH * 0.5, 64);
  const dx = Math.abs(ex - sx);
  const hCtrl = Math.max(44, Math.min(160, dx * 0.48));
  const dir = leftToRight ? 1 : -1;
  return `M ${sx} ${sy} C ${sx + dir * hCtrl} ${sy}, ${ex - dir * hCtrl} ${ey}, ${ex} ${ey}`;
}

function wireBezierPath(x1: number, y1: number, x2: number, y2: number): string {
  const dy = y2 - y1;
  const ctrl = Math.max(40, Math.min(180, Math.abs(dy) * 0.45));
  return `M ${x1} ${y1} C ${x1} ${y1 + ctrl}, ${x2} ${y2 - ctrl}, ${x2} ${y2}`;
}

function extractBlockFields(card: GraphCardView): { title: string; text: string; source: string } {
  const p = card.payload || {};
  const title = typeof p.title === "string" ? p.title : card.title || "";
  const source = typeof p.source === "string" ? p.source : card.source || "custom-event";
  if (card.kind === "system_block" || card.kind === "event_source") {
    const text = typeof p.text === "string" ? p.text : card.text_preview || "";
    return { title, text, source };
  }
  if (Array.isArray(p.content)) {
    const texts: string[] = [];
    for (const blk of p.content as Array<{ text?: unknown }>) {
      if (blk && typeof blk.text === "string") texts.push(blk.text);
    }
    return { title, text: texts.join("\n\n"), source };
  }
  return { title, text: typeof p.text === "string" ? p.text : card.text_preview || "", source };
}

function computeAutoLayout(cards: GraphCardView[], edges: GraphEdgeView[]): Map<string, { x: number; y: number }> {
  const result = new Map<string, { x: number; y: number }>();
  if (cards.length === 0) return result;

  const byId = new Map(cards.map((c) => [c.card_id, c]));
  const parents = new Map<string, string[]>();
  const children = new Map<string, string[]>();
  const inDegree = new Map<string, number>();

  for (const c of cards) {
    parents.set(c.card_id, []);
    children.set(c.card_id, []);
    inDegree.set(c.card_id, 0);
  }
  for (const e of edges) {
    if (e.edge_kind === "revert_ref" || e.from_card_id === e.to_card_id) continue;
    if (!byId.has(e.from_card_id) || !byId.has(e.to_card_id)) continue;
    const ps = parents.get(e.to_card_id)!;
    if (!ps.includes(e.from_card_id)) {
      ps.push(e.from_card_id);
      children.get(e.from_card_id)!.push(e.to_card_id);
      inDegree.set(e.to_card_id, (inDegree.get(e.to_card_id) || 0) + 1);
    }
  }

  const isolatedBlocks: GraphCardView[] = [];
  const mainCards: GraphCardView[] = [];
  for (const c of cards) {
    if (isResourceKind(c.kind) && (parents.get(c.card_id)?.length || 0) === 0 && (children.get(c.card_id)?.length || 0) === 0) {
      isolatedBlocks.push(c);
    } else {
      mainCards.push(c);
    }
  }

  const level = new Map<string, number>();
  const queue: string[] = [];
  const remIn = new Map(inDegree);
  for (const c of mainCards) {
    if ((remIn.get(c.card_id) || 0) === 0) {
      level.set(c.card_id, 0);
      queue.push(c.card_id);
    }
  }
  let head = 0;
  while (head < queue.length) {
    const u = queue[head++];
    const lu = level.get(u) || 0;
    for (const v of children.get(u) || []) {
      const nextLv = Math.max(level.get(v) || 0, lu + 1);
      level.set(v, nextLv);
      const deg = (remIn.get(v) || 1) - 1;
      remIn.set(v, deg);
      if (deg === 0) queue.push(v);
    }
  }
  for (const c of mainCards) {
    if (!level.has(c.card_id)) {
      level.set(c.card_id, Math.max(0, c.depth));
    }
  }

  const layers = new Map<number, GraphCardView[]>();
  for (const c of mainCards) {
    const lv = level.get(c.card_id) || 0;
    if (!layers.has(lv)) layers.set(lv, []);
    layers.get(lv)!.push(c);
  }

  const sortedLevels = [...layers.keys()].sort((a, b) => a - b);
  const colIdx = new Map<string, number>();
  const DX = 368;
  const ROW_GAP = 78;
  let curY = 0;

  for (const lv of sortedLevels) {
    const row = layers.get(lv)!;
    row.sort((a, b) => {
      const avgX = (id: string) => {
        const ps = parents.get(id) || [];
        const xs = ps.map((p) => colIdx.get(p)).filter((v): v is number => v !== undefined);
        return xs.length ? xs.reduce((s, x) => s + x, 0) / xs.length : Number.POSITIVE_INFINITY;
      };
      const ax = avgX(a.card_id);
      const bx = avgX(b.card_id);
      if (ax !== bx) return ax - bx;
      return a.created_at - b.created_at || a.card_id.localeCompare(b.card_id);
    });
    const totalW = (row.length - 1) * DX;
    const startX = -totalW / 2;
    let maxRowH = 152;
    row.forEach((card, i) => {
      const x = Math.round(startX + i * DX);
      const y = Math.round(curY);
      maxRowH = Math.max(maxRowH, estCardHeight(card));
      colIdx.set(card.card_id, x);
      result.set(card.card_id, { x, y });
    });
    curY += maxRowH + ROW_GAP;
  }

  if (isolatedBlocks.length > 0) {
    let maxX = 0;
    for (const pos of result.values()) {
      if (pos.x > maxX) maxX = pos.x;
    }
    const railX = mainCards.length > 0 ? Math.round(maxX + DX + 30) : 0;
    isolatedBlocks
      .sort((a, b) => a.created_at - b.created_at || a.card_id.localeCompare(b.card_id))
      .forEach((c, i) => {
        result.set(c.card_id, { x: railX, y: Math.round(i * 180) });
      });
  }

  return result;
}

function loadSavedCamera(): { tx: number; ty: number; scale: number } | null {
  try {
    const raw = localStorage.getItem(scopedStorageKey("mygo_canvas_cam_v6"));
    if (!raw) return null;
    const c = JSON.parse(raw);
    if (c && Number.isFinite(c.tx) && Number.isFinite(c.ty) && Number.isFinite(c.scale)) {
      return {
        tx: c.tx,
        ty: c.ty,
        scale: Math.max(MIN_SCALE, Math.min(MAX_SCALE, c.scale)),
      };
    }
  } catch {}
  return null;
}

function loadSavedDrafts(): LocalDraftNode[] {
  try {
    const raw = localStorage.getItem(scopedStorageKey("mygo_canvas_drafts_v6"));
    if (!raw) return [];
    const arr = JSON.parse(raw);
    if (Array.isArray(arr)) return arr as LocalDraftNode[];
  } catch {}
  return [];
}

let draftSeq = 1;
function nextDraftId(): string {
  draftSeq += 1;
  return `draft_${Date.now().toString(36)}_${draftSeq.toString(36)}`;
}

export interface CanvasViewProps {
  activeBranch: BranchInfo | null;
  refreshNonce: number;
  searchOpen: boolean;
  onCloseSearch: () => void;
  callsById: Map<string, LlmCallInfo>;
  activeModel?: ModelInfo;
  retryNotice: RetryNotice | null;
  runNode: string;
  nodeNameById?: Map<string, string>;
  multiNode?: boolean;
  onSelectBranch: (bid: string) => void;
  onCreateBranch: (opts?: { title?: string; from_branch_id?: string; head_commit_id?: string; select?: boolean }) => Promise<BranchInfo | null>;
  onRefreshGraph: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}

export function CanvasView({
  activeBranch,
  refreshNonce,
  searchOpen,
  onCloseSearch,
  callsById,
  activeModel,
  retryNotice,
  runNode,
  nodeNameById,
  multiNode,
  onSelectBranch,
  onCreateBranch,
  onRefreshGraph,
  onToast,
}: CanvasViewProps) {
  const { t } = useI18n();
  const ime = useImeGuard();
  const viewportRef = useRef<HTMLDivElement>(null);

  const [graph, setGraph] = useState<GlobalGraphView | null>(null);
  const [loading, setLoading] = useState(true);
  const [err, setErr] = useState("");
  const [vpSize, setVpSize] = useState({ w: 1200, h: 800 });

  const savedCam = useMemo(() => loadSavedCamera(), []);
  const [cam, setCam] = useState(() => savedCam ?? { tx: 220, ty: 80, scale: 0.92 });
  const camRef = useRef(cam);
  camRef.current = cam;
  const didInitialFitRef = useRef(Boolean(savedCam));
  const saveCamTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  // Local spatial drafts (Draft QA, Draft Checkpoint, unsaved new Resource blocks)
  const [drafts, setDrafts] = useState<LocalDraftNode[]>(() => loadSavedDrafts());
  const draftsRef = useRef(drafts);
  draftsRef.current = drafts;

  useEffect(() => {
    try {
      localStorage.setItem(scopedStorageKey("mygo_canvas_drafts_v6"), JSON.stringify(drafts));
    } catch {}
  }, [drafts]);

  // Inline editing for existing server resource blocks
  const [editingBlocks, setEditingBlocks] = useState<Record<string, InlineEditState>>({});
  const [runningDraftIds, setRunningDraftIds] = useState<Record<string, boolean>>({});
  const [busyActionId, setBusyActionId] = useState<string | null>(null);

  // Drag position overrides & height cache
  const [localPos, setLocalPos] = useState<Record<string, { x: number; y: number }>>({});
  const [draggingId, setDraggingId] = useState<string | null>(null);
  const [flashCardId, setFlashCardId] = useState<string | null>(null);
  const cardHeightsRef = useRef<Map<string, number>>(new Map());
  const [, bumpMeasure] = useState(0);
  const measureRafRef = useRef(0);

  // Interaction states
  const [panning, setPanning] = useState(false);
  const [spaceHeld, setSpaceHeld] = useState(false);
  const [altHeld, setAltHeld] = useState(false);
  const spaceHeldRef = useRef(false);
  spaceHeldRef.current = spaceHeld;

  const panRef = useRef<{ pointerId: number; startX: number; startY: number; tx: number; ty: number } | null>(null);
  const cardDragRef = useRef<{
    pointerId: number;
    id: string;
    isDraft: boolean;
    startClientX: number;
    startClientY: number;
    origX: number;
    origY: number;
    moved: boolean;
    altClonePending: boolean;
  } | null>(null);
  const suppressClickRef = useRef(false);

  const [wireDrag, setWireDrag] = useState<WireDragState | null>(null);
  const wireDragRef = useRef<WireDragState | null>(null);
  wireDragRef.current = wireDrag;

  const [paletteDrag, setPaletteDrag] = useState<PaletteDragState | null>(null);
  const paletteDragRef = useRef<PaletteDragState | null>(null);
  paletteDragRef.current = paletteDrag;

  const [selectedEdge, setSelectedEdge] = useState<
    | { kind: "server"; edge: GraphEdgeView }
    | { kind: "draft"; draftId: string; parentCommitId: string; ord: number }
    | null
  >(null);
  const [detailCard, setDetailCard] = useState<GraphCardView | null>(null);

  // Persist camera with debounce
  useEffect(() => {
    if (saveCamTimerRef.current) clearTimeout(saveCamTimerRef.current);
    saveCamTimerRef.current = setTimeout(() => {
      try {
        localStorage.setItem(scopedStorageKey("mygo_canvas_cam_v6"), JSON.stringify(cam));
      } catch {}
    }, 150);
    return () => {
      if (saveCamTimerRef.current) clearTimeout(saveCamTimerRef.current);
    };
  }, [cam]);

  useEffect(() => () => {
    if (measureRafRef.current) cancelAnimationFrame(measureRafRef.current);
  }, []);

  // Fetch global graph (re-fetches whenever activeBranch or refreshNonce changes)
  const fetchGraph = useCallback(
    async (signal?: AbortSignal) => {
      try {
        const qs = activeBranch?.id ? `?branch_id=${encodeURIComponent(activeBranch.id)}` : "";
        const data = await apiFetch<GlobalGraphView>(`/graph${qs}`, { signal });
        if (signal?.aborted) return;
        setGraph(data);
        setErr("");
        setLoading(false);
      } catch (e) {
        if (signal?.aborted) return;
        setErr(errorMessage(e));
        setLoading(false);
      }
    },
    [activeBranch?.id]
  );

  useEffect(() => {
    const ctrl = new AbortController();
    void fetchGraph(ctrl.signal);
    return () => ctrl.abort();
  }, [fetchGraph, refreshNonce]);

  // Track viewport size for virtual culling & fitView
  useEffect(() => {
    const el = viewportRef.current;
    if (!el) return;
    const update = () => setVpSize({ w: el.clientWidth || 1200, h: el.clientHeight || 800 });
    update();
    const ro = new ResizeObserver(update);
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  const cards = graph?.cards ?? [];
  const edges = graph?.edges ?? [];
  const graphBranches = graph?.branches ?? [];

  const cardById = useMemo(() => new Map(cards.map((c) => [c.card_id, c])), [cards]);
  const cardByCommitId = useMemo(() => {
    const m = new Map<string, GraphCardView>();
    for (const c of cards) {
      m.set(c.root_commit_id, c);
      m.set(c.head_commit_id, c);
      for (const cid of c.commit_ids || []) m.set(cid, c);
    }
    return m;
  }, [cards]);

  const branchPtrsByCardId = useMemo(() => {
    const m = new Map<string, GraphBranchPointer[]>();
    for (const br of graphBranches) {
      const cid = br.head_card_id || (br.head_commit_id ? cardByCommitId.get(br.head_commit_id)?.card_id : null);
      if (!cid) continue;
      if (!m.has(cid)) m.set(cid, []);
      m.get(cid)!.push(br);
    }
    return m;
  }, [graphBranches, cardByCommitId]);

  const branchByHeadCommit = useMemo(() => {
    const m = new Map<string, GraphBranchPointer>();
    for (const br of graphBranches) {
      if (br.head_commit_id && (!m.has(br.head_commit_id) || br.id === activeBranch?.id)) {
        m.set(br.head_commit_id, br);
      }
    }
    return m;
  }, [graphBranches, activeBranch?.id]);

  const activeOrderMap = useMemo(() => {
    const m = new Map<string, number>();
    (graph?.active_order ?? []).forEach((cid, i) => m.set(cid, i + 1));
    return m;
  }, [graph?.active_order]);

  const activeAncestorSet = useMemo(() => new Set(graph?.active_ancestor_card_ids ?? []), [graph?.active_ancestor_card_ids]);
  const revertedSet = useMemo(() => new Set(graph?.reverted_card_ids ?? []), [graph?.reverted_card_ids]);
  const coveredSet = useMemo(() => new Set(graph?.covered_card_ids ?? []), [graph?.covered_card_ids]);

  const incomingParentCommitIds = useMemo(() => {
    const m = new Map<string, string[]>();
    const sortedEdges = [...edges]
      .filter((e) => e.edge_kind !== "revert_ref")
      .sort((a, b) => a.ord - b.ord);
    for (const e of sortedEdges) {
      if (!m.has(e.to_card_id)) m.set(e.to_card_id, []);
      const arr = m.get(e.to_card_id)!;
      if (!arr.includes(e.parent_commit_id)) arr.push(e.parent_commit_id);
    }
    return m;
  }, [edges]);

  const autoLayoutMap = useMemo(() => computeAutoLayout(cards, edges), [cards, edges]);

  const getServerPos = useCallback(
    (card: GraphCardView) => {
      if (localPos[card.card_id]) return localPos[card.card_id];
      if (card.layout?.pinned) return { x: card.layout.x, y: card.layout.y };
      return autoLayoutMap.get(card.card_id) ?? { x: card.layout?.x ?? 0, y: card.layout?.y ?? 0 };
    },
    [localPos, autoLayoutMap]
  );

  const getHeight = useCallback(
    (id: string, fallback: number) => cardHeightsRef.current.get(id) ?? fallback,
    []
  );

  const screenToWorld = useCallback((clientX: number, clientY: number) => {
    const rect = viewportRef.current?.getBoundingClientRect();
    const lx = rect ? clientX - rect.left : clientX;
    const ly = rect ? clientY - rect.top : clientY;
    const c = camRef.current;
    return { x: (lx - c.tx) / c.scale, y: (ly - c.ty) / c.scale };
  }, []);

  const findFreePos = useCallback(
    (wantX: number, wantY: number): { x: number; y: number } => {
      let x = Math.round(wantX);
      let y = Math.round(wantY);
      const taken: Array<{ x: number; y: number }> = [];
      for (const c of cards) taken.push(getServerPos(c));
      for (const d of draftsRef.current) taken.push({ x: d.x, y: d.y });
      for (let attempt = 0; attempt < 24; attempt += 1) {
        const hit = taken.some((p) => Math.abs(p.x - x) < 42 && Math.abs(p.y - y) < 42);
        if (!hit) break;
        x += 34;
        y += 34;
      }
      return { x, y };
    },
    [cards, getServerPos]
  );

  const zoomAround = useCallback((factor: number, clientX?: number, clientY?: number) => {
    const el = viewportRef.current;
    const rect = el?.getBoundingClientRect();
    const px = clientX !== undefined && rect ? clientX - rect.left : (rect?.width || 1000) / 2;
    const py = clientY !== undefined && rect ? clientY - rect.top : (rect?.height || 700) / 2;
    setCam((c) => {
      const nextScale = Math.max(MIN_SCALE, Math.min(MAX_SCALE, c.scale * factor));
      const ratio = nextScale / c.scale;
      return {
        scale: nextScale,
        tx: px - (px - c.tx) * ratio,
        ty: py - (py - c.ty) * ratio,
      };
    });
  }, []);

  const fitView = useCallback(
    (targetCards?: GraphCardView[]) => {
      const list = targetCards ?? cards;
      const el = viewportRef.current;
      const vw = el?.clientWidth || vpSize.w;
      const vh = el?.clientHeight || vpSize.h;
      if (list.length === 0 && draftsRef.current.length === 0) {
        setCam({ tx: vw / 2 - CARD_W / 2, ty: 100, scale: 1 });
        return;
      }
      const fallbackLayout = targetCards ? computeAutoLayout(targetCards, edges) : autoLayoutMap;
      let minX = Infinity;
      let minY = Infinity;
      let maxX = -Infinity;
      let maxY = -Infinity;
      for (const c of list) {
        const p =
          localPos[c.card_id] ??
          (c.layout?.pinned
            ? { x: c.layout.x, y: c.layout.y }
            : (fallbackLayout.get(c.card_id) ?? { x: c.layout?.x ?? 0, y: c.layout?.y ?? 0 }));
        const h = cardHeightsRef.current.get(c.card_id) ?? estCardHeight(c);
        minX = Math.min(minX, p.x);
        minY = Math.min(minY, p.y);
        maxX = Math.max(maxX, p.x + CARD_W);
        maxY = Math.max(maxY, p.y + h);
      }
      for (const d of draftsRef.current) {
        const w = cardWidth(d.kind);
        const h = cardHeightsRef.current.get(d.id) ?? estDraftHeight(d);
        minX = Math.min(minX, d.x);
        minY = Math.min(minY, d.y);
        maxX = Math.max(maxX, d.x + w);
        maxY = Math.max(maxY, d.y + h);
      }
      const pad = 88;
      const bw = Math.max(CARD_W, maxX - minX);
      const bh = Math.max(180, maxY - minY);
      const s = Math.max(MIN_SCALE, Math.min(1.0, Math.min((vw - pad * 2) / bw, (vh - pad * 2) / bh)));
      const tx = (vw - bw * s) / 2 - minX * s;
      const ty = (vh - bh * s) / 2 - minY * s;
      setCam({ tx, ty, scale: Number(s.toFixed(3)) });
    },
    [cards, edges, autoLayoutMap, localPos, vpSize.h, vpSize.w]
  );

  // Initial auto-fit only when user has no persisted camera
  useEffect(() => {
    if (!graph || didInitialFitRef.current) return;
    didInitialFitRef.current = true;
    fitView(graph.cards);
  }, [graph, fitView]);

  const flyToPosition = useCallback(
    (x: number, y: number, w = CARD_W, h = 160, highlightId?: string) => {
      const el = viewportRef.current;
      const vw = el?.clientWidth || vpSize.w;
      const vh = el?.clientHeight || vpSize.h;
      const nextScale = Math.max(0.85, Math.min(1.15, camRef.current.scale < 0.65 ? 0.92 : camRef.current.scale));
      setCam({
        scale: nextScale,
        tx: vw / 2 - (x + w / 2) * nextScale,
        ty: vh / 2 - (y + h / 2) * nextScale,
      });
      if (highlightId) {
        setFlashCardId(highlightId);
        setTimeout(() => setFlashCardId((cur) => (cur === highlightId ? null : cur)), 1400);
      }
    },
    [vpSize.h, vpSize.w]
  );

  const flyToCard = useCallback(
    (cardId: string) => {
      const c = cardById.get(cardId);
      if (c) {
        const p = getServerPos(c);
        flyToPosition(p.x, p.y, CARD_W, getHeight(c.card_id, estCardHeight(c)), c.card_id);
        return;
      }
      const d = draftsRef.current.find((x) => x.id === cardId);
      if (d) {
        flyToPosition(d.x, d.y, cardWidth(d.kind), getHeight(d.id, estDraftHeight(d)), d.id);
      }
    },
    [cardById, getServerPos, getHeight, flyToPosition]
  );

  const focusActiveBranch = useCallback(() => {
    if (!activeBranch) {
      fitView();
      return;
    }
    const ptr = graphBranches.find((b) => b.id === activeBranch.id);
    const headCardId =
      ptr?.head_card_id || (activeBranch.head_commit_id ? cardByCommitId.get(activeBranch.head_commit_id)?.card_id : null);
    if (headCardId) flyToCard(headCardId);
    else fitView();
  }, [activeBranch, graphBranches, cardByCommitId, flyToCard, fitView]);

  const persistLayout = useCallback(
    async (entries: Array<{ commit_id: string; x: number; y: number }>, silent = true) => {
      if (entries.length === 0) return;
      try {
        await apiFetch("/graph/layout", {
          method: "PATCH",
          body: { layouts: entries },
        });
        if (!silent) onToast(t("Layout updated"), "ok");
      } catch (e) {
        onToast(errorMessage(e), "danger");
      }
    },
    [onToast, t]
  );

  const handleAutoLayout = useCallback(async () => {
    if (!graph || graph.cards.length === 0) return;
    const posMap = computeAutoLayout(graph.cards, graph.edges);
    const nextLocal: Record<string, { x: number; y: number }> = {};
    const payload: Array<{ commit_id: string; x: number; y: number }> = [];
    for (const [cid, pos] of posMap.entries()) {
      const card = cardById.get(cid);
      nextLocal[cid] = pos;
      payload.push({ commit_id: card?.root_commit_id || cid, x: pos.x, y: pos.y });
    }
    setLocalPos(nextLocal);
    await persistLayout(payload, false);
    const updatedCards = graph.cards.map((c) => {
      const p = posMap.get(c.card_id);
      return p ? { ...c, layout: { ...c.layout, x: p.x, y: p.y, pinned: true } } : c;
    });
    setGraph({ ...graph, cards: updatedCards });
    fitView(updatedCards);
  }, [graph, cardById, persistLayout, fitView]);

  const handleGc = useCallback(async () => {
    try {
      const res = await apiFetch<{ removed_commits: number }>("/graph/gc", { method: "POST" });
      onToast(
        res.removed_commits > 0
          ? `${t("Cleaned orphan commits")}: ${res.removed_commits}`
          : t("No unreachable orphan commits to clean"),
        "ok"
      );
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  }, [onRefreshGraph, onToast, t]);

  // Focus textarea/input helper using preventScroll: true (prevents viewport shift!)
  const focusCardField = useCallback((cardId: string, selector: string) => {
    requestAnimationFrame(() => {
      const el = viewportRef.current?.querySelector<HTMLElement>(
        `[data-card-id="${CSS.escape(cardId)}"] ${selector}`
      );
      el?.focus({ preventScroll: true });
    });
  }, []);

  // Spawn Draft QA immediately (zero modal!)
  const spawnDraftTurn = useCallback(
    (parentIds: string[], worldPos: { x: number; y: number }, initialPrompt = "", runMode: "continue" | "new" | null = null) => {
      const pos = findFreePos(worldPos.x, worldPos.y);
      const id = nextDraftId();
      const firstLine = initialPrompt.trim().split("\n")[0] || "";
      const next: LocalDraftNode = {
        id,
        kind: "draft_turn",
        x: pos.x,
        y: pos.y,
        parentIds: [...parentIds],
        title: firstLine ? (firstLine.length > 18 ? `${firstLine.slice(0, 18)}…` : firstLine) : t("Draft QA"),
        text: initialPrompt,
        runMode,
        createdAt: Date.now(),
      };
      setDrafts((prev) => [...prev, next]);
      focusCardField(id, '[data-field="prompt"]');
      return id;
    },
    [findFreePos, focusCardField, t]
  );

  // Trigger checkpoint compaction on branch owning commitId
  const compactCommitTarget = useCallback(
    async (commitId: string, x?: number, y?: number) => {
      const ownerBranch =
        branchByHeadCommit.get(commitId) ||
        (activeBranch?.head_commit_id === commitId ? activeBranch : null);
      if (!ownerBranch) {
        onToast(t("Connect a branch tip commit to create a checkpoint"), "danger");
        return false;
      }
      try {
        await apiFetch(`/branches/${encodeURIComponent(ownerBranch.id)}/compact`, {
          method: "POST",
          body: { keep_recent_turns: 1, x, y },
        });
        onToast(t("Checkpoint created (revert it anytime to restore history)"), "ok");
        onRefreshGraph();
        return true;
      } catch (e) {
        onToast(errorMessage(e), "danger");
        return false;
      }
    },
    [branchByHeadCommit, activeBranch, onRefreshGraph, onToast, t]
  );

  // Spawn from left draggable node rail
  const spawnPaletteNode = useCallback(
    (kind: PaletteKind, worldPos: { x: number; y: number }, dropTargetCardId: string | null) => {
      const targetServerCard = dropTargetCardId ? cardById.get(dropTargetCardId) : undefined;
      if (kind === "draft_turn") {
        const parents = targetServerCard ? [targetServerCard.head_commit_id] : [];
        spawnDraftTurn(parents, worldPos);
        return;
      }
      if (kind === "draft_checkpoint") {
        if (targetServerCard) {
          void compactCommitTarget(targetServerCard.head_commit_id, Math.round(worldPos.x), Math.round(worldPos.y));
          return;
        }
        const pos = findFreePos(worldPos.x, worldPos.y);
        const id = nextDraftId();
        setDrafts((prev) => [
          ...prev,
          {
            id,
            kind: "draft_checkpoint",
            x: pos.x,
            y: pos.y,
            parentIds: [],
            title: t("Unbound checkpoint"),
            text: "",
            createdAt: Date.now(),
          },
        ]);
        onToast(t("Wire a branch tip into the checkpoint card to compact"), "default");
        return;
      }

      // Detached resource block -> inline editable right on canvas!
      const pos = findFreePos(worldPos.x, worldPos.y);
      const id = nextDraftId();
      const defaultTitle =
        kind === "system_block"
          ? t("New system block")
          : kind === "content_block"
            ? t("New content block")
            : t("New event source");
      setDrafts((prev) => [
        ...prev,
        {
          id,
          kind,
          x: pos.x,
          y: pos.y,
          parentIds: [],
          title: defaultTitle,
          text: "",
          source: kind === "event_source" ? "custom-event" : undefined,
          createdAt: Date.now(),
        },
      ]);
      focusCardField(id, '[data-field="title"]');
    },
    [cardById, spawnDraftTurn, compactCommitTarget, findFreePos, focusCardField, onToast, t]
  );

  // Resolve whether a Draft QA can continue an existing branch vs start a new parallel branch
  const resolveDraftRunTarget = useCallback(
    (d: LocalDraftNode): { canContinue: boolean; branch: GraphBranchPointer | null; effectiveMode: "continue" | "new" } => {
      const p1 = d.parentIds[0];
      if (!p1) return { canContinue: false, branch: null, effectiveMode: "new" };
      const br = branchByHeadCommit.get(p1) || null;
      const canContinue = Boolean(br && (br.status === "idle" || br.status === "paused"));
      const effectiveMode: "continue" | "new" =
        canContinue && d.runMode !== "new" ? "continue" : "new";
      return { canContinue, branch: br, effectiveMode };
    },
    [branchByHeadCommit]
  );

  // Execute a Draft QA card -> real backend Turn!
  const handleRunDraftTurn = useCallback(
    async (draftId: string) => {
      const d = draftsRef.current.find((x) => x.id === draftId && x.kind === "draft_turn");
      if (!d || runningDraftIds[draftId]) return;
      const promptText = d.text.trim();
      if (!promptText) {
        onToast(t("Enter a prompt before running"), "danger");
        focusCardField(draftId, '[data-field="prompt"]');
        return;
      }
      setRunningDraftIds((prev) => ({ ...prev, [draftId]: true }));
      try {
        const rt = resolveDraftRunTarget(d);
        let targetBranchId: string;
        const firstLine = promptText.split("\n")[0];
        const shortTitle = firstLine.length > 28 ? `${firstLine.slice(0, 28)}…` : firstLine;

        if (rt.canContinue && rt.effectiveMode === "continue" && rt.branch) {
          targetBranchId = rt.branch.id;
        } else {
          const created = await onCreateBranch({
            title: shortTitle,
            select: false,
          });
          if (!created) return;
          targetBranchId = created.id;
        }

        await apiFetch(`/branches/${encodeURIComponent(targetBranchId)}/turns`, {
          method: "POST",
          headers: { "Idempotency-Key": makeIdempotencyKey() },
          body: {
            content: [{ type: "text", text: promptText }],
            parent_ids: d.parentIds,
            layout: { x: Math.round(d.x), y: Math.round(d.y) },
            auto_run: true,
            ...(runNode ? { node: runNode } : {}),
          },
        });

        setDrafts((prev) => prev.filter((x) => x.id !== draftId));
        onSelectBranch(targetBranchId);
        onRefreshGraph();
        onToast(
          rt.canContinue && rt.effectiveMode === "continue"
            ? t("Running on branch")
            : t("Started new parallel branch"),
          "ok"
        );
      } catch (e) {
        onToast(errorMessage(e), "danger");
      } finally {
        setRunningDraftIds((prev) => {
          const next = { ...prev };
          delete next[draftId];
          return next;
        });
      }
    },
    [runningDraftIds, resolveDraftRunTarget, onCreateBranch, runNode, onSelectBranch, onRefreshGraph, onToast, focusCardField, t]
  );

  // Save a newly dropped local resource block -> POST /commits (detached!)
  const handleSaveNewResourceDraft = useCallback(
    async (draftId: string) => {
      const d = draftsRef.current.find((x) => x.id === draftId && isResourceKind(x.kind));
      if (!d || busyActionId === draftId) return;
      const title = d.title.trim() || t("Untitled block");
      const text = d.text.trim();
      const source = (d.source || "custom-event").trim() || "custom-event";
      if (!text && d.kind !== "event_source") {
        onToast(t("Block content cannot be empty"), "danger");
        return;
      }
      const payload =
        d.kind === "system_block"
          ? { title, text }
          : d.kind === "content_block"
            ? { title, content: [{ type: "text", text }] }
            : { title, source, text };

      setBusyActionId(draftId);
      try {
        await apiFetch("/commits", {
          method: "POST",
          body: {
            kind: d.kind,
            parent_ids: [],
            payload,
            send_to_llm: d.kind !== "event_source",
            x: Math.round(d.x),
            y: Math.round(d.y),
          },
        });
        setDrafts((prev) => prev.filter((x) => x.id !== draftId));
        onRefreshGraph();
        onToast(t("Standalone block created"), "ok");
      } catch (e) {
        onToast(errorMessage(e), "danger");
      } finally {
        setBusyActionId(null);
      }
    },
    [busyActionId, onRefreshGraph, onToast, t]
  );

  // Save inline edit on an existing server resource block
  const handleSaveServerBlockEdit = useCallback(
    async (card: GraphCardView) => {
      const edit = editingBlocks[card.card_id];
      if (!edit || edit.saving) return;
      const title = edit.title.trim() || t("Untitled block");
      const text = edit.text.trim();
      const source = edit.source.trim() || "custom-event";
      if (!text && card.kind !== "event_source") {
        onToast(t("Block content cannot be empty"), "danger");
        return;
      }
      const payload =
        card.kind === "system_block"
          ? { title, text }
          : card.kind === "content_block"
            ? { title, content: [{ type: "text", text }] }
            : { title, source, text };

      setEditingBlocks((prev) => ({ ...prev, [card.card_id]: { ...edit, saving: true } }));
      try {
        if (!card.attached) {
          await apiFetch(`/commits/${encodeURIComponent(card.root_commit_id)}`, {
            method: "PATCH",
            body: { payload },
          });
          onToast(t("Block updated"), "ok");
        } else {
          if (!activeBranch) {
            onToast(t("Select an active branch to replace an attached block"), "danger");
            setEditingBlocks((prev) => ({ ...prev, [card.card_id]: { ...edit, saving: false } }));
            return;
          }
          await apiFetch(`/branches/${encodeURIComponent(activeBranch.id)}/replace-commit`, {
            method: "POST",
            body: {
              target_commit_id: card.root_commit_id,
              payload,
              reason: t("Updated block version"),
            },
          });
          onToast(t("Appended revert + new block on active branch"), "ok");
        }
        setEditingBlocks((prev) => {
          const next = { ...prev };
          delete next[card.card_id];
          return next;
        });
        onRefreshGraph();
      } catch (e) {
        onToast(errorMessage(e), "danger");
        setEditingBlocks((prev) =>
          prev[card.card_id] ? { ...prev, [card.card_id]: { ...prev[card.card_id], saving: false } } : prev
        );
      }
    },
    [editingBlocks, activeBranch, onRefreshGraph, onToast, t]
  );

  // Delete a detached server resource block
  const handleDeleteDetachedCommit = useCallback(
    async (card: GraphCardView) => {
      try {
        await apiFetch(`/commits/${encodeURIComponent(card.root_commit_id)}`, { method: "DELETE" });
        setDrafts((prev) =>
          prev.map((d) => ({
            ...d,
            parentIds: d.parentIds.filter((pid) => pid !== card.root_commit_id && pid !== card.head_commit_id),
          }))
        );
        setEditingBlocks((prev) => {
          const next = { ...prev };
          delete next[card.card_id];
          return next;
        });
        onRefreshGraph();
        onToast(t("Standalone block deleted"), "ok");
      } catch (e) {
        onToast(errorMessage(e), "danger");
      }
    },
    [onRefreshGraph, onToast, t]
  );

  // Revert (or undo-revert) a commit on the active branch
  const handleRevertCard = useCallback(
    async (card: GraphCardView) => {
      if (!activeBranch) {
        onToast(t("Select an active branch first"), "danger");
        return;
      }
      try {
        const targetIds = card.kind === "turn" ? card.commit_ids : [card.head_commit_id];
        await apiFetch(`/branches/${encodeURIComponent(activeBranch.id)}/revert`, {
          method: "POST",
          body: {
            target_commit_ids: targetIds.length ? targetIds : [card.head_commit_id],
            title:
              card.kind === "revert"
                ? `${t("Restore")} ${card.title || card.card_id}`
                : `${t("Revert")} ${card.title || card.user_preview?.slice(0, 18) || card.card_id}`,
            reason: card.kind === "revert" ? t("Undo revert") : t("Reverted from canvas"),
          },
        });
        onRefreshGraph();
        onToast(card.kind === "revert" ? t("Reverted commit restored") : t("Appended revert commit"), "ok");
      } catch (e) {
        onToast(errorMessage(e), "danger");
      }
    },
    [activeBranch, onRefreshGraph, onToast, t]
  );

  // Alt+drag duplicate node!
  const duplicateNodeAt = useCallback(
    (origId: string, isDraft: boolean, pos: { x: number; y: number }): { id: string; isDraft: boolean } | null => {
      if (isDraft) {
        const orig = draftsRef.current.find((d) => d.id === origId);
        if (!orig) return null;
        const newId = nextDraftId();
        const copy: LocalDraftNode = {
          ...orig,
          id: newId,
          x: pos.x,
          y: pos.y,
          parentIds: [...orig.parentIds],
          createdAt: Date.now(),
        };
        setDrafts((prev) => [...prev, copy]);
        onToast(t("Duplicated draft node"), "ok");
        return { id: newId, isDraft: true };
      }

      const orig = cardById.get(origId);
      if (!orig) return null;
      if (orig.kind === "turn") {
        // Clone immutable turn into editable Draft QA with identical parent wires & prompt!
        const parents = incomingParentCommitIds.get(orig.card_id) || [];
        const newId = nextDraftId();
        const copy: LocalDraftNode = {
          id: newId,
          kind: "draft_turn",
          x: pos.x,
          y: pos.y,
          parentIds: [...parents],
          title: orig.title || t("Draft QA"),
          text: orig.user_preview || "",
          runMode: "new",
          createdAt: Date.now(),
        };
        setDrafts((prev) => [...prev, copy]);
        onToast(t("Duplicated as editable QA draft (same parents)"), "ok");
        return { id: newId, isDraft: true };
      }

      if (isResourceKind(orig.kind)) {
        // Clone resource block into a fresh detached local resource card (saved immediately to DB!)
        const fields = extractBlockFields(orig);
        const newId = nextDraftId();
        const copy: LocalDraftNode = {
          id: newId,
          kind: orig.kind as PaletteKind,
          x: pos.x,
          y: pos.y,
          parentIds: [],
          title: fields.title || t("Untitled block"),
          text: fields.text,
          source: orig.kind === "event_source" ? fields.source : undefined,
          createdAt: Date.now(),
        };
        setDrafts((prev) => [...prev, copy]);
        onToast(t("Duplicated detached block (click Save to persist)"), "ok");
        return { id: newId, isDraft: true };
      }

      // Checkpoint/revert -> duplicate as unbound checkpoint draft
      const newId = nextDraftId();
      setDrafts((prev) => [
        ...prev,
        {
          id: newId,
          kind: "draft_checkpoint",
          x: pos.x,
          y: pos.y,
          parentIds: [],
          title: t("Unbound checkpoint"),
          text: "",
          createdAt: Date.now(),
        },
      ]);
      return { id: newId, isDraft: true };
    },
    [cardById, incomingParentCommitIds, onToast, t]
  );

  // Global keyboard shortcuts (Space pan, Alt copy cursor, f / 0 / + / - / Esc)
  useEffect(() => {
    const isTyping = (target: EventTarget | null) => {
      const el = target as HTMLElement | null;
      return Boolean(el && (el.tagName === "INPUT" || el.tagName === "TEXTAREA" || el.isContentEditable));
    };
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Alt") setAltHeld(true);
      if (e.code === "Space" && !isTyping(e.target) && !e.repeat) {
        e.preventDefault();
        setSpaceHeld(true);
      }
      if (isTyping(e.target) || e.metaKey || e.ctrlKey || e.altKey) return;
      if (e.key === "f" || e.key === "F") {
        e.preventDefault();
        fitView();
      } else if (e.key === "0") {
        e.preventDefault();
        setCam((c) => ({ ...c, scale: 1 }));
      } else if (e.key === "+" || e.key === "=") {
        e.preventDefault();
        zoomAround(1.18);
      } else if (e.key === "-") {
        e.preventDefault();
        zoomAround(1 / 1.18);
      } else if (e.key === "Escape") {
        setSelectedEdge(null);
      }
    };
    const onKeyUp = (e: KeyboardEvent) => {
      if (e.key === "Alt") setAltHeld(false);
      if (e.code === "Space") setSpaceHeld(false);
    };
    const onBlur = () => {
      setAltHeld(false);
      setSpaceHeld(false);
    };
    window.addEventListener("keydown", onKeyDown);
    window.addEventListener("keyup", onKeyUp);
    window.addEventListener("blur", onBlur);
    return () => {
      window.removeEventListener("keydown", onKeyDown);
      window.removeEventListener("keyup", onKeyUp);
      window.removeEventListener("blur", onBlur);
    };
  }, [fitView, zoomAround]);

  // macOS trackpad ergonomics: 2-finger scroll pans; 2-finger pinch (ctrlKey) or Cmd+wheel zooms!
  const onViewportWheel = (e: WheelEvent) => {
    const target = e.target as HTMLElement | null;
    if (target?.closest("textarea") && !e.ctrlKey && !e.metaKey) {
      const ta = target.closest("textarea") as HTMLTextAreaElement;
      if (ta.scrollHeight > ta.clientHeight) return;
    }
    e.preventDefault();
    if (e.ctrlKey || e.metaKey) {
      const factor = Math.exp(-e.deltaY * (e.ctrlKey ? 0.01 : 0.003));
      zoomAround(factor, e.clientX, e.clientY);
    } else {
      setCam((c) => ({ ...c, tx: c.tx - e.deltaX, ty: c.ty - e.deltaY }));
    }
  };

  // Hit-test target card under world coordinate during wire/palette drag
  const hitTestCard = useCallback(
    (wx: number, wy: number, excludeId?: string): { id: string; isDraft: boolean } | null => {
      for (const d of draftsRef.current) {
        if (d.id === excludeId) continue;
        const w = cardWidth(d.kind);
        const h = getHeight(d.id, estDraftHeight(d));
        if (wx >= d.x - 16 && wx <= d.x + w + 16 && wy >= d.y - 16 && wy <= d.y + h + 16) {
          return { id: d.id, isDraft: true };
        }
      }
      for (const c of cards) {
        if (c.card_id === excludeId) continue;
        const p = getServerPos(c);
        const h = getHeight(c.card_id, estCardHeight(c));
        if (wx >= p.x - 16 && wx <= p.x + CARD_W + 16 && wy >= p.y - 16 && wy <= p.y + h + 16) {
          return { id: c.card_id, isDraft: false };
        }
      }
      return null;
    },
    [cards, getServerPos, getHeight]
  );

  const onViewportPointerDown = (e: PointerEvent) => {
    if (e.button !== 0 && e.button !== 1) return;
    const target = e.target as HTMLElement | null;
    if (!spaceHeldRef.current && target?.closest(".canvas-card, .node-dock, .canvas-controls, .canvas-edge-bar")) {
      return;
    }
    setSelectedEdge(null);
    panRef.current = {
      pointerId: e.pointerId,
      startX: e.clientX,
      startY: e.clientY,
      tx: camRef.current.tx,
      ty: camRef.current.ty,
    };
    setPanning(true);
    viewportRef.current?.setPointerCapture(e.pointerId);
  };

  const onViewportPointerMove = (e: PointerEvent) => {
    if (panRef.current && panRef.current.pointerId === e.pointerId) {
      const dx = e.clientX - panRef.current.startX;
      const dy = e.clientY - panRef.current.startY;
      setCam((c) => ({ ...c, tx: panRef.current!.tx + dx, ty: panRef.current!.ty + dy }));
      return;
    }

    if (cardDragRef.current && cardDragRef.current.pointerId === e.pointerId) {
      const drag = cardDragRef.current;
      const dx = (e.clientX - drag.startClientX) / camRef.current.scale;
      const dy = (e.clientY - drag.startClientY) / camRef.current.scale;
      if (!drag.moved && Math.hypot(dx, dy) > 3) {
        drag.moved = true;
        if (drag.altClonePending) {
          drag.altClonePending = false;
          const dup = duplicateNodeAt(drag.id, drag.isDraft, { x: drag.origX, y: drag.origY });
          if (dup) {
            drag.id = dup.id;
            drag.isDraft = dup.isDraft;
          }
        }
        setDraggingId(drag.id);
      }
      if (drag.moved) {
        const nx = Math.round(drag.origX + dx);
        const ny = Math.round(drag.origY + dy);
        if (drag.isDraft) {
          setDrafts((prev) => prev.map((d) => (d.id === drag.id ? { ...d, x: nx, y: ny } : d)));
        } else {
          setLocalPos((prev) => ({ ...prev, [drag.id]: { x: nx, y: ny } }));
        }
      }
      return;
    }

    if (wireDragRef.current) {
      const world = screenToWorld(e.clientX, e.clientY);
      const hit = hitTestCard(world.x, world.y, wireDragRef.current.fromCardId);
      let dropState: WireDragState["dropState"] = "none";
      let targetId: string | null = null;
      if (hit) {
        targetId = hit.id;
        if (hit.isDraft) {
          const d = draftsRef.current.find((x) => x.id === hit.id);
          dropState = d && (d.kind === "draft_turn" || d.kind === "draft_checkpoint") ? "valid" : "invalid";
        } else {
          const c = cardById.get(hit.id);
          dropState = c && isResourceKind(c.kind) && !c.attached ? "warn" : "invalid";
        }
      }
      setWireDrag((prev) => (prev ? { ...prev, curX: world.x, curY: world.y, targetId, dropState } : null));
      return;
    }

    if (paletteDragRef.current && paletteDragRef.current.pointerId === e.pointerId) {
      const pd = paletteDragRef.current;
      const moved = pd.moved || Math.hypot(e.clientX - pd.startX, e.clientY - pd.startY) > 6;
      const world = screenToWorld(e.clientX, e.clientY);
      const hit = moved ? hitTestCard(world.x, world.y) : null;
      const targetCardId = hit && !hit.isDraft ? hit.id : null;
      setPaletteDrag({ ...pd, clientX: e.clientX, clientY: e.clientY, moved, targetCardId });
    }
  };

  const onViewportPointerUp = async (e: PointerEvent) => {
    if (viewportRef.current?.hasPointerCapture(e.pointerId)) {
      viewportRef.current.releasePointerCapture(e.pointerId);
    }

    if (panRef.current && panRef.current.pointerId === e.pointerId) {
      panRef.current = null;
      setPanning(false);
      return;
    }

    if (cardDragRef.current && cardDragRef.current.pointerId === e.pointerId) {
      const drag = cardDragRef.current;
      cardDragRef.current = null;
      setDraggingId(null);
      if (drag.moved) {
        suppressClickRef.current = true;
        setTimeout(() => {
          suppressClickRef.current = false;
        }, 80);
        if (!drag.isDraft) {
          const dx = (e.clientX - drag.startClientX) / camRef.current.scale;
          const dy = (e.clientY - drag.startClientY) / camRef.current.scale;
          const nx = Math.round(drag.origX + dx);
          const ny = Math.round(drag.origY + dy);
          const card = cardById.get(drag.id);
          if (card) {
            void persistLayout([{ commit_id: card.root_commit_id, x: nx, y: ny }], true);
          }
        }
      }
      return;
    }

    if (wireDragRef.current) {
      const wd = wireDragRef.current;
      setWireDrag(null);

      if (!wd.targetId) {
        // Released on blank canvas -> immediately spawn editable Draft QA (ZERO modal!)
        const dropW = DRAFT_CARD_W;
        spawnDraftTurn([wd.fromCommitId], { x: wd.curX - dropW / 2, y: wd.curY - 12 });
        return;
      }

      const targetDraft = draftsRef.current.find((d) => d.id === wd.targetId);
      if (targetDraft) {
        if (targetDraft.kind === "draft_turn") {
          if (targetDraft.parentIds.includes(wd.fromCommitId)) {
            onToast(t("Already connected to this QA draft"), "default");
            return;
          }
          setDrafts((prev) =>
            prev.map((d) =>
              d.id === targetDraft.id ? { ...d, parentIds: [...d.parentIds, wd.fromCommitId] } : d
            )
          );
          onToast(t("Connected parent to QA draft"), "ok");
          return;
        }
        if (targetDraft.kind === "draft_checkpoint") {
          const ok = await compactCommitTarget(wd.fromCommitId, Math.round(targetDraft.x), Math.round(targetDraft.y));
          if (ok) setDrafts((prev) => prev.filter((d) => d.id !== targetDraft.id));
          return;
        }
        onToast(t("Wire into a QA draft card instead"), "danger");
        return;
      }

      const targetServer = cardById.get(wd.targetId);
      if (targetServer && isResourceKind(targetServer.kind) && !targetServer.attached) {
        try {
          await apiFetch("/commits/edges", {
            method: "PUT",
            body: { parent_id: wd.fromCommitId, child_id: targetServer.root_commit_id },
          });
          onRefreshGraph();
          onToast(t("Attached block to branch"), "ok");
        } catch (err2) {
          onToast(errorMessage(err2), "danger");
        }
        return;
      }

      onToast(t("Immutable commit cannot gain new parents; drag to blank space or a QA draft"), "danger");
      return;
    }

    if (paletteDragRef.current && paletteDragRef.current.pointerId === e.pointerId) {
      const pd = paletteDragRef.current;
      setPaletteDrag(null);
      const rect = viewportRef.current?.getBoundingClientRect();
      const insideVp =
        rect && e.clientX >= rect.left && e.clientX <= rect.right && e.clientY >= rect.top && e.clientY <= rect.bottom;
      if (pd.moved) {
        if (insideVp) {
          const world = screenToWorld(e.clientX, e.clientY);
          const w = cardWidth(pd.kind);
          spawnPaletteNode(pd.kind, { x: world.x - w / 2, y: world.y - 24 }, pd.targetCardId);
        }
      } else if (rect) {
        // Quick click on left rail chip places node near center of viewport
        const world = screenToWorld(rect.left + rect.width / 2, rect.top + rect.height / 2);
        const w = cardWidth(pd.kind);
        spawnPaletteNode(pd.kind, { x: world.x - w / 2, y: world.y - 80 }, null);
      }
    }
  };

  // Start dragging an existing card or local draft
  const startCardDrag = (e: PointerEvent, id: string, isDraft: boolean, pos: { x: number; y: number }) => {
    if (e.button !== 0 || spaceHeldRef.current) return;
    const target = e.target as HTMLElement | null;
    if (target?.closest("button, input, textarea, .canvas-port, .head-ribbon")) return;
    const onHandle = Boolean(target?.closest("[data-drag-handle]"));
    const onAltBody = e.altKey && Boolean(target?.closest(".canvas-card-body:not(.is-interactive)"));
    if (!onHandle && !onAltBody) return;
    e.stopPropagation();
    cardDragRef.current = {
      pointerId: e.pointerId,
      id,
      isDraft,
      startClientX: e.clientX,
      startClientY: e.clientY,
      origX: pos.x,
      origY: pos.y,
      moved: false,
      altClonePending: Boolean(e.altKey),
    };
    viewportRef.current?.setPointerCapture(e.pointerId);
  };

  // Start wiring from bottom + port
  const startWireDrag = (e: PointerEvent, card: GraphCardView) => {
    if (e.button !== 0) return;
    e.stopPropagation();
    const pos = getServerPos(card);
    const h = getHeight(card.card_id, estCardHeight(card));
    setWireDrag({
      fromCardId: card.card_id,
      fromCommitId: card.head_commit_id,
      startX: pos.x + CARD_W / 2,
      startY: pos.y + h,
      curX: pos.x + CARD_W / 2,
      curY: pos.y + h + 28,
      targetId: null,
      dropState: "none",
    });
    viewportRef.current?.setPointerCapture(e.pointerId);
  };

  // Start dragging a node from the left vertical rail
  const startPaletteDrag = (e: PointerEvent, kind: PaletteKind) => {
    if (e.button !== 0) return;
    e.stopPropagation();
    setPaletteDrag({
      kind,
      pointerId: e.pointerId,
      startX: e.clientX,
      startY: e.clientY,
      clientX: e.clientX,
      clientY: e.clientY,
      moved: false,
      targetCardId: null,
    });
    viewportRef.current?.setPointerCapture(e.pointerId);
  };

  // Measure rendered card DOM height
  const measureCardRef = useCallback(
    (id: string) => (el: HTMLDivElement | null) => {
      if (!el) return;
      const h = Math.round(el.offsetHeight);
      if (h > 0 && cardHeightsRef.current.get(id) !== h) {
        cardHeightsRef.current.set(id, h);
        if (!measureRafRef.current) {
          measureRafRef.current = requestAnimationFrame(() => {
            measureRafRef.current = 0;
            bumpMeasure((n) => n + 1);
          });
        }
      }
    },
    []
  );

  // Virtual viewport culling + low-zoom LOD
  const isLod = cam.scale < LOD_ZOOM;
  const visBounds = useMemo(() => {
    const minX = (-cam.tx - CULL_MARGIN) / cam.scale;
    const minY = (-cam.ty - CULL_MARGIN) / cam.scale;
    const maxX = (vpSize.w - cam.tx + CULL_MARGIN) / cam.scale;
    const maxY = (vpSize.h - cam.ty + CULL_MARGIN) / cam.scale;
    return { minX, minY, maxX, maxY };
  }, [cam.tx, cam.ty, cam.scale, vpSize.w, vpSize.h]);

  const visibleServerCards = useMemo(() => {
    const out: GraphCardView[] = [];
    for (const c of cards) {
      if (draggingId === c.card_id || editingBlocks[c.card_id]) {
        out.push(c);
        continue;
      }
      const p = getServerPos(c);
      const h = getHeight(c.card_id, estCardHeight(c));
      if (p.x + CARD_W >= visBounds.minX && p.x <= visBounds.maxX && p.y + h >= visBounds.minY && p.y <= visBounds.maxY) {
        out.push(c);
      }
    }
    return out;
  }, [cards, draggingId, editingBlocks, getServerPos, getHeight, visBounds]);

  const visibleDrafts = useMemo(() => {
    return drafts.filter((d) => {
      if (draggingId === d.id) return true;
      const w = cardWidth(d.kind);
      const h = getHeight(d.id, estDraftHeight(d));
      return d.x + w >= visBounds.minX && d.x <= visBounds.maxX && d.y + h >= visBounds.minY && d.y <= visBounds.maxY;
    });
  }, [drafts, draggingId, getHeight, visBounds]);

  const visibleServerIdSet = useMemo(() => new Set(visibleServerCards.map((c) => c.card_id)), [visibleServerCards]);
  const visibleDraftIdSet = useMemo(() => new Set(visibleDrafts.map((d) => d.id)), [visibleDrafts]);

  const visibleServerEdges = useMemo(
    () => edges.filter((e) => visibleServerIdSet.has(e.from_card_id) || visibleServerIdSet.has(e.to_card_id)),
    [edges, visibleServerIdSet]
  );

  const visibleDraftEdges = useMemo(() => {
    const list: Array<{ draft: LocalDraftNode; parentCard: GraphCardView; parentCommitId: string; ord: number }> = [];
    for (const d of drafts) {
      if (d.kind !== "draft_turn" || d.parentIds.length === 0) continue;
      d.parentIds.forEach((pid, ord) => {
        const pc = cardByCommitId.get(pid);
        if (!pc) return;
        if (visibleDraftIdSet.has(d.id) || visibleServerIdSet.has(pc.card_id)) {
          list.push({ draft: d, parentCard: pc, parentCommitId: pid, ord });
        }
      });
    }
    return list;
  }, [drafts, cardByCommitId, visibleDraftIdSet, visibleServerIdSet]);

  // Disconnect selected edge
  const handleDisconnectSelectedEdge = useCallback(async () => {
    if (!selectedEdge) return;
    if (selectedEdge.kind === "draft") {
      setDrafts((prev) =>
        prev.map((d) =>
          d.id === selectedEdge.draftId
            ? { ...d, parentIds: d.parentIds.filter((p) => p !== selectedEdge.parentCommitId) }
            : d
        )
      );
      setSelectedEdge(null);
      onToast(t("Disconnected wire"), "ok");
      return;
    }
    try {
      await apiFetch("/commits/edges", {
        method: "DELETE",
        body: {
          parent_id: selectedEdge.edge.parent_commit_id,
          child_id: selectedEdge.edge.child_commit_id,
        },
      });
      setSelectedEdge(null);
      onRefreshGraph();
      onToast(t("Disconnected edge"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  }, [selectedEdge, onRefreshGraph, onToast, t]);

  const handleSearchSelect = useCallback(
    (res: GraphSearchResult | { type: "draft"; id: string }) => {
      if (res.type === "draft") {
        flyToCard(res.id);
        return;
      }
      if (res.type === "branch") {
        onSelectBranch(res.id);
        const targetCard = res.commit_id ? cardByCommitId.get(res.commit_id) : undefined;
        if (targetCard) flyToCard(targetCard.card_id);
        return;
      }
      const targetCard =
        (res.card_id ? cardById.get(res.card_id) : undefined) ||
        (res.commit_id ? cardByCommitId.get(res.commit_id) : undefined);
      if (targetCard) flyToCard(targetCard.card_id);
    },
    [onSelectBranch, cardByCommitId, cardById, flyToCard]
  );

  const gridSize = Math.max(12, Math.round(24 * cam.scale));
  const bgPos = `${Math.round(cam.tx)}px ${Math.round(cam.ty)}px`;
  const totalCount = cards.length + drafts.length;
  const visibleCount = visibleServerCards.length + visibleDrafts.length;

  const paletteItems: Array<{ kind: PaletteKind; label: string; tip: string }> = [
    { kind: "draft_turn", label: t("QA card"), tip: t("Drag onto canvas to create a blank QA draft card") },
    { kind: "system_block", label: t("Sys block"), tip: t("Drag onto canvas to create a reusable system prompt block") },
    { kind: "content_block", label: t("Content"), tip: t("Drag onto canvas to create a standalone content block") },
    { kind: "event_source", label: t("Event"), tip: t("Drag onto canvas to create an external event source") },
    { kind: "draft_checkpoint", label: t("Checkpoint"), tip: t("Drag onto a branch tip card to compact older turns") },
  ];

  const wireHintText = wireDrag
    ? wireDrag.targetId
      ? wireDrag.dropState === "valid"
        ? t("Release to connect parent into this draft card")
        : wireDrag.dropState === "warn"
          ? t("Release to attach standalone block onto branch")
          : t("Immutable history commit — drop on blank canvas or a QA draft instead")
      : t("Release on blank space to spawn an editable QA card")
    : "";

  return (
    <div class="canvas-shell">
      <div
        ref={viewportRef}
        class={`canvas-viewport ${panning ? "is-panning" : ""} ${spaceHeld ? "is-space-pan" : ""} ${altHeld ? "is-alt-held" : ""} ${wireDrag ? "is-wiring" : ""}`}
        style={`background-size:${gridSize}px ${gridSize}px;background-position:${bgPos};`}
        onWheel={onViewportWheel}
        onPointerDown={onViewportPointerDown}
        onPointerMove={onViewportPointerMove}
        onPointerUp={onViewportPointerUp}
        onPointerCancel={onViewportPointerUp}
      >
        <div
          class="canvas-world"
          style={`transform:translate3d(${cam.tx}px,${cam.ty}px,0) scale(${cam.scale});`}
        >
          {/* SVG Edges */}
          <svg class="canvas-edges-svg" width="1" height="1" aria-hidden="true">
            {visibleServerEdges.map((e) => {
              const fromCard = cardById.get(e.from_card_id);
              const toCard = cardById.get(e.to_card_id);
              if (!fromCard || !toCard) return null;
              const fp = getServerPos(fromCard);
              const tp = getServerPos(toCard);
              const fh = getHeight(fromCard.card_id, estCardHeight(fromCard));
              const th = getHeight(toCard.card_id, estCardHeight(toCard));
              const d = bezierEdgePath(fp, CARD_W, fh, tp, CARD_W, th, e.edge_kind === "revert_ref");
              const isSelected =
                selectedEdge?.kind === "server" &&
                selectedEdge.edge.parent_commit_id === e.parent_commit_id &&
                selectedEdge.edge.child_commit_id === e.child_commit_id;
              const isOnActive = activeAncestorSet.has(e.from_card_id) && activeAncestorSet.has(e.to_card_id);
              const edgeCls =
                e.edge_kind === "revert_ref"
                  ? "edge-revert-ref"
                  : e.edge_kind === "system"
                    ? "edge-system"
                    : e.edge_kind === "content"
                      ? "edge-content"
                      : e.edge_kind === "event_source"
                        ? "edge-source"
                        : e.edge_kind === "checkpoint"
                          ? "edge-checkpoint"
                          : e.ord > 0
                            ? "edge-secondary"
                            : "edge-primary";
              return (
                <g key={`${e.parent_commit_id}->${e.child_commit_id}:${e.edge_kind}`}>
                  {e.edge_kind !== "revert_ref" && (
                    <path
                      d={d}
                      class="canvas-edge-hit"
                      onClick={(ev) => {
                        ev.stopPropagation();
                        setSelectedEdge({ kind: "server", edge: e });
                      }}
                    />
                  )}
                  <path
                    d={d}
                    class={`canvas-edge ${edgeCls} ${isOnActive ? "is-active" : "is-dim"} ${isSelected ? "is-selected" : ""}`}
                  />
                </g>
              );
            })}

            {/* Draft QA incoming wires */}
            {visibleDraftEdges.map(({ draft, parentCard, parentCommitId, ord }) => {
              const fp = getServerPos(parentCard);
              const fh = getHeight(parentCard.card_id, estCardHeight(parentCard));
              const th = getHeight(draft.id, estDraftHeight(draft));
              const d = bezierEdgePath(fp, CARD_W, fh, { x: draft.x, y: draft.y }, DRAFT_CARD_W, th, false);
              const isSelected =
                selectedEdge?.kind === "draft" &&
                selectedEdge.draftId === draft.id &&
                selectedEdge.parentCommitId === parentCommitId;
              const edgeCls =
                parentCard.kind === "system_block"
                  ? "edge-system"
                  : parentCard.kind === "content_block"
                    ? "edge-content"
                    : parentCard.kind === "event_source"
                      ? "edge-source"
                      : ord === 0
                        ? "edge-primary is-active"
                        : "edge-secondary is-active";
              return (
                <g key={`draft:${parentCommitId}->${draft.id}`}>
                  <path
                    d={d}
                    class="canvas-edge-hit"
                    onClick={(ev) => {
                      ev.stopPropagation();
                      setSelectedEdge({ kind: "draft", draftId: draft.id, parentCommitId, ord });
                    }}
                  />
                  <path d={d} class={`canvas-edge ${edgeCls} is-draft-edge ${isSelected ? "is-selected" : ""}`} />
                </g>
              );
            })}

            {/* Live wire preview while dragging */}
            {wireDrag && (
              <path
                d={wireBezierPath(wireDrag.startX, wireDrag.startY, wireDrag.curX, wireDrag.curY)}
                class="canvas-edge canvas-edge-preview"
              />
            )}
          </svg>

          {/* Committed Server Cards */}
          {visibleServerCards.map((card) => {
            const pos = getServerPos(card);
            const orderNum = activeOrderMap.get(card.card_id);
            const isOnActive = activeAncestorSet.has(card.card_id);
            const isReverted = revertedSet.has(card.card_id);
            const isCovered = coveredSet.has(card.card_id);
            const headBranches = branchPtrsByCardId.get(card.card_id) || [];
            const isActiveHead = headBranches.some((b) => b.id === activeBranch?.id);
            const isAnyRunning = headBranches.some((b) => b.status === "running" || b.status === "pausing");
            const editState = editingBlocks[card.card_id];
            const isWireTarget = wireDrag?.targetId === card.card_id;
            const isPaletteTarget = paletteDrag?.targetCardId === card.card_id;
            const dropCls = isWireTarget
              ? wireDrag.dropState === "valid"
                ? "is-drop-valid"
                : wireDrag.dropState === "warn"
                  ? "is-drop-warn"
                  : "is-drop-invalid"
              : isPaletteTarget
                ? "is-drop-valid"
                : "";

            const kindBadge =
              card.kind === "system_block"
                ? { text: t("Sys block"), cls: "tag-system_block" }
                : card.kind === "content_block"
                  ? { text: t("Content"), cls: "tag-content_block" }
                  : card.kind === "event_source"
                    ? { text: t("Event"), cls: "tag-event_source" }
                    : card.kind === "checkpoint"
                      ? { text: t("Checkpoint"), cls: "tag-checkpoint" }
                      : card.kind === "revert"
                        ? { text: t("Revert"), cls: "tag-revert" }
                        : null;

            const cardTitle =
              card.title ||
              (card.kind === "turn"
                ? card.user_preview?.slice(0, 22) || t("Turn")
                : card.kind === "checkpoint"
                  ? t("Checkpoint")
                  : card.kind === "revert"
                    ? t("Revert")
                    : card.card_id.slice(0, 12));

            return (
              <div
                key={card.card_id}
                ref={measureCardRef(card.card_id)}
                data-card-id={card.card_id}
                class={`canvas-card card-kind-${card.kind} ${isOnActive ? "is-on-active" : ""} ${isActiveHead ? "is-active-head" : ""} ${isAnyRunning ? "is-running" : ""} ${isReverted ? "is-reverted" : ""} ${isCovered ? "is-covered" : ""} ${draggingId === card.card_id ? "is-dragging" : ""} ${dropCls} ${isLod && !editState ? "is-lod" : ""} ${flashCardId === card.card_id ? "is-flash" : ""}`}
                style={`width:${CARD_W}px;transform:translate3d(${pos.x}px,${pos.y}px,0);`}
                onPointerDown={(e) => startCardDrag(e, card.card_id, false, pos)}
              >
                {/* Floating Branch Head Ribbons */}
                {headBranches.length > 0 && (
                  <div class="head-ribbons">
                    {headBranches.map((br) => {
                      const isAct = br.id === activeBranch?.id;
                      const dotCls =
                        br.status === "running" || br.status === "pausing"
                          ? "dot-running"
                          : br.status === "paused"
                            ? "dot-paused"
                            : "dot-idle";
                      const runner = br.runner_node_id ? nodeNameById?.get(br.runner_node_id) || br.runner_node_id.slice(0, 8) : "";
                      return (
                        <button
                          key={br.id}
                          type="button"
                          class={`head-ribbon ${isAct ? "is-active" : ""}`}
                          title={`${br.title || br.id} (${br.status})`}
                          onClick={(e) => {
                            e.stopPropagation();
                            onSelectBranch(br.id);
                          }}
                        >
                          <span class={`status-dot ${dotCls}`} aria-hidden="true" />
                          <span class="truncate" style="max-width:160px">{br.title || t("Untitled branch")}</span>
                          {multiNode && runner && <span class="mono xs">@{runner}</span>}
                        </button>
                      );
                    })}
                  </div>
                )}

                <span class={`canvas-port canvas-port-in ${dropCls === "is-drop-valid" ? "is-hot" : ""}`} aria-hidden="true" />

                <div class="canvas-card-head" data-drag-handle="1">
                  <div class="canvas-card-head-left">
                    {orderNum != null && <span class="canvas-order-badge mono">#{orderNum}</span>}
                    {kindBadge && <span class={`canvas-kind-tag ${kindBadge.cls}`}>{kindBadge.text}</span>}
                    {card.is_external_event && (
                      <span class="canvas-kind-tag tag-event_source">⚡ {card.source || "event"}</span>
                    )}
                    <span class={`canvas-card-title truncate ${isReverted ? "reverted-strike" : ""}`}>
                      {cardTitle}
                    </span>
                  </div>
                  <div class="canvas-card-head-actions">
                    {isReverted && <span class="pill pill-failed xs">{t("Reverted")}</span>}
                    {!card.attached && isResourceKind(card.kind) && (
                      <span class="pill xs">{t("Detached")}</span>
                    )}
                    {isCovered && !isReverted && <span class="pill xs">{t("Compacted")}</span>}
                  </div>
                </div>

                {!isLod && (
                  editState ? (
                    <div class="canvas-card-body is-interactive">
                      {card.attached && (
                        <div class="canvas-inline-warn">
                          {t("Attached to branch: saving appends Revert + New version at the active branch tip without mutating history.")}
                        </div>
                      )}
                      <input
                        type="text"
                        class="canvas-inline-input"
                        data-field="title"
                        placeholder={t("Title")}
                        value={editState.title}
                        onInput={(e) =>
                          setEditingBlocks((prev) => ({
                            ...prev,
                            [card.card_id]: { ...prev[card.card_id], title: e.currentTarget.value },
                          }))
                        }
                      />
                      {card.kind === "event_source" && (
                        <input
                          type="text"
                          class="canvas-inline-input mono"
                          data-field="source"
                          placeholder="source key (e.g. github-webhook)"
                          value={editState.source}
                          onInput={(e) =>
                            setEditingBlocks((prev) => ({
                              ...prev,
                              [card.card_id]: { ...prev[card.card_id], source: e.currentTarget.value },
                            }))
                          }
                        />
                      )}
                      <textarea
                        class="canvas-inline-textarea"
                        data-field="text"
                        rows={4}
                        placeholder={t("Block content…")}
                        value={editState.text}
                        onCompositionStart={ime.onCompositionStart}
                        onCompositionEnd={ime.onCompositionEnd}
                        onInput={(e) =>
                          setEditingBlocks((prev) => ({
                            ...prev,
                            [card.card_id]: { ...prev[card.card_id], text: e.currentTarget.value },
                          }))
                        }
                        onKeyDown={(e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
                          if ((e.metaKey || e.ctrlKey) && e.key === "Enter" && !ime.isImeEnter(e)) {
                            e.preventDefault();
                            void handleSaveServerBlockEdit(card);
                          }
                        }}
                      />
                      <div class="row" style="justify-content:space-between;gap:6px">
                        {!card.attached ? (
                          <button
                            type="button"
                            class="btn-danger-muted btn-xs"
                            disabled={editState.saving}
                            onClick={() => void handleDeleteDetachedCommit(card)}
                          >
                            {t("Delete")}
                          </button>
                        ) : (
                          <span />
                        )}
                        <div class="row gap-1">
                          <button
                            type="button"
                            class="btn-ghost btn-xs"
                            disabled={editState.saving}
                            onClick={() =>
                              setEditingBlocks((prev) => {
                                const next = { ...prev };
                                delete next[card.card_id];
                                return next;
                              })
                            }
                          >
                            {t("Cancel")}
                          </button>
                          <button
                            type="button"
                            class="btn-primary btn-xs"
                            disabled={editState.saving}
                            onClick={() => void handleSaveServerBlockEdit(card)}
                          >
                            {editState.saving ? t("Saving…") : t("Save")}
                          </button>
                        </div>
                      </div>
                    </div>
                  ) : (
                    <>
                      <div
                        class="canvas-card-body is-clickable"
                        onClick={(e) => {
                          e.stopPropagation();
                          if (suppressClickRef.current) return;
                          setDetailCard(card);
                        }}
                      >
                        {card.kind === "turn" ? (
                          <>
                            {card.user_preview && (
                              <div class="canvas-qa-q">
                                <span class="canvas-qa-label">{card.is_external_event ? "⚡" : "Q"}</span>
                                <p class={`canvas-qa-text ${isReverted ? "reverted-strike" : ""}`}>
                                  {card.user_preview}
                                </p>
                              </div>
                            )}
                            {card.steers && card.steers.length > 0 && (
                              <div class="canvas-steers-list">
                                {card.steers.map((st, idx) => (
                                  <div
                                    key={idx}
                                    class={`canvas-steer-strip ${st.kind === "user" ? "is-user" : ""}`}
                                  >
                                    <span>{st.kind === "event" ? `⚡ ${st.source || t("Event steer")}` : `↳ ${t("Steer")}`}</span>
                                    <span class="truncate">{st.text}</span>
                                  </div>
                                ))}
                              </div>
                            )}
                            {card.assistant_preview ? (
                              <div class="canvas-qa-a">
                                <span class="canvas-qa-label">A</span>
                                <p class={`canvas-qa-text ${isReverted ? "reverted-strike" : ""}`}>
                                  {card.assistant_preview}
                                </p>
                              </div>
                            ) : (
                              <div class="canvas-qa-a">
                                <span class="canvas-qa-label">A</span>
                                <p class="canvas-qa-text muted">
                                  {card.status === "running" ? t("Working…") : t("Queued / awaiting model…")}
                                </p>
                              </div>
                            )}
                          </>
                        ) : (
                          <>
                            {card.kind === "event_source" && card.source && (
                              <div class="mono xs" style="color:var(--ok)">
                                source = {card.source}
                              </div>
                            )}
                            <p class={`canvas-block-preview ${isReverted ? "reverted-strike" : ""}`}>
                              {card.text_preview || t("(empty)")}
                            </p>
                          </>
                        )}
                      </div>

                      <div class="canvas-card-foot">
                        <div class="canvas-card-meta mono">
                          {card.kind === "turn" ? (
                            <>
                              <span>{card.step_count} {t("steps")}</span>
                              {card.tool_call_count > 0 && <span>{card.tool_call_count} {t("tools")}</span>}
                              {card.total_cost_nano_usd > 0 && <span>{formatCost(card.total_cost_nano_usd)}</span>}
                            </>
                          ) : (
                            <span>{card.head_commit_id.slice(0, 11)}</span>
                          )}
                        </div>
                        <div class="canvas-card-btns">
                          {isResourceKind(card.kind) && (
                            <button
                              type="button"
                              class="btn-ghost btn-xs"
                              onClick={(e) => {
                                e.stopPropagation();
                                const fields = extractBlockFields(card);
                                setEditingBlocks((prev) => ({
                                  ...prev,
                                  [card.card_id]: { ...fields, saving: false },
                                }));
                                focusCardField(card.card_id, '[data-field="text"]');
                              }}
                            >
                              {t("Edit")}
                            </button>
                          )}
                          {activeBranch && isOnActive && !isReverted && (
                            <button
                              type="button"
                              class="btn-ghost btn-xs"
                              title={card.kind === "revert" ? t("Undo this revert") : t("Revert on active branch")}
                              onClick={(e) => {
                                e.stopPropagation();
                                void handleRevertCard(card);
                              }}
                            >
                              {card.kind === "revert" ? t("Undo revert") : t("Revert")}
                            </button>
                          )}
                        </div>
                      </div>
                    </>
                  )
                )}

                {/* Bottom + Port: drag wire to blank canvas -> spawns Draft QA, or into existing Draft QA */}
                {!isLod && (
                  <button
                    type="button"
                    class="canvas-port canvas-port-out"
                    title={t("Drag to blank canvas for a new QA card, or wire into an existing QA draft")}
                    aria-label={t("Connect from node")}
                    onPointerDown={(e) => startWireDrag(e, card)}
                  />
                )}
              </div>
            );
          })}

          {/* Local Spatial Draft Cards (Draft QA, Draft Checkpoint, Unsaved Resource Blocks) */}
          {visibleDrafts.map((d) => {
            const w = cardWidth(d.kind);
            const isWireTarget = wireDrag?.targetId === d.id;
            const dropCls = isWireTarget
              ? wireDrag.dropState === "valid"
                ? "is-drop-valid"
                : "is-drop-invalid"
              : "";
            const runningThis = Boolean(runningDraftIds[d.id]);
            const rt = d.kind === "draft_turn" ? resolveDraftRunTarget(d) : null;

            return (
              <div
                key={d.id}
                ref={measureCardRef(d.id)}
                data-card-id={d.id}
                class={`canvas-card card-kind-${d.kind} ${draggingId === d.id ? "is-dragging" : ""} ${dropCls} ${isLod ? "is-lod" : ""} ${flashCardId === d.id ? "is-flash" : ""}`}
                style={`width:${w}px;transform:translate3d(${d.x}px,${d.y}px,0);`}
                onPointerDown={(e) => startCardDrag(e, d.id, true, { x: d.x, y: d.y })}
              >
                <span class={`canvas-port canvas-port-in ${dropCls === "is-drop-valid" ? "is-hot" : ""}`} aria-hidden="true" />

                <div class="canvas-card-head" data-drag-handle="1">
                  <div class="canvas-card-head-left">
                    <span class={`canvas-kind-tag tag-${d.kind}`}>
                      {d.kind === "draft_turn"
                        ? t("Draft QA")
                        : d.kind === "draft_checkpoint"
                          ? t("Checkpoint")
                          : d.kind === "system_block"
                            ? t("Sys block")
                            : d.kind === "content_block"
                              ? t("Content")
                              : t("Event")}
                    </span>
                    <span class="canvas-card-title truncate">{d.title}</span>
                  </div>
                  <button
                    type="button"
                    class="btn-icon btn-xs"
                    aria-label={t("Remove draft")}
                    title={t("Remove draft")}
                    onClick={(e) => {
                      e.stopPropagation();
                      setDrafts((prev) => prev.filter((x) => x.id !== d.id));
                    }}
                  >
                    <Icon n="x" s={12} />
                  </button>
                </div>

                {!isLod && d.kind === "draft_turn" && (
                  <>
                    <div class="canvas-draft-parents">
                      {d.parentIds.length === 0 ? (
                        <span class="xs muted">{t("No parents yet — wire cards into top port or run as new root")}</span>
                      ) : (
                        d.parentIds.map((pid, idx) => {
                          const pc = cardByCommitId.get(pid);
                          const label = pc?.title || pc?.user_preview?.slice(0, 14) || pid.slice(0, 10);
                          const chipCls =
                            idx === 0
                              ? "is-p1"
                              : pc?.kind === "system_block"
                                ? "is-sys"
                                : pc?.kind === "content_block"
                                  ? "is-content"
                                  : pc?.kind === "event_source"
                                    ? "is-source"
                                    : "";
                          return (
                            <span
                              key={pid}
                              class={`canvas-parent-chip ${chipCls}`}
                              title={idx === 0 ? t("Primary parent (preserves prompt cache)") : t("Click to promote to primary parent (P1)")}
                            >
                              <button
                                type="button"
                                class="canvas-chip-label truncate"
                                onClick={(e) => {
                                  e.stopPropagation();
                                  if (idx === 0) return;
                                  setDrafts((prev) =>
                                    prev.map((x) => {
                                      if (x.id !== d.id) return x;
                                      const nextPs = [pid, ...x.parentIds.filter((p) => p !== pid)];
                                      return { ...x, parentIds: nextPs };
                                    })
                                  );
                                  onToast(t("Promoted to primary parent (ord=0) for prompt cache"), "ok");
                                }}
                              >
                                {idx === 0 ? "P1" : `P${idx + 1}`} · {label}
                              </button>
                              <button
                                type="button"
                                aria-label={t("Unlink parent")}
                                onClick={(e) => {
                                  e.stopPropagation();
                                  setDrafts((prev) =>
                                    prev.map((x) =>
                                      x.id === d.id
                                        ? { ...x, parentIds: x.parentIds.filter((p) => p !== pid) }
                                        : x
                                    )
                                  );
                                }}
                              >
                                ×
                              </button>
                            </span>
                          );
                        })
                      )}
                    </div>

                    <div class="canvas-card-body is-interactive">
                      <textarea
                        class="canvas-inline-textarea"
                        data-field="prompt"
                        rows={3}
                        placeholder={t("Write prompt… (⌘Enter to run)")}
                        value={d.text}
                        disabled={runningThis}
                        onCompositionStart={ime.onCompositionStart}
                        onCompositionEnd={ime.onCompositionEnd}
                        onInput={(e) => {
                          const val = e.currentTarget.value;
                          const fl = val.trim().split("\n")[0] || "";
                          const nextTitle = fl ? (fl.length > 18 ? `${fl.slice(0, 18)}…` : fl) : t("Draft QA");
                          setDrafts((prev) =>
                            prev.map((x) => (x.id === d.id ? { ...x, text: val, title: nextTitle } : x))
                          );
                        }}
                        onKeyDown={(e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
                          if ((e.metaKey || e.ctrlKey) && e.key === "Enter" && !ime.isImeEnter(e)) {
                            e.preventDefault();
                            void handleRunDraftTurn(d.id);
                          }
                        }}
                      />
                    </div>

                    <div class="canvas-card-foot">
                      {rt?.canContinue && rt.branch ? (
                        <button
                          type="button"
                          class="canvas-mode-toggle truncate"
                          title={t("Toggle continuing existing branch vs spawning a new parallel branch")}
                          onClick={(e) => {
                            e.stopPropagation();
                            const nextMode = rt.effectiveMode === "continue" ? "new" : "continue";
                            setDrafts((prev) =>
                              prev.map((x) => (x.id === d.id ? { ...x, runMode: nextMode } : x))
                            );
                          }}
                        >
                          {rt.effectiveMode === "continue"
                            ? `${t("Continue")}: ${rt.branch.title || rt.branch.id.slice(0, 8)}`
                            : t("New parallel branch")}
                        </button>
                      ) : (
                        <span class="xs muted">{t("New parallel branch")}</span>
                      )}
                      <button
                        type="button"
                        class="btn-primary btn-xs"
                        disabled={runningThis || !d.text.trim()}
                        onClick={(e) => {
                          e.stopPropagation();
                          void handleRunDraftTurn(d.id);
                        }}
                      >
                        <Icon n="play" s={11} />
                        <span>{runningThis ? t("Running…") : t("Run")}</span>
                      </button>
                    </div>
                  </>
                )}

                {!isLod && d.kind === "draft_checkpoint" && (
                  <div class="canvas-card-body is-interactive">
                    <p class="xs muted" style="margin:0">
                      {t("Drag a wire from any branch tip into this card, or compact the active branch directly.")}
                    </p>
                    <div class="row" style="justify-content:flex-end;gap:6px">
                      <button
                        type="button"
                        class="btn-primary btn-xs"
                        disabled={!activeBranch?.head_commit_id}
                        onClick={async (e) => {
                          e.stopPropagation();
                          if (!activeBranch?.head_commit_id) return;
                          const ok = await compactCommitTarget(activeBranch.head_commit_id, Math.round(d.x), Math.round(d.y));
                          if (ok) setDrafts((prev) => prev.filter((x) => x.id !== d.id));
                        }}
                      >
                        {t("Compact active branch")}
                      </button>
                    </div>
                  </div>
                )}

                {!isLod && isResourceKind(d.kind) && (
                  <div class="canvas-card-body is-interactive">
                    <input
                      type="text"
                      class="canvas-inline-input"
                      data-field="title"
                      placeholder={t("Title")}
                      value={d.title}
                      onInput={(e) => {
                        const val = e.currentTarget.value;
                        setDrafts((prev) => prev.map((x) => (x.id === d.id ? { ...x, title: val } : x)));
                      }}
                    />
                    {d.kind === "event_source" && (
                      <input
                        type="text"
                        class="canvas-inline-input mono"
                        data-field="source"
                        placeholder="source key (e.g. webhook-alerts)"
                        value={d.source || ""}
                        onInput={(e) => {
                          const val = e.currentTarget.value;
                          setDrafts((prev) => prev.map((x) => (x.id === d.id ? { ...x, source: val } : x)));
                        }}
                      />
                    )}
                    <textarea
                      class="canvas-inline-textarea"
                      data-field="text"
                      rows={4}
                      placeholder={
                        d.kind === "system_block"
                          ? t("System instruction text…")
                          : d.kind === "content_block"
                            ? t("Generic content block text…")
                            : t("Event source description…")
                      }
                      value={d.text}
                      onCompositionStart={ime.onCompositionStart}
                      onCompositionEnd={ime.onCompositionEnd}
                      onInput={(e) => {
                        const val = e.currentTarget.value;
                        setDrafts((prev) => prev.map((x) => (x.id === d.id ? { ...x, text: val } : x)));
                      }}
                      onKeyDown={(e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
                        if ((e.metaKey || e.ctrlKey) && e.key === "Enter" && !ime.isImeEnter(e)) {
                          e.preventDefault();
                          void handleSaveNewResourceDraft(d.id);
                        }
                      }}
                    />
                    <div class="row" style="justify-content:flex-end;gap:6px">
                      <button
                        type="button"
                        class="btn-ghost btn-xs"
                        onClick={() => setDrafts((prev) => prev.filter((x) => x.id !== d.id))}
                      >
                        {t("Cancel")}
                      </button>
                      <button
                        type="button"
                        class="btn-primary btn-xs"
                        disabled={busyActionId === d.id}
                        onClick={() => void handleSaveNewResourceDraft(d.id)}
                      >
                        {busyActionId === d.id ? t("Saving…") : t("Save")}
                      </button>
                    </div>
                  </div>
                )}
              </div>
            );
          })}
        </div>

        {/* Left Centered Vertical Draggable Node Rail */}
        <div class="node-dock">
          <span class="dock-label">{t("Drag nodes")}</span>
          {paletteItems.map((it) => (
            <div
              key={it.kind}
              class="palette-node"
              data-palette-kind={it.kind}
              role="button"
              tabIndex={0}
              title={it.tip}
              onPointerDown={(e) => startPaletteDrag(e, it.kind)}
              onKeyDown={(e) => {
                if (e.key === "Enter" || e.key === " ") {
                  e.preventDefault();
                  const rect = viewportRef.current?.getBoundingClientRect();
                  const world = rect
                    ? screenToWorld(rect.left + rect.width / 2, rect.top + rect.height / 2)
                    : { x: 200, y: 200 };
                  spawnPaletteNode(it.kind, { x: world.x - cardWidth(it.kind) / 2, y: world.y - 80 }, null);
                }
              }}
            >
              <span class="palette-grip" aria-hidden="true">⋮⋮</span>
              <span>{it.label}</span>
            </div>
          ))}
        </div>

        {/* Right Centered Vertical View & Zoom Rail (NO bottom hint bar!) */}
        <div class="canvas-controls">
          <button
            type="button"
            class="btn-icon"
            title={t("Zoom in")}
            aria-label={t("Zoom in")}
            onClick={() => zoomAround(1.2)}
          >
            <Icon n="plus" s={13} />
          </button>
          <button
            type="button"
            class="btn-ghost mono"
            title={t("Reset zoom (100%)")}
            onClick={() => setCam((c) => ({ ...c, scale: 1 }))}
          >
            {Math.round(cam.scale * 100)}%
          </button>
          <button
            type="button"
            class="btn-icon"
            title={t("Zoom out")}
            aria-label={t("Zoom out")}
            onClick={() => zoomAround(1 / 1.2)}
          >
            <Icon n="minus" s={13} />
          </button>
          <span class="tb-sep-h" />
          <button
            type="button"
            class="btn-ghost"
            title={t("Focus active branch head")}
            onClick={focusActiveBranch}
          >
            {t("Focus")}
          </button>
          <button
            type="button"
            class="btn-ghost"
            title={t("Fit all nodes (F)")}
            onClick={() => fitView()}
          >
            {t("Fit")}
          </button>
          <button
            type="button"
            class="btn-ghost"
            title={t("Auto topological layout")}
            onClick={() => void handleAutoLayout()}
          >
            {t("Layout")}
          </button>
          <button
            type="button"
            class="btn-ghost"
            title={t("Garbage collect unreachable orphan commits")}
            onClick={() => void handleGc()}
          >
            GC
          </button>
          <span class="tb-sep-h" />
          <span class="hud-text mono" title={t("Virtualized visible nodes / total nodes")}>
            {visibleCount}/{totalCount}
            {isLod ? "\nLOD" : ""}
          </span>
        </div>

        {/* Selected Edge Bar */}
        {selectedEdge && (
          <div class="canvas-edge-bar">
            <span class="small">
              {selectedEdge.kind === "draft"
                ? `${selectedEdge.ord === 0 ? t("Primary wire (ord=0)") : `${t("Secondary wire")} (ord=${selectedEdge.ord})`}`
                : `${selectedEdge.edge.ord === 0 ? t("Primary edge (ord=0)") : `${t("Secondary edge")} (ord=${selectedEdge.edge.ord})`}`}
            </span>
            {selectedEdge.kind === "draft" ||
            (() => {
              const target = cardById.get(selectedEdge.edge.to_card_id);
              return Boolean(target && isResourceKind(target.kind) && !target.attached);
            })() ? (
              <button
                type="button"
                class="btn-danger-muted btn-xs"
                onClick={() => void handleDisconnectSelectedEdge()}
              >
                {t("Disconnect")}
              </button>
            ) : (
              <span class="pill xs">{t("Immutable edge")}</span>
            )}
            <button
              type="button"
              class="btn-icon btn-xs"
              aria-label={t("Close")}
              onClick={() => setSelectedEdge(null)}
            >
              <Icon n="x" s={12} />
            </button>
          </div>
        )}

        {/* Transient Wire Hint (shown ONLY while actively dragging a wire) */}
        {wireDrag && wireHintText && (
          <div
            class={`canvas-wire-hint ${wireDrag.dropState === "valid" ? "is-ok" : wireDrag.dropState === "warn" ? "is-warn" : wireDrag.dropState === "invalid" ? "is-danger" : ""}`}
          >
            {wireHintText}
          </div>
        )}

        {/* Empty State */}
        {!loading && totalCount === 0 && (
          <div class="canvas-empty">
            <Icon n="network" s={28} />
            <div class="muted small">{t("Drag a node from the left rail onto the infinite canvas to begin.")}</div>
            {err && <div class="err-inline small">{err}</div>}
          </div>
        )}
      </div>

      {/* Drag Ghost for Left Rail */}
      {paletteDrag && paletteDrag.moved && (
        <div
          class="palette-ghost"
          data-kind={paletteDrag.kind}
          style={`left:${paletteDrag.clientX}px;top:${paletteDrag.clientY}px;`}
        >
          <strong style="font-size:12.5px">
            {paletteItems.find((i) => i.kind === paletteDrag.kind)?.label}
          </strong>
          <span class="xs muted">
            {paletteDrag.targetCardId ? t("Drop on card to connect") : t("Release to place here")}
          </span>
        </div>
      )}

      {/* Read-only Node/Turn Detail Modal */}
      <CanvasTurnDetailModal
        card={detailCard}
        branch={activeBranch}
        callsById={callsById}
        activeModel={activeModel}
        retryNotice={retryNotice}
        nodeNameById={nodeNameById}
        multiNode={multiNode}
        isReverted={detailCard ? revertedSet.has(detailCard.card_id) : false}
        onRevert={activeBranch ? (c) => void handleRevertCard(c) : undefined}
        onClose={() => setDetailCard(null)}
      />

      {/* ⌘K Search Command Palette */}
      <CanvasSearchModal
        open={searchOpen}
        localDrafts={drafts.map((d) => ({ id: d.id, title: d.title, sub: d.text.slice(0, 48) || d.kind }))}
        onSelectResult={handleSearchSelect}
        onClose={onCloseSearch}
      />
    </div>
  );
}
