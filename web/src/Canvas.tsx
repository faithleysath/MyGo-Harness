import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import { apiFetch, errorMessage, formatCost, makeIdempotencyKey } from "./api.ts";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { Timeline } from "./Timeline.tsx";
import type {
  ContentBlock,
  GraphCardView,
  GraphEdgeView,
  HistoryItem,
  LlmCallInfo,
  ModelInfo,
  RetryNotice,
  SessionGraphView,
  SessionInfo,
  TurnDetailResp,
} from "./types.ts";
import { InlineConfirm, ModalDialog, useImeGuard } from "./ui.tsx";

const CARD_W = 300;
const MIN_SCALE = 0.2;
const MAX_SCALE = 2.0;

function estCardHeight(card: GraphCardView): number {
  if (card.kind === "turn") {
    const hasUser = Boolean(card.user_preview);
    const hasAsst = Boolean(card.assistant_preview);
    return hasUser && hasAsst ? 196 : 148;
  }
  if (card.kind === "checkpoint") return 146;
  return 140;
}

function edgePath(
  fromPos: { x: number; y: number },
  fromH: number,
  toPos: { x: number; y: number },
  toH: number
): string {
  const bx = fromPos.x + CARD_W / 2;
  const by = fromPos.y + fromH;
  const tx = toPos.x + CARD_W / 2;
  const ty = toPos.y;

  // Normal top-down flow: bottom port -> top port
  if (ty >= by + 12) {
    const ctrl = Math.max(36, Math.min(180, (ty - by) * 0.48));
    return `M ${bx} ${by} C ${bx} ${by + ctrl}, ${tx} ${ty - ctrl}, ${tx} ${ty}`;
  }

  // Side-by-side or upward flow: connect side edges cleanly so the curve never slices across card headers
  const leftToRight = toPos.x >= fromPos.x;
  const sx = leftToRight ? fromPos.x + CARD_W : fromPos.x;
  const ex = leftToRight ? toPos.x : toPos.x + CARD_W;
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

function fmtCompactTok(n: number): string {
  if (n >= 1000) return `${(n / 1000).toFixed(n >= 10000 ? 1 : 2)}k`;
  return String(n);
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
    if (e.from_card_id === e.to_card_id) continue;
    if (!byId.has(e.from_card_id) || !byId.has(e.to_card_id)) continue;
    const ps = parents.get(e.to_card_id)!;
    if (!ps.includes(e.from_card_id)) {
      ps.push(e.from_card_id);
      children.get(e.from_card_id)!.push(e.to_card_id);
      inDegree.set(e.to_card_id, (inDegree.get(e.to_card_id) || 0) + 1);
    }
  }

  // Separate unattached static blocks (no incoming and no outgoing edges) into a clean left rail.
  const isolatedBlocks: GraphCardView[] = [];
  const mainCards: GraphCardView[] = [];
  for (const c of cards) {
    const isStatic = c.kind === "system_block" || c.kind === "content_block";
    if (isStatic && (parents.get(c.card_id)?.length || 0) === 0 && (children.get(c.card_id)?.length || 0) === 0) {
      isolatedBlocks.push(c);
    } else {
      mainCards.push(c);
    }
  }

  // Topological layered level assignment (longest path from roots).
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
  const DX = 350;
  const DY = 248;

  for (const lv of sortedLevels) {
    const row = layers.get(lv)!;
    // Barycenter sort by parent horizontal index to minimize crossings.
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
    row.forEach((card, i) => {
      const x = Math.round(startX + i * DX);
      const y = Math.round(lv * DY);
      colIdx.set(card.card_id, x);
      result.set(card.card_id, { x, y });
    });
  }

  if (isolatedBlocks.length > 0) {
    let minX = 0;
    for (const pos of result.values()) {
      if (pos.x < minX) minX = pos.x;
    }
    const railX = mainCards.length > 0 ? Math.round(minX - DX - 40) : 0;
    isolatedBlocks
      .sort((a, b) => a.created_at - b.created_at || a.card_id.localeCompare(b.card_id))
      .forEach((c, i) => {
        result.set(c.card_id, { x: railX, y: Math.round(i * 176) });
      });
  }

  return result;
}

const EMPTY_SET = new Set<string>();
const NOOP = () => {};

export interface CanvasViewProps {
  session: SessionInfo;
  refreshNonce: number;
  callsById: Map<string, LlmCallInfo>;
  activeModel?: ModelInfo;
  retryNotice: RetryNotice | null;
  runNode: string;
  nodeNameById?: Map<string, string>;
  multiNode?: boolean;
  onPatchSession: (
    sid: string,
    patch: Partial<Pick<SessionInfo, "title" | "model_id" | "reasoning_effort" | "cache_ttl" | "active_head">>
  ) => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
  onOpenChat: () => void;
}

interface PromptModalState {
  parentNodeIds: string[];
  dropPos?: { x: number; y: number };
}

interface BlockModalState {
  mode: "create" | "edit";
  kind: "system_block" | "content_block";
  nodeId?: string;
  title: string;
  text: string;
  attachments: Array<{ type: string; attachment_id: string }>;
  x?: number;
  y?: number;
}

interface WireDragState {
  fromCardId: string;
  fromNodeId: string;
  startX: number;
  startY: number;
  curX: number;
  curY: number;
  targetCardId: string | null;
}

export function CanvasView({
  session,
  refreshNonce,
  callsById,
  activeModel,
  retryNotice,
  runNode,
  nodeNameById,
  multiNode,
  onPatchSession,
  onToast,
  onOpenChat,
}: CanvasViewProps) {
  const { t } = useI18n();
  const ime = useImeGuard();
  const viewportRef = useRef<HTMLDivElement>(null);

  const [graph, setGraph] = useState<SessionGraphView | null>(null);
  const [loading, setLoading] = useState(true);
  const [err, setErr] = useState("");
  const [vpSize, setVpSize] = useState({ w: 1200, h: 800 });
  const [cam, setCam] = useState({ tx: 220, ty: 80, scale: 0.92 });
  const camRef = useRef(cam);
  camRef.current = cam;
  const fittedSidRef = useRef<string | null>(null);

  // Local drag overrides + measured heights
  const [localPos, setLocalPos] = useState<Record<string, { x: number; y: number }>>({});
  const [draggingCardId, setDraggingCardId] = useState<string | null>(null);
  const cardHeightsRef = useRef<Map<string, number>>(new Map());
  const [, bumpMeasure] = useState(0);
  const measureRafRef = useRef(0);
  const moveRafRef = useRef(0);
  const pendingMoveRef = useRef<{ pointerId: number; clientX: number; clientY: number } | null>(null);

  useEffect(() => () => {
    if (measureRafRef.current) cancelAnimationFrame(measureRafRef.current);
    if (moveRafRef.current) cancelAnimationFrame(moveRafRef.current);
  }, []);

  // Interaction states
  const [panning, setPanning] = useState(false);
  const panRef = useRef<{ pointerId: number; startX: number; startY: number; tx: number; ty: number } | null>(null);
  const cardDragRef = useRef<{
    pointerId: number;
    cardId: string;
    startClientX: number;
    startClientY: number;
    origX: number;
    origY: number;
    moved: boolean;
  } | null>(null);
  const [wireDrag, setWireDrag] = useState<WireDragState | null>(null);
  const wireDragRef = useRef<WireDragState | null>(null);
  wireDragRef.current = wireDrag;

  // Selection for multi-parent merge (ordered: index 0 is Primary / ord=0)
  const [mergeSelected, setMergeSelected] = useState<string[]>([]);
  const [selectedEdge, setSelectedEdge] = useState<GraphEdgeView | null>(null);

  // Modals
  const [promptModal, setPromptModal] = useState<PromptModalState | null>(null);
  const [promptText, setPromptText] = useState("");
  const [promptBusy, setPromptBusy] = useState(false);

  const [blockModal, setBlockModal] = useState<BlockModalState | null>(null);
  const [blockBusy, setBlockBusy] = useState(false);
  const [blockUploading, setBlockUploading] = useState(false);
  const [confirmDeleteBlock, setConfirmDeleteBlock] = useState(false);

  const [detailCard, setDetailCard] = useState<GraphCardView | null>(null);
  const [detailData, setDetailData] = useState<TurnDetailResp | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [detailErr, setDetailErr] = useState("");

  const [checkpointCard, setCheckpointCard] = useState<GraphCardView | null>(null);

  const isBusy = session.status === "running" || session.status === "pausing";

  const fetchGraph = useCallback(
    async (signal?: AbortSignal) => {
      try {
        const data = await apiFetch<SessionGraphView>(`/sessions/${encodeURIComponent(session.id)}/graph`, {
          signal,
        });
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
    [session.id]
  );

  useEffect(() => {
    setLoading(true);
    setLocalPos({});
    setMergeSelected([]);
    setSelectedEdge(null);
    setDetailCard(null);
    setCheckpointCard(null);
  }, [session.id]);

  useEffect(() => {
    const ctrl = new AbortController();
    void fetchGraph(ctrl.signal);
    return () => ctrl.abort();
  }, [fetchGraph, refreshNonce]);

  // Track viewport size for virtual culling & fitView
  useEffect(() => {
    const el = viewportRef.current;
    if (!el) return;
    const update = () => {
      setVpSize({ w: el.clientWidth || 1200, h: el.clientHeight || 800 });
    };
    update();
    const ro = new ResizeObserver(update);
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  const cards = graph?.cards ?? [];
  const edges = graph?.edges ?? [];
  const triggers = graph?.triggers ?? [];

  const cardById = useMemo(() => new Map(cards.map((c) => [c.card_id, c])), [cards]);
  const cardByHeadNode = useMemo(() => new Map(cards.map((c) => [c.head_node_id, c])), [cards]);

  // Compute deterministic positions for Canvas v2 external event / cron / service Trigger nodes
  const triggerLayouts = useMemo(() => {
    const out: Array<{ trigger: NonNullable<SessionGraphView["triggers"]>[number]; x: number; y: number }> = [];
    if (triggers.length === 0) return out;
    let minX = 0;
    for (const c of cards) {
      const x = localPos[c.card_id]?.x ?? c.layout.x;
      if (x < minX) minX = x;
    }
    const baseX = Math.round(minX - 280);
    triggers.forEach((tr, i) => {
      const firstTarget = tr.target_card_ids.map((id) => cardById.get(id)).find(Boolean);
      const y = firstTarget
        ? Math.round((localPos[firstTarget.card_id]?.y ?? firstTarget.layout.y) + i * 24)
        : i * 110;
      out.push({ trigger: tr, x: baseX, y });
    });
    return out;
  }, [triggers, cards, cardById, localPos]);

  const activeOrderMap = useMemo(() => {
    const m = new Map<string, number>();
    (graph?.active_order ?? []).forEach((cid, i) => m.set(cid, i + 1));
    return m;
  }, [graph?.active_order]);

  const coveredSet = useMemo(() => new Set(graph?.covered_card_ids ?? []), [graph?.covered_card_ids]);

  const getPos = useCallback(
    (card: GraphCardView) => {
      const ov = localPos[card.card_id];
      if (ov) return ov;
      return { x: card.layout.x, y: card.layout.y };
    },
    [localPos]
  );

  const getHeight = useCallback((card: GraphCardView) => {
    return cardHeightsRef.current.get(card.card_id) ?? estCardHeight(card);
  }, []);

  const fitView = useCallback(
    (targetCards?: GraphCardView[]) => {
      const list = targetCards ?? cards;
      const el = viewportRef.current;
      const vw = el?.clientWidth || vpSize.w;
      const vh = el?.clientHeight || vpSize.h;
      if (list.length === 0) {
        setCam({ tx: vw / 2 - CARD_W / 2, ty: 80, scale: 1 });
        return;
      }
      let minX = Infinity;
      let minY = Infinity;
      let maxX = -Infinity;
      let maxY = -Infinity;
      for (const c of list) {
        const p = localPos[c.card_id] ?? { x: c.layout.x, y: c.layout.y };
        const h = cardHeightsRef.current.get(c.card_id) ?? estCardHeight(c);
        if (p.x < minX) minX = p.x;
        if (p.y < minY) minY = p.y;
        if (p.x + CARD_W > maxX) maxX = p.x + CARD_W;
        if (p.y + h > maxY) maxY = p.y + h;
      }
      const pad = 72;
      const bw = Math.max(CARD_W, maxX - minX);
      const bh = Math.max(160, maxY - minY);
      const s = Math.max(MIN_SCALE, Math.min(1.05, Math.min((vw - pad * 2) / bw, (vh - pad * 2) / bh)));
      const tx = (vw - bw * s) / 2 - minX * s;
      const ty = Math.max(56, (vh - bh * s) / 2 - minY * s);
      setCam({ tx, ty, scale: Number(s.toFixed(3)) });
    },
    [cards, localPos, vpSize.h, vpSize.w]
  );

  // Auto-fit once per session when graph first arrives
  useEffect(() => {
    if (!graph || fittedSidRef.current === session.id) return;
    fittedSidRef.current = session.id;
    fitView(graph.cards);
  }, [graph, session.id, fitView]);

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

  const screenToWorld = useCallback((clientX: number, clientY: number) => {
    const rect = viewportRef.current?.getBoundingClientRect();
    const lx = rect ? clientX - rect.left : clientX;
    const ly = rect ? clientY - rect.top : clientY;
    const c = camRef.current;
    return {
      x: (lx - c.tx) / c.scale,
      y: (ly - c.ty) / c.scale,
    };
  }, []);

  const persistLayout = useCallback(
    async (entries: Array<{ node_id: string; x: number; y: number }>, silent = true) => {
      if (entries.length === 0) return;
      try {
        await apiFetch(`/sessions/${encodeURIComponent(session.id)}/graph/layout`, {
          method: "PATCH",
          body: { nodes: entries },
        });
        if (!silent) onToast(t("Layout updated"), "ok");
      } catch (e) {
        onToast(errorMessage(e), "danger");
      }
    },
    [session.id, onToast, t]
  );

  const handleAutoLayout = useCallback(async () => {
    if (!graph || graph.cards.length === 0) return;
    const posMap = computeAutoLayout(graph.cards, graph.edges);
    const nextLocal: Record<string, { x: number; y: number }> = {};
    const payload: Array<{ node_id: string; x: number; y: number }> = [];
    for (const [cardId, pos] of posMap.entries()) {
      nextLocal[cardId] = pos;
      payload.push({ node_id: cardId, x: pos.x, y: pos.y });
    }
    setLocalPos(nextLocal);
    await persistLayout(payload, false);
    // Fit after applying new positions
    const updatedCards = graph.cards.map((c) => {
      const p = posMap.get(c.card_id);
      return p ? { ...c, layout: { ...c.layout, x: p.x, y: p.y } } : c;
    });
    setGraph({ ...graph, cards: updatedCards });
    fitView(updatedCards);
  }, [graph, persistLayout, fitView]);

  // Viewport background pan & wheel zoom
  const onViewportWheel = (e: WheelEvent) => {
    e.preventDefault();
    const factor = Math.exp(-e.deltaY * (e.ctrlKey ? 0.006 : 0.0016));
    zoomAround(factor, e.clientX, e.clientY);
  };

  const onViewportPointerDown = (e: PointerEvent) => {
    if (e.button !== 0 && e.button !== 1) return;
    const target = e.target as HTMLElement | null;
    if (target?.closest(".canvas-card, .canvas-toolbar, .canvas-merge-bar, .canvas-edge-bar")) {
      return;
    }
    setSelectedEdge(null);
    const el = viewportRef.current;
    el?.setPointerCapture?.(e.pointerId);
    panRef.current = {
      pointerId: e.pointerId,
      startX: e.clientX,
      startY: e.clientY,
      tx: camRef.current.tx,
      ty: camRef.current.ty,
    };
    setPanning(true);
  };

  const hitTestCardAt = (wx: number, wy: number, excludeCardId: string): string | null => {
    for (let i = cards.length - 1; i >= 0; i -= 1) {
      const c = cards[i];
      if (c.card_id === excludeCardId) continue;
      const p = getPos(c);
      const h = getHeight(c);
      if (wx >= p.x && wx <= p.x + CARD_W && wy >= p.y && wy <= p.y + h) {
        return c.card_id;
      }
    }
    return null;
  };

  const applyPendingPointerMove = () => {
    moveRafRef.current = 0;
    const ev = pendingMoveRef.current;
    if (!ev) return;
    pendingMoveRef.current = null;
    if (panRef.current && panRef.current.pointerId === ev.pointerId) {
      const tx = panRef.current.tx + (ev.clientX - panRef.current.startX);
      const ty = panRef.current.ty + (ev.clientY - panRef.current.startY);
      setCam((c) => ({ ...c, tx, ty }));
      return;
    }
    if (cardDragRef.current && cardDragRef.current.pointerId === ev.pointerId) {
      const d = cardDragRef.current;
      const dx = (ev.clientX - d.startClientX) / camRef.current.scale;
      const dy = (ev.clientY - d.startClientY) / camRef.current.scale;
      if (Math.abs(dx) > 2 || Math.abs(dy) > 2) d.moved = true;
      setLocalPos((prev) => ({
        ...prev,
        [d.cardId]: { x: Math.round(d.origX + dx), y: Math.round(d.origY + dy) },
      }));
      return;
    }
    if (wireDragRef.current) {
      const w = screenToWorld(ev.clientX, ev.clientY);
      const targetCardId = hitTestCardAt(w.x, w.y, wireDragRef.current.fromCardId);
      setWireDrag((prev) => (prev ? { ...prev, curX: w.x, curY: w.y, targetCardId } : null));
    }
  };

  const onViewportPointerMove = (e: PointerEvent) => {
    if (!panRef.current && !cardDragRef.current && !wireDragRef.current) return;
    pendingMoveRef.current = { pointerId: e.pointerId, clientX: e.clientX, clientY: e.clientY };
    if (!moveRafRef.current) {
      moveRafRef.current = requestAnimationFrame(applyPendingPointerMove);
    }
  };

  const onViewportPointerUp = async (e: PointerEvent) => {
    if (moveRafRef.current) {
      cancelAnimationFrame(moveRafRef.current);
      moveRafRef.current = 0;
    }
    pendingMoveRef.current = null;
    if (panRef.current && panRef.current.pointerId === e.pointerId) {
      const tx = panRef.current.tx + (e.clientX - panRef.current.startX);
      const ty = panRef.current.ty + (e.clientY - panRef.current.startY);
      panRef.current = null;
      setCam((c) => ({ ...c, tx, ty }));
      setPanning(false);
      if (viewportRef.current?.hasPointerCapture?.(e.pointerId)) {
        viewportRef.current.releasePointerCapture(e.pointerId);
      }
      return;
    }
    if (cardDragRef.current && cardDragRef.current.pointerId === e.pointerId) {
      const d = cardDragRef.current;
      cardDragRef.current = null;
      setDraggingCardId(null);
      const dx = (e.clientX - d.startClientX) / camRef.current.scale;
      const dy = (e.clientY - d.startClientY) / camRef.current.scale;
      if (d.moved || Math.abs(dx) > 2 || Math.abs(dy) > 2) {
        const nx = Math.round(d.origX + dx);
        const ny = Math.round(d.origY + dy);
        setLocalPos((prev) => ({ ...prev, [d.cardId]: { x: nx, y: ny } }));
        setGraph((prev) =>
          prev
            ? {
                ...prev,
                cards: prev.cards.map((c) =>
                  c.card_id === d.cardId ? { ...c, layout: { ...c.layout, x: nx, y: ny, pinned: true } } : c
                ),
              }
            : prev
        );
        await persistLayout([{ node_id: d.cardId, x: nx, y: ny }], true);
      }
      return;
    }
    if (wireDragRef.current) {
      const wd = wireDragRef.current;
      const w = screenToWorld(e.clientX, e.clientY);
      const targetCardId = hitTestCardAt(w.x, w.y, wd.fromCardId);
      setWireDrag(null);
      const dist = Math.hypot(w.x - wd.startX, w.y - wd.startY);
      if (targetCardId) {
        const target = cardById.get(targetCardId);
        if (target) {
          try {
            await apiFetch(`/sessions/${encodeURIComponent(session.id)}/graph/edges`, {
              method: "PUT",
              body: { parent_id: wd.fromNodeId, child_id: target.root_node_id },
            });
            onToast(t("Connected edge"), "ok");
            void fetchGraph();
          } catch (ex) {
            onToast(errorMessage(ex), "danger");
          }
        }
      } else if (dist > 28) {
        // Dropped on empty canvas -> open follow-up prompt anchored at dropped coordinates
        setPromptText("");
        setPromptModal({
          parentNodeIds: [wd.fromNodeId],
          dropPos: { x: Math.round(w.x - CARD_W / 2), y: Math.round(w.y) },
        });
      }
    }
  };

  // Start dragging a card by its header
  const startCardDrag = (e: PointerEvent, card: GraphCardView) => {
    if (e.button !== 0) return;
    const target = e.target as HTMLElement | null;
    if (target?.closest("button, input, label")) return;
    e.stopPropagation();
    const pos = getPos(card);
    viewportRef.current?.setPointerCapture?.(e.pointerId);
    cardDragRef.current = {
      pointerId: e.pointerId,
      cardId: card.card_id,
      startClientX: e.clientX,
      startClientY: e.clientY,
      origX: pos.x,
      origY: pos.y,
      moved: false,
    };
    setDraggingCardId(card.card_id);
  };

  // Start dragging a wire from a card's bottom output port
  const startWireDrag = (e: PointerEvent, card: GraphCardView) => {
    if (e.button !== 0) return;
    e.stopPropagation();
    e.preventDefault();
    const pos = getPos(card);
    const h = getHeight(card);
    const startX = pos.x + CARD_W / 2;
    const startY = pos.y + h;
    viewportRef.current?.setPointerCapture?.(e.pointerId);
    setWireDrag({
      fromCardId: card.card_id,
      fromNodeId: card.head_node_id,
      startX,
      startY,
      curX: startX,
      curY: startY + 20,
      targetCardId: null,
    });
  };

  // Disconnect selected edge
  const handleDisconnectEdge = async (edge: GraphEdgeView) => {
    try {
      await apiFetch(`/sessions/${encodeURIComponent(session.id)}/graph/edges`, {
        method: "DELETE",
        body: { parent_id: edge.parent_node_id, child_id: edge.child_node_id },
      });
      setSelectedEdge(null);
      onToast(t("Disconnected edge"), "ok");
      void fetchGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  // Multi-select merge toggles
  const toggleMergeSelect = (headNodeId: string) => {
    setMergeSelected((prev) =>
      prev.includes(headNodeId) ? prev.filter((id) => id !== headNodeId) : [...prev, headNodeId]
    );
  };

  const promoteMergeParent = (headNodeId: string) => {
    setMergeSelected((prev) => [headNodeId, ...prev.filter((id) => id !== headNodeId)]);
  };

  // Submit follow-up or merge message
  const submitPrompt = async (runAfter: boolean) => {
    if (!promptModal || !promptText.trim() || promptBusy) return;
    setPromptBusy(true);
    try {
      const res = await apiFetch<{ id: string; node_id?: string }>(
        `/sessions/${encodeURIComponent(session.id)}/messages`,
        {
          method: "POST",
          headers: { "Idempotency-Key": makeIdempotencyKey() },
          body: {
            content: [{ type: "text", text: promptText.trim() }],
            parent_ids: promptModal.parentNodeIds,
          },
        }
      );
      if (res.node_id && promptModal.dropPos) {
        await persistLayout(
          [{ node_id: res.node_id, x: promptModal.dropPos.x, y: promptModal.dropPos.y }],
          true
        );
      }
      if (runAfter) {
        await apiFetch(`/sessions/${encodeURIComponent(session.id)}/run`, {
          method: "PUT",
          ...(runNode ? { body: { node: runNode } } : {}),
        });
      }
      setPromptModal(null);
      setPromptText("");
      setMergeSelected([]);
      void fetchGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setPromptBusy(false);
    }
  };

  // Static block create / edit / delete
  const openCreateBlock = (kind: "system_block" | "content_block") => {
    const c = camRef.current;
    const vw = viewportRef.current?.clientWidth || vpSize.w;
    const vh = viewportRef.current?.clientHeight || vpSize.h;
    const cx = Math.round((vw / 2 - c.tx) / c.scale - CARD_W / 2);
    const cy = Math.round((vh / 2 - c.ty) / c.scale - 70);
    setConfirmDeleteBlock(false);
    setBlockModal({
      mode: "create",
      kind,
      title: "",
      text: "",
      attachments: [],
      x: cx,
      y: cy,
    });
  };

  const openEditBlock = (card: GraphCardView) => {
    const kind = card.kind === "system_block" ? "system_block" : "content_block";
    const p = card.payload || {};
    const title = typeof p.title === "string" ? p.title : card.title || "";
    let text = "";
    const attachments: Array<{ type: string; attachment_id: string }> = [];
    if (kind === "system_block") {
      text = typeof p.text === "string" ? p.text : card.text_preview || "";
    } else if (Array.isArray(p.content)) {
      const texts: string[] = [];
      for (const blk of p.content as ContentBlock[]) {
        if (blk && typeof blk === "object") {
          if (typeof blk.text === "string") texts.push(blk.text);
          else if (typeof blk.attachment_id === "string" && typeof blk.type === "string") {
            attachments.push({ type: blk.type, attachment_id: blk.attachment_id });
          }
        }
      }
      text = texts.join("\n\n");
    }
    setConfirmDeleteBlock(false);
    setBlockModal({
      mode: "edit",
      kind,
      nodeId: card.root_node_id,
      title,
      text,
      attachments,
    });
  };

  const uploadBlockMedia = async (files: FileList | null) => {
    if (!files || !blockModal) return;
    const valid = Array.from(files).filter((f) => /^(image|audio|video)\//.test(f.type));
    if (valid.length === 0) {
      onToast(t("Only image, audio, or video files are supported."), "danger");
      return;
    }
    setBlockUploading(true);
    try {
      const added: Array<{ type: string; attachment_id: string }> = [];
      for (const file of valid) {
        const res = await apiFetch<{ id: string }>("/attachments", {
          method: "POST",
          headers: { "Content-Type": file.type },
          body: file,
        });
        const kind = file.type.startsWith("image/")
          ? "image"
          : file.type.startsWith("audio/")
            ? "audio"
            : "video";
        added.push({ type: kind, attachment_id: res.id });
      }
      setBlockModal((prev) =>
        prev ? { ...prev, attachments: [...prev.attachments, ...added] } : prev
      );
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setBlockUploading(false);
    }
  };

  const saveBlockModal = async () => {
    if (!blockModal || blockBusy) return;
    const payload =
      blockModal.kind === "system_block"
        ? { title: blockModal.title.trim(), text: blockModal.text }
        : {
            title: blockModal.title.trim(),
            content: [
              ...(blockModal.text.trim() ? [{ type: "text", text: blockModal.text }] : []),
              ...blockModal.attachments,
            ],
          };
    setBlockBusy(true);
    try {
      if (blockModal.mode === "create") {
        await apiFetch(`/sessions/${encodeURIComponent(session.id)}/graph/nodes`, {
          method: "POST",
          body: {
            kind: blockModal.kind,
            payload,
            x: blockModal.x,
            y: blockModal.y,
          },
        });
      } else if (blockModal.nodeId) {
        await apiFetch(
          `/sessions/${encodeURIComponent(session.id)}/graph/nodes/${encodeURIComponent(blockModal.nodeId)}`,
          {
            method: "PATCH",
            body: { payload },
          }
        );
      }
      setBlockModal(null);
      onToast(t("Block saved"), "ok");
      void fetchGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setBlockBusy(false);
    }
  };

  const deleteBlockModal = async () => {
    if (!blockModal?.nodeId || blockBusy) return;
    setBlockBusy(true);
    try {
      await apiFetch(
        `/sessions/${encodeURIComponent(session.id)}/graph/nodes/${encodeURIComponent(blockModal.nodeId)}`,
        { method: "DELETE" }
      );
      setBlockModal(null);
      onToast(t("Block deleted"), "ok");
      void fetchGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setBlockBusy(false);
    }
  };

  // Turn detail modal fetch
  const openTurnDetail = useCallback(
    async (card: GraphCardView) => {
      setDetailCard(card);
      setDetailData(null);
      setDetailErr("");
      setDetailLoading(true);
      try {
        const resp = await apiFetch<TurnDetailResp>(
          `/sessions/${encodeURIComponent(session.id)}/graph/turns/${encodeURIComponent(card.card_id)}`
        );
        setDetailData(resp);
      } catch (e) {
        setDetailErr(errorMessage(e));
      } finally {
        setDetailLoading(false);
      }
    },
    [session.id]
  );

  // Keyboard shortcuts
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const tag = (e.target as HTMLElement | null)?.tagName;
      if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") return;
      if (e.key === "Escape") {
        if (wireDragRef.current) setWireDrag(null);
        else if (selectedEdge) setSelectedEdge(null);
        else if (mergeSelected.length > 0) setMergeSelected([]);
      } else if (e.key === "=" || e.key === "+") {
        e.preventDefault();
        zoomAround(1.18);
      } else if (e.key === "-") {
        e.preventDefault();
        zoomAround(1 / 1.18);
      } else if (e.key === "0") {
        e.preventDefault();
        fitView();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [zoomAround, fitView, selectedEdge, mergeSelected.length]);

  // Viewport virtual culling bounds (world coordinates + generous margin)
  const visibleCards = useMemo(() => {
    const padX = 420;
    const padY = 360;
    const minX = (-cam.tx - padX) / cam.scale;
    const maxX = (vpSize.w - cam.tx + padX) / cam.scale;
    const minY = (-cam.ty - padY) / cam.scale;
    const maxY = (vpSize.h - cam.ty + padY) / cam.scale;
    return cards.filter((c) => {
      if (c.card_id === draggingCardId || wireDrag?.fromCardId === c.card_id || wireDrag?.targetCardId === c.card_id) {
        return true;
      }
      const p = getPos(c);
      const h = getHeight(c);
      return p.x + CARD_W >= minX && p.x <= maxX && p.y + h >= minY && p.y <= maxY;
    });
  }, [cards, cam, vpSize, draggingCardId, wireDrag, getPos, getHeight]);

  const gridSize = Math.max(12, Math.round(24 * cam.scale));
  const gridBgStyle = {
    backgroundSize: `${gridSize}px ${gridSize}px`,
    backgroundPosition: `${cam.tx % gridSize}px ${cam.ty % gridSize}px`,
  };

  const measureCard = useCallback((cardId: string, el: HTMLElement | null) => {
    if (!el) return;
    const h = el.offsetHeight;
    if (h > 0 && cardHeightsRef.current.get(cardId) !== h) {
      cardHeightsRef.current.set(cardId, h);
      if (!measureRafRef.current) {
        measureRafRef.current = requestAnimationFrame(() => {
          measureRafRef.current = 0;
          bumpMeasure((n) => n + 1);
        });
      }
    }
  }, []);

  const detailItems: HistoryItem[] = detailData?.items ?? [];
  const detailIsLive =
    Boolean(detailCard) && detailCard?.head_node_id === session.active_head && isBusy;

  return (
    <div class="canvas-shell">
      <div
        ref={viewportRef}
        class={`canvas-viewport ${panning ? "is-panning" : ""} ${wireDrag ? "is-wiring" : ""}`}
        style={gridBgStyle}
        onWheel={onViewportWheel}
        onPointerDown={onViewportPointerDown}
        onPointerMove={onViewportPointerMove}
        onPointerUp={onViewportPointerUp}
        onPointerCancel={onViewportPointerUp}
        onDblClick={(e) => {
          const target = e.target as HTMLElement | null;
          if (!target?.closest(".canvas-card, .canvas-toolbar, .canvas-merge-bar")) {
            fitView();
          }
        }}
      >
        {/* Transformed world stage */}
        <div
          class="canvas-world"
          style={`transform:translate3d(${cam.tx}px,${cam.ty}px,0) scale(${cam.scale})`}
        >
          {/* Layer 1: SVG Bezier edges */}
          <svg class="canvas-edges-svg" width="1" height="1" overflow="visible">
            {edges.map((edge) => {
              const fromCard = cardById.get(edge.from_card_id);
              const toCard = cardById.get(edge.to_card_id);
              if (!fromCard || !toCard) return null;
              const p1 = getPos(fromCard);
              const p2 = getPos(toCard);
              const d = edgePath(p1, getHeight(fromCard), p2, getHeight(toCard));
              const isActivePath =
                activeOrderMap.has(edge.from_card_id) && activeOrderMap.has(edge.to_card_id);
              const isSel =
                selectedEdge?.parent_node_id === edge.parent_node_id &&
                selectedEdge?.child_node_id === edge.child_node_id;
              return (
                <g key={`${edge.parent_node_id}->${edge.child_node_id}`}>
                  <path
                    d={d}
                    class={`canvas-edge edge-${edge.edge_kind} ${isActivePath ? "is-active" : ""} ${isSel ? "is-selected" : ""}`}
                  />
                  <path
                    d={d}
                    class="canvas-edge-hit"
                    onClick={(ev) => {
                      ev.stopPropagation();
                      setSelectedEdge(isSel ? null : edge);
                    }}
                  >
                    <title>{t("Click edge to disconnect")}</title>
                  </path>
                </g>
              );
            })}
            {wireDrag && (
              <path
                d={wireBezierPath(wireDrag.startX, wireDrag.startY, wireDrag.curX, wireDrag.curY)}
                class="canvas-edge canvas-edge-preview"
              />
            )}
            {/* Canvas v2: Dashed trigger edges from external event / cron / service sources to target turn cards */}
            {triggerLayouts.map(({ trigger, x, y }) =>
              trigger.target_card_ids.map((tid) => {
                const target = cardById.get(tid);
                if (!target) return null;
                const tp = getPos(target);
                const x1 = x + 210;
                const y1 = y + 36;
                const x2 = tp.x;
                const y2 = tp.y + 42;
                const cx = (x1 + x2) / 2;
                const d = `M ${x1} ${y1} C ${cx} ${y1}, ${cx} ${y2}, ${x2} ${y2}`;
                return <path key={`${trigger.id}->${tid}`} d={d} class="canvas-edge edge-trigger" />;
              })
            )}
          </svg>

          {/* Canvas v2: External event source / Cron / Service trigger nodes */}
          {triggerLayouts.map(({ trigger, x, y }) => (
            <div
              key={trigger.id}
              class={`canvas-trigger-card ${trigger.active ? "is-live" : ""}`}
              style={`transform:translate3d(${x}px,${y}px,0)`}
            >
              <div class="row gap-1">
                <span class={`status-dot ${trigger.active ? "dot-online" : "dot-idle"}`} />
                <span class="canvas-kind-tag tag-trigger">{t("Trigger")}</span>
                <span class="mono xs muted">{trigger.kind}</span>
              </div>
              <div class="canvas-card-title truncate" title={trigger.label}>{trigger.label}</div>
              {trigger.event_count > 0 && (
                <div class="mono xs muted">{trigger.event_count} {t("events")}</div>
              )}
            </div>
          ))}

          {/* Layer 2: Virtually-culled HTML cards */}
          {visibleCards.map((card) => {
            const pos = getPos(card);
            const orderNum = activeOrderMap.get(card.card_id);
            const isActiveHead = graph?.active_card_id === card.card_id;
            const isCovered = coveredSet.has(card.card_id);
            const mergeIdx = mergeSelected.indexOf(card.head_node_id);
            const isWireTarget = wireDrag?.targetCardId === card.card_id;
            const isStatic = card.kind === "system_block" || card.kind === "content_block";
            const isCheckpoint = card.kind === "checkpoint";

            return (
              <article
                key={card.card_id}
                ref={(el) => measureCard(card.card_id, el)}
                data-card-id={card.card_id}
                class={`canvas-card card-kind-${card.kind} ${orderNum ? "is-on-active" : ""} ${isActiveHead ? "is-active-head" : ""} ${isCovered ? "is-covered" : ""} ${mergeIdx >= 0 ? "is-merge-selected" : ""} ${isWireTarget ? "is-wire-target" : ""} ${draggingCardId === card.card_id ? "is-dragging" : ""}`}
                style={`transform:translate3d(${pos.x}px,${pos.y}px,0);width:${CARD_W}px`}
              >
                {/* Top input port */}
                <div
                  class={`canvas-port canvas-port-in ${isWireTarget ? "is-hot" : ""}`}
                  title={t("Connect to input port")}
                />

                {/* Draggable card header */}
                <div
                  class="canvas-card-head"
                  data-card-drag="1"
                  onPointerDown={(e) => startCardDrag(e, card)}
                >
                  <div class="canvas-card-head-left">
                    {orderNum !== undefined && (
                      <span class="canvas-order-badge mono" title={t("Context")}>
                        #{orderNum}
                      </span>
                    )}
                    {card.kind === "turn" ? (
                      <span class={`status-dot dot-${card.status === "running" ? "running" : card.status === "paused" ? "paused" : "online"}`} />
                    ) : (
                      <span class={`canvas-kind-tag tag-${card.kind}`}>
                        {card.kind === "system_block"
                          ? t("System block")
                          : card.kind === "content_block"
                            ? t("Content block")
                            : t("Checkpoint")}
                      </span>
                    )}
                    {(() => {
                      const raw = card.title || "";
                      const shown = isCheckpoint
                        ? raw.replace(/^checkpoint(?:\s*\((.+)\))?$/i, "$1").trim()
                        : raw;
                      return shown ? (
                        <span class="canvas-card-title truncate" title={raw}>
                          {shown}
                        </span>
                      ) : null;
                    })()}
                    {isActiveHead && <span class="pill pill-running xs">{t("Active head")}</span>}
                    {isCovered && (
                      <span class="pill xs" title={t("Compacted (masked by checkpoint)")}>
                        {t("Compacted")}
                      </span>
                    )}
                  </div>
                  <div class="canvas-card-head-actions">
                    {!isStatic && (
                      <button
                        type="button"
                        class={`canvas-merge-btn ${mergeIdx >= 0 ? "is-selected" : ""}`}
                        aria-pressed={mergeIdx >= 0}
                        aria-label={t("Select for merge")}
                        title={t("Select for merge")}
                        onClick={() => toggleMergeSelect(card.head_node_id)}
                      >
                        {mergeIdx >= 0 ? (
                          <span class="mono">P{mergeIdx + 1}</span>
                        ) : (
                          <Icon n="gitBranch" s={11} />
                        )}
                      </button>
                    )}
                    {isStatic && (
                      <button
                        type="button"
                        class="btn-icon btn-xs"
                        aria-label={t("Edit block")}
                        title={t("Edit block")}
                        onClick={() => openEditBlock(card)}
                      >
                        <Icon n="pencil" s={12} />
                      </button>
                    )}
                  </div>
                </div>

                {/* Card body */}
                {card.kind === "turn" ? (
                  <div class="canvas-card-body is-clickable" onClick={() => void openTurnDetail(card)}>
                    {card.user_preview && (
                      <div class="canvas-qa-q">
                        <span class="canvas-qa-label">Q</span>
                        <p class="canvas-qa-text">{card.user_preview}</p>
                      </div>
                    )}
                    {card.assistant_preview ? (
                      <div class="canvas-qa-a">
                        <span class="canvas-qa-label">A</span>
                        <p class="canvas-qa-text">{card.assistant_preview}</p>
                      </div>
                    ) : card.status === "running" ? (
                      <div class="canvas-qa-a muted small">{t("Working…")}</div>
                    ) : null}
                  </div>
                ) : isCheckpoint ? (
                  <div
                    class="canvas-card-body is-clickable"
                    title={t("View full summary")}
                    onClick={() => setCheckpointCard(card)}
                  >
                    <p class="canvas-block-preview">{card.text_preview || "—"}</p>
                  </div>
                ) : (
                  <div class="canvas-card-body is-clickable" onClick={() => openEditBlock(card)}>
                    <p class="canvas-block-preview">{card.text_preview || "—"}</p>
                  </div>
                )}

                {/* Card footer */}
                <div class="canvas-card-foot">
                  <div class="canvas-card-meta mono">
                    {card.kind === "turn" && (
                      <>
                        {card.step_count > 0 && <span>{card.step_count} {t("steps")}</span>}
                        {card.tool_call_count > 0 && <span>{card.tool_call_count} {t("tools")}</span>}
                        {card.steer_count > 0 && <span>{card.steer_count} {t("steers")}</span>}
                        {card.total_cost_nano_usd > 0 && <span>{formatCost(card.total_cost_nano_usd)}</span>}
                      </>
                    )}
                    {card.kind === "system_block" && card.char_len != null && (
                      <span>{card.char_len} {t("chars")}</span>
                    )}
                    {card.kind === "content_block" && (
                      <>
                        {card.char_len != null && <span>{card.char_len} {t("chars")}</span>}
                        {card.attachment_count > 0 && <span>{card.attachment_count} {t("media")}</span>}
                      </>
                    )}
                    {card.kind === "checkpoint" && (
                      <>
                        {typeof card.payload?.tokens_before === "number" && (
                          <span>~{fmtCompactTok(card.payload.tokens_before)} tok</span>
                        )}
                        {typeof card.payload?.ext_id === "string" &&
                          !card.title?.includes(card.payload.ext_id) && (
                            <span>{card.payload.ext_id}</span>
                          )}
                      </>
                    )}
                  </div>
                  <div class="canvas-card-btns">
                    {!isStatic && !isActiveHead && (
                      <button
                        type="button"
                        class="btn-ghost btn-xs"
                        disabled={isBusy}
                        title={t("Switch active head")}
                        onClick={() => onPatchSession(session.id, { active_head: card.head_node_id })}
                      >
                        {t("Set as active")}
                      </button>
                    )}
                    <button
                      type="button"
                      class="btn-ghost btn-xs"
                      disabled={isBusy}
                      title={t("Follow-up from this node")}
                      onClick={() => {
                        setPromptText("");
                        setPromptModal({ parentNodeIds: [card.head_node_id] });
                      }}
                    >
                      <Icon n="plus" s={11} />
                      <span>{t("Follow up")}</span>
                    </button>
                  </div>
                </div>

                {/* Bottom output port (drag to wire or drop on empty canvas to follow up) */}
                <button
                  type="button"
                  class="canvas-port canvas-port-out"
                  title={t("Drag to connect or drop to follow up")}
                  aria-label={t("Drag to connect or drop to follow up")}
                  onPointerDown={(e) => startWireDrag(e, card)}
                />
              </article>
            );
          })}
        </div>

        {/* Empty / Loading / Error state */}
        {loading && !graph && (
          <div class="canvas-empty muted">{t("Loading…")}</div>
        )}
        {!loading && err && (
          <div class="canvas-empty err-inline">{err}</div>
        )}
        {!loading && !err && graph && cards.length === 0 && (
          <div class="canvas-empty">
            <Icon n="network" s={24} cls="muted" />
            <p class="muted small" style="margin:0">{t("Canvas is empty")}</p>
            <div class="row gap-1">
              <button type="button" class="btn-ghost btn-sm" onClick={() => openCreateBlock("system_block")}>
                <Icon n="plus" s={13} />
                <span>{t("System block")}</span>
              </button>
              <button type="button" class="btn-ghost btn-sm" onClick={() => openCreateBlock("content_block")}>
                <Icon n="plus" s={13} />
                <span>{t("Content block")}</span>
              </button>
            </div>
          </div>
        )}

        {/* Top-left floating toolbar */}
        <div class="canvas-toolbar">
          <button
            type="button"
            class="btn-ghost btn-xs"
            onClick={() => openCreateBlock("system_block")}
            title={t("Add system block")}
          >
            <Icon n="plus" s={12} />
            <span>{t("System block")}</span>
          </button>
          <button
            type="button"
            class="btn-ghost btn-xs"
            onClick={() => openCreateBlock("content_block")}
            title={t("Add content block")}
          >
            <Icon n="plus" s={12} />
            <span>{t("Content block")}</span>
          </button>
          <span class="canvas-tb-sep" />
          <button type="button" class="btn-ghost btn-xs" onClick={() => void handleAutoLayout()} title={t("Auto layout")}>
            <Icon n="layout" s={12} />
            <span>{t("Auto layout")}</span>
          </button>
          <button type="button" class="btn-ghost btn-xs" onClick={() => fitView()} title={t("Fit view")}>
            <Icon n="expand" s={12} />
            <span>{t("Fit view")}</span>
          </button>
          <span class="canvas-tb-sep" />
          <button
            type="button"
            class="btn-icon btn-xs"
            onClick={() => zoomAround(1 / 1.18)}
            title={t("Zoom out")}
            aria-label={t("Zoom out")}
          >
            <Icon n="minus" s={12} />
          </button>
          <button
            type="button"
            class="btn-ghost btn-xs mono"
            title={t("Reset zoom")}
            onClick={() => setCam((c) => ({ ...c, scale: 1 }))}
          >
            {Math.round(cam.scale * 100)}%
          </button>
          <button
            type="button"
            class="btn-icon btn-xs"
            onClick={() => zoomAround(1.18)}
            title={t("Zoom in")}
            aria-label={t("Zoom in")}
          >
            <Icon n="plus" s={12} />
          </button>
          <button
            type="button"
            class="btn-icon btn-xs"
            onClick={() => void fetchGraph()}
            title={t("Refresh")}
            aria-label={t("Refresh")}
          >
            <Icon n="refresh" s={12} />
          </button>
        </div>

        {/* Selected edge action pill */}
        {selectedEdge && (
          <div class="canvas-edge-bar">
            <Icon n="link" s={13} />
            <span class="mono xs">
              {selectedEdge.edge_kind} (ord {selectedEdge.ord})
            </span>
            <button
              type="button"
              class="btn-danger btn-xs"
              disabled={isBusy}
              onClick={() => void handleDisconnectEdge(selectedEdge)}
            >
              {t("Disconnect edge")}
            </button>
            <button type="button" class="btn-icon btn-xs" onClick={() => setSelectedEdge(null)}>
              <Icon n="x" s={12} />
            </button>
          </div>
        )}

        {/* Multi-parent merge bar */}
        {mergeSelected.length > 0 && (
          <div class="canvas-merge-bar">
            <div class="canvas-merge-list">
              {mergeSelected.map((nid, i) => {
                const c = cardByHeadNode.get(nid);
                const label = c?.title || c?.user_preview?.slice(0, 22) || nid.slice(0, 12);
                return (
                  <span key={nid} class={`canvas-merge-chip ${i === 0 ? "is-primary" : ""}`}>
                    <span class="mono xs">{i === 0 ? t("Primary") : `#${i + 1}`}</span>
                    <span class="truncate">{label}</span>
                    {i > 0 && (
                      <button
                        type="button"
                        class="btn-icon btn-xs"
                        title={t("Move up (primary)")}
                        onClick={() => promoteMergeParent(nid)}
                      >
                        <Icon n="arrowUp" s={11} />
                      </button>
                    )}
                    <button
                      type="button"
                      class="btn-icon btn-xs"
                      onClick={() => toggleMergeSelect(nid)}
                    >
                      <Icon n="x" s={11} />
                    </button>
                  </span>
                );
              })}
            </div>
            <div class="row gap-1">
              <button
                type="button"
                class="btn-primary btn-xs"
                disabled={isBusy}
                onClick={() => {
                  setPromptText("");
                  setPromptModal({ parentNodeIds: [...mergeSelected] });
                }}
              >
                <Icon n="gitBranch" s={12} />
                <span>{t("Merge selected")} ({mergeSelected.length})</span>
              </button>
              <button type="button" class="btn-ghost btn-xs" onClick={() => setMergeSelected([])}>
                {t("Clear selection")}
              </button>
            </div>
          </div>
        )}

        {/* Contextual hint pill: shown only during active wire drag */}
        {wireDrag && (
          <div class="canvas-hint xs" role="status">
            {t("Drop on a card to connect, or release to follow up")}
          </div>
        )}
      </div>

      {/* Follow-up / Merge Prompt Modal */}
      <ModalDialog
        open={Boolean(promptModal)}
        onClose={() => !promptBusy && setPromptModal(null)}
        ariaLabel={promptModal && promptModal.parentNodeIds.length > 1 ? t("Merge branches") : t("Follow-up from this node")}
        className="modal modal-compact"
      >
        <div class="modal-head">
          <span class="modal-title">
            {promptModal && promptModal.parentNodeIds.length > 1
              ? t("Merge branches")
              : t("Follow-up from this node")}
          </span>
          <button type="button" class="btn-icon btn-xs" aria-label={t("Close")} onClick={() => setPromptModal(null)}>
            <Icon n="x" s={14} />
          </button>
        </div>
        <div class="modal-body">
          {promptModal && (
            <div class="tab-stack">
              <div class="canvas-modal-parents">
                {promptModal.parentNodeIds.map((nid, idx) => {
                  const c = cardByHeadNode.get(nid);
                  return (
                    <span
                      key={nid}
                      class={`pill ${idx === 0 ? "pill-running" : ""}`}
                      title={idx === 0 ? t("Primary parent (keeps prompt cache)") : t("Secondary parent")}
                    >
                      {idx === 0 ? t("Primary") : `${t("Secondary")} #${idx + 1}`} ·{" "}
                      <span class="mono">{c?.title || c?.user_preview?.slice(0, 22) || nid.slice(0, 10)}</span>
                    </span>
                  );
                })}
              </div>
              <textarea
                class="canvas-textarea"
                rows={4}
                autoFocus
                placeholder={t("Write your follow-up or merge prompt…")}
                value={promptText}
                onCompositionStart={ime.onCompositionStart}
                onCompositionEnd={ime.onCompositionEnd}
                onInput={(e) => setPromptText(e.currentTarget.value)}
                onKeyDown={(e) => {
                  if ((e.metaKey || e.ctrlKey) && e.key === "Enter" && !ime.isImeEnter(e)) {
                    e.preventDefault();
                    void submitPrompt(true);
                  }
                }}
              />
              <div class="row" style="justify-content:flex-end;gap:8px">
                <button
                  type="button"
                  class="btn-ghost btn-sm"
                  disabled={promptBusy || !promptText.trim()}
                  onClick={() => void submitPrompt(false)}
                >
                  {t("Queue only")}
                </button>
                <button
                  type="button"
                  class="btn-primary btn-sm"
                  disabled={promptBusy || !promptText.trim()}
                  onClick={() => void submitPrompt(true)}
                >
                  <Icon n="play" s={12} />
                  <span>{promptBusy ? t("Sending…") : t("Send & Run")}</span>
                </button>
              </div>
            </div>
          )}
        </div>
      </ModalDialog>

      {/* Create / Edit Static Block Modal */}
      <ModalDialog
        open={Boolean(blockModal)}
        onClose={() => !blockBusy && setBlockModal(null)}
        ariaLabel={blockModal?.mode === "edit" ? t("Edit block") : t("Add system block")}
        className="modal modal-compact"
      >
        <div class="modal-head">
          <span class="modal-title">
            {blockModal?.mode === "edit"
              ? t("Edit block")
              : blockModal?.kind === "system_block"
                ? t("Add system block")
                : t("Add content block")}
          </span>
          <button type="button" class="btn-icon btn-xs" onClick={() => setBlockModal(null)}>
            <Icon n="x" s={14} />
          </button>
        </div>
        <div class="modal-body">
          {blockModal && (
            <div class="tab-stack">
              <label class="field">
                <span>{t("Title (optional)")}</span>
                <input
                  type="text"
                  value={blockModal.title}
                  onInput={(e) =>
                    setBlockModal((prev) => (prev ? { ...prev, title: e.currentTarget.value } : prev))
                  }
                />
              </label>
              <label class="field">
                <span>{t("Block content")}</span>
                <textarea
                  class="canvas-textarea"
                  rows={8}
                  value={blockModal.text}
                  onInput={(e) =>
                    setBlockModal((prev) => (prev ? { ...prev, text: e.currentTarget.value } : prev))
                  }
                />
              </label>
              {blockModal.kind === "content_block" && (
                <div class="tab-stack" style="gap:6px">
                  <div class="row" style="justify-content:space-between;align-items:center">
                    <span class="small muted">{t("Attachments")} ({blockModal.attachments.length})</span>
                    <label class="btn-ghost btn-xs" style="cursor:pointer">
                      <Icon n="plus" s={12} />
                      <span>{blockUploading ? t("Uploading…") : t("Add media")}</span>
                      <input
                        type="file"
                        accept="image/*,audio/*,video/*"
                        multiple
                        style="display:none"
                        disabled={blockUploading}
                        onChange={(e) => {
                          void uploadBlockMedia(e.currentTarget.files);
                          e.currentTarget.value = "";
                        }}
                      />
                    </label>
                  </div>
                  {blockModal.attachments.length > 0 && (
                    <div class="row gap-1" style="flex-wrap:wrap">
                      {blockModal.attachments.map((att, idx) => (
                        <span key={`${att.attachment_id}-${idx}`} class="pill mono xs">
                          {att.type}:{att.attachment_id.slice(0, 12)}
                          <button
                            type="button"
                            class="btn-icon btn-xs"
                            onClick={() =>
                              setBlockModal((prev) =>
                                prev
                                  ? {
                                      ...prev,
                                      attachments: prev.attachments.filter((_, j) => j !== idx),
                                    }
                                  : prev
                              )
                            }
                          >
                            <Icon n="x" s={10} />
                          </button>
                        </span>
                      ))}
                    </div>
                  )}
                </div>
              )}
              <div class="row" style="justify-content:space-between;align-items:center;gap:8px">
                <div>
                  {blockModal.mode === "edit" && (
                    confirmDeleteBlock ? (
                      <InlineConfirm
                        confirmLabel={t("Delete")}
                        cancelLabel={t("Cancel")}
                        disabled={blockBusy}
                        onConfirm={() => void deleteBlockModal()}
                        onCancel={() => setConfirmDeleteBlock(false)}
                      />
                    ) : (
                      <button
                        type="button"
                        class="btn-ghost btn-sm"
                        disabled={blockBusy}
                        onClick={() => setConfirmDeleteBlock(true)}
                      >
                        <Icon n="trash" s={13} />
                        <span>{t("Delete")}</span>
                      </button>
                    )
                  )}
                </div>
                <div class="row gap-1">
                  <button type="button" class="btn-ghost btn-sm" onClick={() => setBlockModal(null)}>
                    {t("Cancel")}
                  </button>
                  <button
                    type="button"
                    class="btn-primary btn-sm"
                    disabled={blockBusy || blockUploading}
                    onClick={() => void saveBlockModal()}
                  >
                    {blockModal.mode === "create" ? t("Create") : t("Save")}
                  </button>
                </div>
              </div>
            </div>
          )}
        </div>
      </ModalDialog>

      {/* Turn Detail Modal (reuses Timeline component) */}
      <ModalDialog
        open={Boolean(detailCard)}
        onClose={() => setDetailCard(null)}
        ariaLabel={t("Turn details")}
        className="modal canvas-detail-modal"
      >
        <div class="modal-head">
          <div class="row gap-1 truncate">
            <span class="modal-title">{t("Turn details")}</span>
            {detailCard && (
              <span class="mono xs muted">{detailCard.head_node_id.slice(0, 14)}</span>
            )}
          </div>
          <div class="row gap-1">
            {detailCard && !isBusy && (
              <button
                type="button"
                class="btn-ghost btn-xs"
                onClick={() => {
                  const headId = detailCard.head_node_id;
                  setDetailCard(null);
                  setPromptText("");
                  setPromptModal({ parentNodeIds: [headId] });
                }}
              >
                <Icon n="plus" s={12} />
                <span>{t("Follow up")}</span>
              </button>
            )}
            {detailCard && (
              <button
                type="button"
                class="btn-ghost btn-xs"
                onClick={() => {
                  if (!isBusy && detailCard.head_node_id !== session.active_head) {
                    onPatchSession(session.id, { active_head: detailCard.head_node_id });
                  }
                  setDetailCard(null);
                  onOpenChat();
                }}
              >
                <Icon n="chat" s={12} />
                <span>{t("Chat")}</span>
              </button>
            )}
            <button type="button" class="btn-icon btn-xs" onClick={() => setDetailCard(null)}>
              <Icon n="x" s={14} />
            </button>
          </div>
        </div>
        <div class="modal-body canvas-detail-body">
          {detailLoading && <div class="muted" style="padding:16px">{t("Loading…")}</div>}
          {!detailLoading && detailErr && <div class="err-inline">{detailErr}</div>}
          {!detailLoading && !detailErr && detailItems.length === 0 && (
            <div class="muted" style="padding:16px">{t("No items in this turn.")}</div>
          )}
          {!detailLoading && !detailErr && detailItems.length > 0 && (
            <Timeline
              session={session}
              items={detailItems}
              hasMore={false}
              loadingMore={false}
              queuedIds={EMPTY_SET}
              liveDraft={detailIsLive}
              retryNotice={detailIsLive ? retryNotice : null}
              callsById={callsById}
              activeModel={activeModel}
              effortLabel={session.reasoning_effort}
              nodeNameById={nodeNameById}
              multiNode={multiNode}
              onLoadMore={NOOP}
              onWithdraw={NOOP}
            />
          )}
        </div>
      </ModalDialog>

      {/* Checkpoint Full Summary Modal */}
      <ModalDialog
        open={Boolean(checkpointCard)}
        onClose={() => setCheckpointCard(null)}
        ariaLabel={t("Checkpoint")}
        className="modal modal-compact"
      >
        <div class="modal-head">
          <span class="modal-title">{checkpointCard?.title || t("Checkpoint")}</span>
          <div class="row gap-1">
            <button
              type="button"
              class="btn-ghost btn-xs"
              onClick={() => {
                setCheckpointCard(null);
                onOpenChat();
              }}
            >
              <Icon n="chat" s={12} />
              <span>{t("Recall in chat")}</span>
            </button>
            <button type="button" class="btn-icon btn-xs" onClick={() => setCheckpointCard(null)}>
              <Icon n="x" s={14} />
            </button>
          </div>
        </div>
        <div class="modal-body">
          <pre class="code-box" style="white-space:pre-wrap;max-height:60vh;overflow:auto">
            {typeof checkpointCard?.payload?.summary === "string"
              ? checkpointCard.payload.summary
              : checkpointCard?.text_preview || "—"}
          </pre>
        </div>
      </ModalDialog>
    </div>
  );
}
