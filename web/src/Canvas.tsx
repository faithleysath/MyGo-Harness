import type { ComponentChildren, TargetedKeyboardEvent } from "preact";
import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import { apiFetch, errorMessage, formatCost, makeIdempotencyKey, scopedStorageKey } from "./api.ts";
import { ArtifactWorkbench } from "./ArtifactWorkbench.tsx";
import { CanvasSearchModal, CanvasTurnDetailModal, NodeCommentsModal } from "./CanvasModals.tsx";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { LiveNodeCard } from "./LiveNodeCard.tsx";
import type {
  BranchInfo,
  CanvasLinkView,
  CanvasNodeView,
  GlobalGraphView,
  GraphBranchPointer,
  GraphCardView,
  GraphEdgeView,
  GraphSearchResult,
  LlmCallInfo,
  ModelInfo,
  NodeKindDescriptor,
  RetryNotice,
} from "./types.ts";
import { ModalDialog, useImeGuard } from "./ui.tsx";

const CARD_W = 296;
const DRAFT_CARD_W = 324;
const MIN_SCALE = 0.16;
const MAX_SCALE = 2.2;
const LOD_ZOOM = 0.36;
const CULL_MARGIN = 400;

type PaletteKind = "note" | "artifact" | "table" | "attachment" | "draft_turn" | string;

interface LocalDraftNode {
  id: string;
  kind: "draft_turn";
  x: number;
  y: number;
  parentIds: string[]; // commit_ids
  nodeIds: string[]; // live canvas_node ids (cnd_*)
  title: string;
  text: string;
  runMode?: "continue" | "new" | null;
  createdAt: number;
}

interface WireDragState {
  fromType: "commit" | "live_node";
  fromId: string; // card_id or cnd_id
  fromCommitId?: string;
  startX: number;
  startY: number;
  curX: number;
  curY: number;
  targetId: string | null;
  targetType: "draft" | "live_node" | "commit" | null;
  dropState: "none" | "valid" | "invalid";
}

interface PaletteDragState {
  kind: PaletteKind;
  label: string;
  color?: string;
  pointerId: number;
  startX: number;
  startY: number;
  clientX: number;
  clientY: number;
  moved: boolean;
  targetCardId: string | null;
}

interface PendingArtifactDrop {
  x: number;
  y: number;
}

interface ArtifactStarter {
  type: "html" | "slides" | "markdown" | "svg";
  label: string;
  desc: string;
  title: string;
  entry: string;
  files: Record<string, string>;
}

const ARTIFACT_STARTERS: ArtifactStarter[] = [
  {
    type: "html",
    label: "Interactive HTML",
    desc: "Live sandboxed web page, app, or dashboard",
    title: "Interactive Page",
    entry: "index.html",
    files: {
      "index.html": `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>Interactive Page</title>
  <link rel="stylesheet" href="style.css" />
</head>
<body>
  <main class="hero">
    <span class="badge">LIVE ARTIFACT</span>
    <h1>Spatial Workspace</h1>
    <p>Edit code in Split view, toggle <strong>Pin Comment</strong> to annotate any element, or ask your Agent to iterate.</p>
    <div class="actions">
      <button id="cta" type="button">Clicks: 0</button>
    </div>
  </main>
  <script src="app.js"></script>
</body>
</html>`,
      "style.css": `*{box-sizing:border-box}
body{margin:0;min-height:100vh;display:grid;place-items:center;font-family:-apple-system,BlinkMacSystemFont,'Inter',sans-serif;background:linear-gradient(135deg,#f8fafc 0%,#eef2ff 100%);color:#0f172a;padding:24px}
.hero{max-width:520px;background:#fff;border:1px solid #e2e8f0;border-radius:16px;padding:32px;box-shadow:0 12px 36px rgba(15,23,42,.08)}
.badge{display:inline-block;padding:4px 10px;border-radius:999px;background:#eef2ff;color:#4f46e5;font-size:11px;font-weight:700;letter-spacing:.06em}
h1{margin:14px 0 10px;font-size:28px;line-height:1.15;letter-spacing:-.02em}
p{margin:0 0 22px;color:#475569;line-height:1.6;font-size:15px}
button{padding:10px 18px;border:none;border-radius:10px;background:#4f46e5;color:#fff;font-size:14px;font-weight:600;cursor:pointer;transition:transform .12s,background .12s}
button:hover{background:#4338ca;transform:translateY(-1px)}`,
      "app.js": `let count = 0;
const btn = document.getElementById('cta');
btn?.addEventListener('click', () => {
  count += 1;
  btn.textContent = 'Clicks: ' + count;
});`,
    },
  },
  {
    type: "slides",
    label: "Slides Deck",
    desc: "16:9 structured presentation deck (deck.json)",
    title: "Product Pitch Deck",
    entry: "deck.json",
    files: {
      "deck.json": JSON.stringify(
        {
          title: "Product Pitch Deck",
          slides: [
            {
              eyebrow: "INTRO",
              title: "Spatial AI Collaboration",
              subtitle: "Notes, Artifacts, and Agents on one infinite canvas.",
              bullets: [
                "Live WYSIWYG previews directly on canvas",
                "Anchored comments & one-click Agent iteration",
                "Local-first SQLite VFS synced across nodes",
              ],
            },
            {
              eyebrow: "ARCHITECTURE",
              title: "Mutable Workspace, Frozen History",
              bullets: [
                "Edit notes & artifacts freely without breaking LLM cache",
                "Zero-copy CoW forks for side-by-side A/B exploration",
                "Extensible plugin node kinds for real-world tools",
              ],
            },
          ],
        },
        null,
        2
      ),
    },
  },
  {
    type: "markdown",
    label: "Markdown Doc",
    desc: "Long-form article or RFC with paragraph comments",
    title: "Design Document",
    entry: "README.md",
    files: {
      "README.md": `# Design Document

## Goal
Describe what we are building and why it matters.

## Proposal
Outline key user flows, trade-offs, and milestones. Toggle **Pin Comment** in the Workbench to annotate any section for teammates or your Agent.

## Next Steps
- Gather feedback on open questions
- Prototype and compare A/B variants
`,
    },
  },
  {
    type: "svg",
    label: "SVG Graphic",
    desc: "Scalable vector diagram, logo, or architecture chart",
    title: "Vector Diagram",
    entry: "diagram.svg",
    files: {
      "diagram.svg": `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 480 240">
  <defs>
    <linearGradient id="g" x1="0" y1="0" x2="1" y2="1">
      <stop offset="0%" stop-color="#6366f1"/>
      <stop offset="100%" stop-color="#0ea5e9"/>
    </linearGradient>
  </defs>
  <rect width="480" height="240" rx="18" fill="#0f172a"/>
  <rect x="44" y="76" width="132" height="88" rx="14" fill="url(#g)"/>
  <text x="110" y="126" fill="#fff" font-family="system-ui" font-size="16" font-weight="700" text-anchor="middle">Canvas</text>
  <path d="M188 120 H292" stroke="#94a3b8" stroke-width="3" stroke-dasharray="6 5"/>
  <rect x="304" y="76" width="132" height="88" rx="14" fill="#1e293b" stroke="#6366f1" stroke-width="2"/>
  <text x="370" y="126" fill="#e2e8f0" font-family="system-ui" font-size="16" font-weight="700" text-anchor="middle">Agent</text>
</svg>`,
    },
  },
];

function estCardHeight(card: GraphCardView): number {
  if (card.kind === "turn") {
    const hasUser = Boolean(card.user_preview);
    const hasAsst = Boolean(card.assistant_preview);
    const steerH = (card.steers?.length || 0) * 44;
    return (hasUser && hasAsst ? 216 : 160) + steerH;
  }
  return 152;
}

function estDraftHeight(d: LocalDraftNode): number {
  const chipRows = Math.ceil((d.parentIds.length + d.nodeIds.length) / 2);
  return 216 + chipRows * 16;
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

  const level = new Map<string, number>();
  const queue: string[] = [];
  const remIn = new Map(inDegree);
  for (const c of cards) {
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
  for (const c of cards) {
    if (!level.has(c.card_id)) level.set(c.card_id, Math.max(0, c.depth));
  }

  const layers = new Map<number, GraphCardView[]>();
  for (const c of cards) {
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
  return result;
}

function loadSavedCamera(): { tx: number; ty: number; scale: number } | null {
  try {
    const raw = localStorage.getItem(scopedStorageKey("mygo_canvas_cam_v7"));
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
    const raw = localStorage.getItem(scopedStorageKey("mygo_canvas_drafts_v7"));
    if (!raw) return [];
    const arr = JSON.parse(raw);
    if (Array.isArray(arr)) {
      return arr
        .filter((d) => d && d.kind === "draft_turn")
        .map((d) => ({ ...d, parentIds: Array.isArray(d.parentIds) ? d.parentIds : [], nodeIds: Array.isArray(d.nodeIds) ? d.nodeIds : [] }));
    }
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
  hasModels: boolean;
  theme: "light" | "dark";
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
  onOpenModels: () => void;
  onOpenSkillsModal: (tab?: "skills" | "vfs", skillName?: string | null) => void;
  onRefreshGraph: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}

export function CanvasView({
  activeBranch,
  hasModels,
  theme,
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
  onOpenModels,
  onOpenSkillsModal,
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
  const [cam, setCam] = useState(() => savedCam ?? { tx: 220, ty: 80, scale: 0.94 });
  const camRef = useRef(cam);
  camRef.current = cam;
  const didInitialFitRef = useRef(Boolean(savedCam));
  const saveCamTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  // Local spatial QA Drafts
  const [drafts, setDrafts] = useState<LocalDraftNode[]>(() => loadSavedDrafts());
  const draftsRef = useRef(drafts);
  draftsRef.current = drafts;

  useEffect(() => {
    try {
      localStorage.setItem(scopedStorageKey("mygo_canvas_drafts_v7"), JSON.stringify(drafts));
    } catch {}
  }, [drafts]);

  const [runningDraftIds, setRunningDraftIds] = useState<Record<string, boolean>>({});
  const [workbenchNodeId, setWorkbenchNodeId] = useState<string | null>(null);
  const [commentsNode, setCommentsNode] = useState<CanvasNodeView | null>(null);
  const [pendingArtifactDrop, setPendingArtifactDrop] = useState<PendingArtifactDrop | null>(null);

  // Drag position / resize overrides & measured heights
  const [localPos, setLocalPos] = useState<Record<string, { x: number; y: number }>>({});
  const [livePos, setLivePos] = useState<Record<string, { x: number; y: number }>>({});
  const [liveSize, setLiveSize] = useState<Record<string, { w: number; h: number }>>({});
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
    kind: "commit" | "draft" | "live_node";
    startClientX: number;
    startClientY: number;
    origX: number;
    origY: number;
    moved: boolean;
    altClonePending: boolean;
  } | null>(null);
  const resizeDragRef = useRef<{
    pointerId: number;
    nodeId: string;
    startClientX: number;
    startClientY: number;
    origW: number;
    origH: number;
    origX: number;
    origY: number;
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
    | { kind: "draft_commit"; draftId: string; parentCommitId: string; ord: number }
    | { kind: "draft_node"; draftId: string; nodeId: string }
    | { kind: "canvas_link"; link: CanvasLinkView }
    | null
  >(null);
  const [detailCard, setDetailCard] = useState<GraphCardView | null>(null);

  // Persist camera
  useEffect(() => {
    if (saveCamTimerRef.current) clearTimeout(saveCamTimerRef.current);
    saveCamTimerRef.current = setTimeout(() => {
      try {
        localStorage.setItem(scopedStorageKey("mygo_canvas_cam_v7"), JSON.stringify(cam));
      } catch {}
    }, 150);
    return () => {
      if (saveCamTimerRef.current) clearTimeout(saveCamTimerRef.current);
    };
  }, [cam]);

  useEffect(() => () => {
    if (measureRafRef.current) cancelAnimationFrame(measureRafRef.current);
  }, []);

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
  const liveNodes = graph?.live_nodes ?? [];
  const canvasLinks = graph?.canvas_links ?? [];
  const nodeEdges = graph?.node_edges ?? [];
  const nodeKinds = graph?.node_kinds ?? [];

  const descriptorByKind = useMemo(
    () => new Map<string, NodeKindDescriptor>(nodeKinds.map((k) => [k.kind, k])),
    [nodeKinds]
  );
  const pluginKinds = useMemo(() => nodeKinds.filter((k) => !k.builtin), [nodeKinds]);

  const cardById = useMemo(() => new Map(cards.map((c) => [c.card_id, c])), [cards]);
  const liveNodeById = useMemo(() => new Map(liveNodes.map((n) => [n.id, n])), [liveNodes]);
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

  const getLivePos = useCallback(
    (n: CanvasNodeView) => livePos[n.id] ?? { x: n.layout?.x ?? 0, y: n.layout?.y ?? 0 },
    [livePos]
  );

  const getLiveSize = useCallback(
    (n: CanvasNodeView) => {
      if (liveSize[n.id]) return liveSize[n.id];
      const d = descriptorByKind.get(n.kind);
      return {
        w: Math.max(240, n.layout?.w || d?.default_w || 340),
        h: Math.max(160, n.layout?.h || d?.default_h || 240),
      };
    },
    [liveSize, descriptorByKind]
  );

  const getHeight = useCallback((id: string, fallback: number) => cardHeightsRef.current.get(id) ?? fallback, []);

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
      for (const n of liveNodes) taken.push(getLivePos(n));
      for (const d of draftsRef.current) taken.push({ x: d.x, y: d.y });
      for (let attempt = 0; attempt < 24; attempt += 1) {
        const hit = taken.some((p) => Math.abs(p.x - x) < 42 && Math.abs(p.y - y) < 42);
        if (!hit) break;
        x += 36;
        y += 36;
      }
      return { x, y };
    },
    [cards, liveNodes, getServerPos, getLivePos]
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
    (targetCards?: GraphCardView[], targetLive?: CanvasNodeView[]) => {
      const list = targetCards ?? cards;
      const lives = targetLive ?? liveNodes;
      const el = viewportRef.current;
      const vw = el?.clientWidth || vpSize.w;
      const vh = el?.clientHeight || vpSize.h;
      if (list.length === 0 && lives.length === 0 && draftsRef.current.length === 0) {
        setCam({ tx: vw / 2 - 180, ty: 100, scale: 1 });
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
      for (const n of lives) {
        const p = getLivePos(n);
        const s = getLiveSize(n);
        const h = cardHeightsRef.current.get(n.id) ?? s.h;
        minX = Math.min(minX, p.x);
        minY = Math.min(minY, p.y);
        maxX = Math.max(maxX, p.x + s.w);
        maxY = Math.max(maxY, p.y + h);
      }
      for (const d of draftsRef.current) {
        const h = cardHeightsRef.current.get(d.id) ?? estDraftHeight(d);
        minX = Math.min(minX, d.x);
        minY = Math.min(minY, d.y);
        maxX = Math.max(maxX, d.x + DRAFT_CARD_W);
        maxY = Math.max(maxY, d.y + h);
      }
      const padLeft = 168;
      const padRight = 104;
      const padY = 84;
      const availW = Math.max(240, vw - padLeft - padRight);
      const availH = Math.max(200, vh - padY * 2);
      const bw = Math.max(CARD_W, maxX - minX);
      const bh = Math.max(180, maxY - minY);
      const s = Math.max(MIN_SCALE, Math.min(1.0, Math.min(availW / bw, availH / bh)));
      const tx = padLeft + (availW - bw * s) / 2 - minX * s;
      const ty = padY + (availH - bh * s) / 2 - minY * s;
      setCam({ tx, ty, scale: Number(s.toFixed(3)) });
    },
    [cards, liveNodes, edges, autoLayoutMap, localPos, getLivePos, getLiveSize, vpSize.h, vpSize.w]
  );

  useEffect(() => {
    if (!graph || didInitialFitRef.current) return;
    didInitialFitRef.current = true;
    fitView(graph.cards, graph.live_nodes || []);
  }, [graph, fitView]);

  const flyToPosition = useCallback(
    (x: number, y: number, w = CARD_W, h = 180, highlightId?: string) => {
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

  const flyToAny = useCallback(
    (id: string) => {
      const ln = liveNodeById.get(id);
      if (ln) {
        const p = getLivePos(ln);
        const s = getLiveSize(ln);
        flyToPosition(p.x, p.y, s.w, getHeight(ln.id, s.h), ln.id);
        return;
      }
      const c = cardById.get(id);
      if (c) {
        const p = getServerPos(c);
        flyToPosition(p.x, p.y, CARD_W, getHeight(c.card_id, estCardHeight(c)), c.card_id);
        return;
      }
      const d = draftsRef.current.find((x) => x.id === id);
      if (d) {
        flyToPosition(d.x, d.y, DRAFT_CARD_W, getHeight(d.id, estDraftHeight(d)), d.id);
      }
    },
    [liveNodeById, cardById, getLivePos, getLiveSize, getServerPos, getHeight, flyToPosition]
  );

  const focusActiveBranch = useCallback(() => {
    if (!activeBranch) {
      fitView();
      return;
    }
    const ptr = graphBranches.find((b) => b.id === activeBranch.id);
    const headCardId =
      ptr?.head_card_id || (activeBranch.head_commit_id ? cardByCommitId.get(activeBranch.head_commit_id)?.card_id : null);
    if (headCardId) flyToAny(headCardId);
    else fitView();
  }, [activeBranch, graphBranches, cardByCommitId, flyToAny, fitView]);

  const persistCommitLayout = useCallback(
    async (entries: Array<{ commit_id: string; x: number; y: number }>, silent = true) => {
      if (entries.length === 0) return;
      try {
        await apiFetch("/graph/layout", { method: "PATCH", body: { layouts: entries } });
        if (!silent) onToast(t("Layout updated"), "ok");
      } catch (e) {
        onToast(errorMessage(e), "danger");
      }
    },
    [onToast, t]
  );

  const persistLiveNodeLayout = useCallback(
    async (layouts: Array<{ id: string; x: number; y: number; w?: number; h?: number }>) => {
      if (layouts.length === 0) return;
      try {
        await apiFetch("/canvas/nodes/layout", { method: "PATCH", body: { layouts } });
      } catch (e) {
        onToast(errorMessage(e), "danger");
      }
    },
    [onToast]
  );

  const handleAutoLayout = useCallback(async () => {
    if (!graph) return;
    const posMap = computeAutoLayout(graph.cards, graph.edges);
    const nextLocal: Record<string, { x: number; y: number }> = {};
    const payload: Array<{ commit_id: string; x: number; y: number }> = [];
    let minCommitX = 0;
    for (const [cid, pos] of posMap.entries()) {
      const card = cardById.get(cid);
      nextLocal[cid] = pos;
      minCommitX = Math.min(minCommitX, pos.x);
      payload.push({ commit_id: card?.root_commit_id || cid, x: pos.x, y: pos.y });
    }
    setLocalPos(nextLocal);
    if (payload.length > 0) await persistCommitLayout(payload, false);

    // Arrange live nodes neatly on the left shelf if there are commits, or in a clean grid otherwise
    const livePayload: Array<{ id: string; x: number; y: number }> = [];
    const nextLive: Record<string, { x: number; y: number }> = {};
    if (liveNodes.length > 0) {
      const startX = payload.length > 0 ? minCommitX - 480 : 0;
      const cols = payload.length > 0 ? 1 : Math.min(3, liveNodes.length);
      liveNodes.forEach((n, i) => {
        const col = i % cols;
        const row = Math.floor(i / cols);
        const x = Math.round(startX + col * 460);
        const y = Math.round(row * 340);
        nextLive[n.id] = { x, y };
        livePayload.push({ id: n.id, x, y });
      });
      setLivePos(nextLive);
      await persistLiveNodeLayout(livePayload);
    }
    onRefreshGraph();
    setTimeout(() => fitView(), 60);
  }, [graph, cardById, liveNodes, persistCommitLayout, persistLiveNodeLayout, onRefreshGraph, fitView]);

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

  const focusCardField = useCallback((cardId: string, selector: string) => {
    requestAnimationFrame(() => {
      const el = viewportRef.current?.querySelector<HTMLElement>(
        `[data-card-id="${CSS.escape(cardId)}"] ${selector}`
      );
      el?.focus({ preventScroll: true });
    });
  }, []);

  // Spawn Draft QA immediately
  const spawnDraftTurn = useCallback(
    (
      parentIds: string[],
      nodeIds: string[],
      worldPos: { x: number; y: number },
      initialPrompt = "",
      runMode: "continue" | "new" | null = null
    ) => {
      const pos = findFreePos(worldPos.x, worldPos.y);
      const id = nextDraftId();
      const firstLine = initialPrompt.trim().split("\n")[0] || "";
      const next: LocalDraftNode = {
        id,
        kind: "draft_turn",
        x: pos.x,
        y: pos.y,
        parentIds: [...parentIds],
        nodeIds: [...nodeIds],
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

  // Create a live canvas node immediately via POST /canvas/nodes
  const createLiveNodeAt = useCallback(
    async (
      kind: string,
      worldPos: { x: number; y: number },
      opts?: { title?: string; data?: Record<string, unknown>; files?: Record<string, string>; openWorkbench?: boolean }
    ) => {
      const pos = findFreePos(worldPos.x, worldPos.y);
      const desc = descriptorByKind.get(kind);
      let title = opts?.title;
      let data: Record<string, unknown> = opts?.data ? { ...opts.data } : {};
      if (!title) {
        if (kind === "note") {
          title = t("Untitled Note");
          data = { markdown: "# New Note\n\nWrite thoughts, specs, or meeting notes here. Double-click to edit." };
        } else if (kind === "table") {
          title = t("Data Table");
          data = { columns: ["Item", "Status", "Owner"], rows: [["Canvas Workbench", "In Progress", "You"], ["Skills & VFS", "Done", "Agent"]] };
        } else if (kind === "attachment") {
          title = t("Attachment");
          data = {};
        } else {
          title = desc?.label || kind;
          // Populate default fields from plugin schema if present
          const fields = Array.isArray(desc?.schema?.fields)
            ? (desc?.schema?.fields as Array<{ key?: string; default?: unknown }>)
            : [];
          for (const f of fields) {
            if (f.key && f.default !== undefined && !(f.key in data)) {
              data[f.key] = f.default;
            }
          }
        }
      }
      try {
        const created = await apiFetch<CanvasNodeView>("/canvas/nodes", {
          method: "POST",
          body: {
            kind,
            title,
            data,
            x: pos.x,
            y: pos.y,
            w: desc?.default_w,
            h: desc?.default_h,
            files: opts?.files || {},
          },
        });
        onRefreshGraph();
        if (opts?.openWorkbench) {
          setWorkbenchNodeId(created.id);
        }
        return created;
      } catch (e) {
        onToast(errorMessage(e), "danger");
        return null;
      }
    },
    [findFreePos, descriptorByKind, onRefreshGraph, onToast, t]
  );

  // Spawn from left draggable node rail
  const spawnPaletteNode = useCallback(
    (kind: PaletteKind, worldPos: { x: number; y: number }, dropTargetCardId: string | null) => {
      if (kind === "draft_turn") {
        const targetCommit = dropTargetCardId ? cardById.get(dropTargetCardId) : undefined;
        const targetLive = dropTargetCardId ? liveNodeById.get(dropTargetCardId) : undefined;
        spawnDraftTurn(
          targetCommit ? [targetCommit.head_commit_id] : [],
          targetLive ? [targetLive.id] : [],
          worldPos
        );
        return;
      }
      if (kind === "artifact") {
        setPendingArtifactDrop({ x: Math.round(worldPos.x), y: Math.round(worldPos.y) });
        return;
      }
      void createLiveNodeAt(kind, worldPos);
    },
    [cardById, liveNodeById, spawnDraftTurn, createLiveNodeAt]
  );

  const handlePickArtifactStarter = async (starter: ArtifactStarter) => {
    const drop = pendingArtifactDrop || { x: 120, y: 120 };
    setPendingArtifactDrop(null);
    const created = await createLiveNodeAt("artifact", drop, {
      title: starter.title,
      data: { artifact_type: starter.type, entry: starter.entry },
      files: starter.files,
      openWorkbench: false,
    });
    if (created) {
      onToast(`${t("Created artifact")}: ${created.title}`, "ok");
    }
  };

  const handleForkArtifactNode = useCallback(
    async (node: CanvasNodeView) => {
      try {
        const s = getLiveSize(node);
        const forked = await apiFetch<CanvasNodeView>(`/canvas/nodes/${encodeURIComponent(node.id)}/fork`, {
          method: "POST",
          body: {
            title: `${node.title} (B)`,
            copy_comments: true,
            offset_x: Math.round(s.w + 48),
            offset_y: 0,
          },
        });
        onRefreshGraph();
        onToast(t("Forked CoW variant side-by-side"), "ok");
        flyToPosition(forked.layout.x, forked.layout.y, forked.layout.w, forked.layout.h, forked.id);
      } catch (e) {
        onToast(errorMessage(e), "danger");
      }
    },
    [getLiveSize, onRefreshGraph, onToast, flyToPosition, t]
  );

  const handleDeleteLiveNode = useCallback(
    async (node: CanvasNodeView) => {
      try {
        await apiFetch(`/canvas/nodes/${encodeURIComponent(node.id)}`, { method: "DELETE" });
        setDrafts((prev) =>
          prev.map((d) => ({ ...d, nodeIds: d.nodeIds.filter((nid) => nid !== node.id) }))
        );
        if (workbenchNodeId === node.id) setWorkbenchNodeId(null);
        if (commentsNode?.id === node.id) setCommentsNode(null);
        onRefreshGraph();
        onToast(t("Node deleted"), "ok");
      } catch (e) {
        onToast(errorMessage(e), "danger");
      }
    },
    [workbenchNodeId, commentsNode, onRefreshGraph, onToast, t]
  );

  const resolveDraftRunTarget = useCallback(
    (d: LocalDraftNode): { canContinue: boolean; branch: GraphBranchPointer | null; effectiveMode: "continue" | "new" } => {
      const p1 = d.parentIds[0];
      if (!p1) return { canContinue: false, branch: null, effectiveMode: "new" };
      const br = branchByHeadCommit.get(p1) || null;
      const canContinue = Boolean(br && (br.status === "idle" || br.status === "paused"));
      const effectiveMode: "continue" | "new" = canContinue && d.runMode !== "new" ? "continue" : "new";
      return { canContinue, branch: br, effectiveMode };
    },
    [branchByHeadCommit]
  );

  const handleRunDraftTurn = useCallback(
    async (draftId: string) => {
      const d = draftsRef.current.find((x) => x.id === draftId);
      if (!d || runningDraftIds[draftId]) return;
      if (!hasModels) {
        onToast(t("Add an AI model in Settings to run QA cards"), "default");
        onOpenModels();
        return;
      }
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
          const created = await onCreateBranch({ title: shortTitle, select: false });
          if (!created) return;
          targetBranchId = created.id;
        }

        await apiFetch(`/branches/${encodeURIComponent(targetBranchId)}/turns`, {
          method: "POST",
          headers: { "Idempotency-Key": makeIdempotencyKey() },
          body: {
            content: [{ type: "text", text: promptText }],
            parent_ids: d.parentIds,
            node_ids: d.nodeIds,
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
    [runningDraftIds, hasModels, onOpenModels, resolveDraftRunTarget, onCreateBranch, runNode, onSelectBranch, onRefreshGraph, onToast, focusCardField, t]
  );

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

  const duplicateTurnOrDraftAt = useCallback(
    (origId: string, kind: "commit" | "draft", pos: { x: number; y: number }): { id: string; kind: "draft" } | null => {
      if (kind === "draft") {
        const orig = draftsRef.current.find((d) => d.id === origId);
        if (!orig) return null;
        const newId = nextDraftId();
        setDrafts((prev) => [
          ...prev,
          { ...orig, id: newId, x: pos.x, y: pos.y, parentIds: [...orig.parentIds], nodeIds: [...orig.nodeIds], createdAt: Date.now() },
        ]);
        onToast(t("Duplicated draft node"), "ok");
        return { id: newId, kind: "draft" };
      }
      const orig = cardById.get(origId);
      if (!orig || orig.kind !== "turn") return null;
      const parents = incomingParentCommitIds.get(orig.card_id) || [];
      const linkedLive = nodeEdges.filter((e) => e.to_card_id === orig.card_id).map((e) => e.from_node_id);
      const newId = nextDraftId();
      setDrafts((prev) => [
        ...prev,
        {
          id: newId,
          kind: "draft_turn",
          x: pos.x,
          y: pos.y,
          parentIds: [...parents],
          nodeIds: [...new Set(linkedLive)],
          title: orig.title || t("Draft QA"),
          text: orig.user_preview || "",
          runMode: "new",
          createdAt: Date.now(),
        },
      ]);
      onToast(t("Duplicated as editable QA draft (same parents)"), "ok");
      return { id: newId, kind: "draft" };
    },
    [cardById, incomingParentCommitIds, nodeEdges, onToast, t]
  );

  // Keyboard shortcuts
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

  const onViewportWheel = (e: WheelEvent) => {
    const target = e.target as HTMLElement | null;
    if (target?.closest("textarea, .live-note-rendered, .live-table-scroll") && !e.ctrlKey && !e.metaKey) {
      const box = target.closest("textarea, .live-note-rendered, .live-table-scroll") as HTMLElement;
      if (box.scrollHeight > box.clientHeight + 2) return;
    }
    e.preventDefault();
    if (e.ctrlKey || e.metaKey) {
      const factor = Math.exp(-e.deltaY * (e.ctrlKey ? 0.01 : 0.003));
      zoomAround(factor, e.clientX, e.clientY);
    } else {
      setCam((c) => ({ ...c, tx: c.tx - e.deltaX, ty: c.ty - e.deltaY }));
    }
  };

  const hitTestAny = useCallback(
    (wx: number, wy: number, excludeId?: string): { id: string; type: "draft" | "live_node" | "commit" } | null => {
      for (const d of draftsRef.current) {
        if (d.id === excludeId) continue;
        const h = getHeight(d.id, estDraftHeight(d));
        if (wx >= d.x - 16 && wx <= d.x + DRAFT_CARD_W + 16 && wy >= d.y - 16 && wy <= d.y + h + 16) {
          return { id: d.id, type: "draft" };
        }
      }
      for (const n of liveNodes) {
        if (n.id === excludeId) continue;
        const p = getLivePos(n);
        const s = getLiveSize(n);
        const h = getHeight(n.id, s.h);
        if (wx >= p.x - 16 && wx <= p.x + s.w + 16 && wy >= p.y - 16 && wy <= p.y + h + 16) {
          return { id: n.id, type: "live_node" };
        }
      }
      for (const c of cards) {
        if (c.card_id === excludeId) continue;
        const p = getServerPos(c);
        const h = getHeight(c.card_id, estCardHeight(c));
        if (wx >= p.x - 16 && wx <= p.x + CARD_W + 16 && wy >= p.y - 16 && wy <= p.y + h + 16) {
          return { id: c.card_id, type: "commit" };
        }
      }
      return null;
    },
    [liveNodes, cards, getLivePos, getLiveSize, getServerPos, getHeight]
  );

  const onViewportPointerDown = (e: PointerEvent) => {
    if (e.button !== 0 && e.button !== 1) return;
    const target = e.target as HTMLElement | null;
    if (!spaceHeldRef.current && target?.closest(".canvas-card, .node-dock, .canvas-controls, .canvas-edge-bar, .canvas-empty-actions")) {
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

    if (resizeDragRef.current && resizeDragRef.current.pointerId === e.pointerId) {
      const r = resizeDragRef.current;
      const dx = (e.clientX - r.startClientX) / camRef.current.scale;
      const dy = (e.clientY - r.startClientY) / camRef.current.scale;
      const nw = Math.max(240, Math.min(960, Math.round(r.origW + dx)));
      const nh = Math.max(160, Math.min(820, Math.round(r.origH + dy)));
      setLiveSize((prev) => ({ ...prev, [r.nodeId]: { w: nw, h: nh } }));
      return;
    }

    if (cardDragRef.current && cardDragRef.current.pointerId === e.pointerId) {
      const drag = cardDragRef.current;
      const dx = (e.clientX - drag.startClientX) / camRef.current.scale;
      const dy = (e.clientY - drag.startClientY) / camRef.current.scale;
      if (!drag.moved && Math.hypot(dx, dy) > 3) {
        drag.moved = true;
        if (drag.altClonePending && drag.kind !== "live_node") {
          drag.altClonePending = false;
          const dup = duplicateTurnOrDraftAt(drag.id, drag.kind, { x: drag.origX, y: drag.origY });
          if (dup) {
            drag.id = dup.id;
            drag.kind = "draft";
          }
        }
        setDraggingId(drag.id);
      }
      if (drag.moved) {
        const nx = Math.round(drag.origX + dx);
        const ny = Math.round(drag.origY + dy);
        if (drag.kind === "draft") {
          setDrafts((prev) => prev.map((d) => (d.id === drag.id ? { ...d, x: nx, y: ny } : d)));
        } else if (drag.kind === "live_node") {
          setLivePos((prev) => ({ ...prev, [drag.id]: { x: nx, y: ny } }));
        } else {
          setLocalPos((prev) => ({ ...prev, [drag.id]: { x: nx, y: ny } }));
        }
      }
      return;
    }

    if (wireDragRef.current) {
      const wd = wireDragRef.current;
      const world = screenToWorld(e.clientX, e.clientY);
      const hit = hitTestAny(world.x, world.y, wd.fromId);
      let dropState: WireDragState["dropState"] = "none";
      let targetId: string | null = null;
      let targetType: WireDragState["targetType"] = null;
      if (hit) {
        targetId = hit.id;
        targetType = hit.type;
        if (hit.type === "draft") {
          dropState = "valid";
        } else if (hit.type === "live_node" && wd.fromType === "live_node") {
          dropState = "valid";
        } else {
          dropState = "invalid";
        }
      }
      setWireDrag((prev) => (prev ? { ...prev, curX: world.x, curY: world.y, targetId, targetType, dropState } : null));
      return;
    }

    if (paletteDragRef.current && paletteDragRef.current.pointerId === e.pointerId) {
      const pd = paletteDragRef.current;
      const moved = pd.moved || Math.hypot(e.clientX - pd.startX, e.clientY - pd.startY) > 6;
      const world = screenToWorld(e.clientX, e.clientY);
      const hit = moved && pd.kind === "draft_turn" ? hitTestAny(world.x, world.y) : null;
      const targetCardId = hit && hit.type !== "draft" ? hit.id : null;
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

    if (resizeDragRef.current && resizeDragRef.current.pointerId === e.pointerId) {
      const r = resizeDragRef.current;
      resizeDragRef.current = null;
      const dx = (e.clientX - r.startClientX) / camRef.current.scale;
      const dy = (e.clientY - r.startClientY) / camRef.current.scale;
      const nw = Math.max(240, Math.min(960, Math.round(r.origW + dx)));
      const nh = Math.max(160, Math.min(820, Math.round(r.origH + dy)));
      void persistLiveNodeLayout([{ id: r.nodeId, x: r.origX, y: r.origY, w: nw, h: nh }]);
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
        const dx = (e.clientX - drag.startClientX) / camRef.current.scale;
        const dy = (e.clientY - drag.startClientY) / camRef.current.scale;
        const nx = Math.round(drag.origX + dx);
        const ny = Math.round(drag.origY + dy);
        if (drag.kind === "commit") {
          const card = cardById.get(drag.id);
          if (card) void persistCommitLayout([{ commit_id: card.root_commit_id, x: nx, y: ny }], true);
        } else if (drag.kind === "live_node") {
          const n = liveNodeById.get(drag.id);
          if (n) {
            const s = getLiveSize(n);
            void persistLiveNodeLayout([{ id: n.id, x: nx, y: ny, w: s.w, h: s.h }]);
          }
        }
      }
      return;
    }

    if (wireDragRef.current) {
      const wd = wireDragRef.current;
      setWireDrag(null);

      if (!wd.targetId) {
        // Released on blank canvas -> immediately spawn Draft QA!
        if (wd.fromType === "live_node") {
          spawnDraftTurn([], [wd.fromId], { x: wd.curX - DRAFT_CARD_W / 2, y: wd.curY - 12 });
        } else if (wd.fromCommitId) {
          spawnDraftTurn([wd.fromCommitId], [], { x: wd.curX - DRAFT_CARD_W / 2, y: wd.curY - 12 });
        }
        return;
      }

      if (wd.targetType === "draft") {
        const targetDraft = draftsRef.current.find((d) => d.id === wd.targetId);
        if (!targetDraft) return;
        if (wd.fromType === "live_node") {
          if (targetDraft.nodeIds.includes(wd.fromId)) {
            onToast(t("Node already attached to this QA draft"), "default");
            return;
          }
          setDrafts((prev) =>
            prev.map((d) => (d.id === targetDraft.id ? { ...d, nodeIds: [...d.nodeIds, wd.fromId] } : d))
          );
          onToast(t("Attached live node to QA draft"), "ok");
        } else if (wd.fromCommitId) {
          if (targetDraft.parentIds.includes(wd.fromCommitId)) {
            onToast(t("Already connected to this QA draft"), "default");
            return;
          }
          setDrafts((prev) =>
            prev.map((d) =>
              d.id === targetDraft.id ? { ...d, parentIds: [...d.parentIds, wd.fromCommitId!] } : d
            )
          );
          onToast(t("Connected parent to QA draft"), "ok");
        }
        return;
      }

      if (wd.targetType === "live_node" && wd.fromType === "live_node") {
        try {
          await apiFetch("/canvas/links", {
            method: "PUT",
            body: { from_id: wd.fromId, to_id: wd.targetId, label: "" },
          });
          onRefreshGraph();
          onToast(t("Linked canvas nodes"), "ok");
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
          spawnPaletteNode(pd.kind, { x: world.x - 160, y: world.y - 24 }, pd.targetCardId);
        }
      } else if (rect) {
        const world = screenToWorld(rect.left + rect.width / 2, rect.top + rect.height / 2);
        spawnPaletteNode(pd.kind, { x: world.x - 160, y: world.y - 90 }, null);
      }
    }
  };

  const startCardDrag = (
    e: PointerEvent,
    id: string,
    kind: "commit" | "draft" | "live_node",
    pos: { x: number; y: number }
  ) => {
    if (e.button !== 0 || spaceHeldRef.current) return;
    const target = e.target as HTMLElement | null;
    if (target?.closest("button, input, textarea, select, .canvas-port, .head-ribbon, .canvas-resize-handle")) return;
    const onHandle = Boolean(target?.closest("[data-drag-handle]"));
    const onAltBody = e.altKey && Boolean(target?.closest(".canvas-card-body:not(.is-interactive)"));
    if (!onHandle && !onAltBody) return;
    e.stopPropagation();
    cardDragRef.current = {
      pointerId: e.pointerId,
      id,
      kind,
      startClientX: e.clientX,
      startClientY: e.clientY,
      origX: pos.x,
      origY: pos.y,
      moved: false,
      altClonePending: Boolean(e.altKey),
    };
    viewportRef.current?.setPointerCapture(e.pointerId);
  };

  const startLiveResize = (e: PointerEvent, n: CanvasNodeView) => {
    if (e.button !== 0) return;
    e.stopPropagation();
    const p = getLivePos(n);
    const s = getLiveSize(n);
    resizeDragRef.current = {
      pointerId: e.pointerId,
      nodeId: n.id,
      startClientX: e.clientX,
      startClientY: e.clientY,
      origW: s.w,
      origH: s.h,
      origX: p.x,
      origY: p.y,
    };
    viewportRef.current?.setPointerCapture(e.pointerId);
  };

  const startWireFromCommit = (e: PointerEvent, card: GraphCardView) => {
    if (e.button !== 0) return;
    e.stopPropagation();
    const pos = getServerPos(card);
    const h = getHeight(card.card_id, estCardHeight(card));
    setWireDrag({
      fromType: "commit",
      fromId: card.card_id,
      fromCommitId: card.head_commit_id,
      startX: pos.x + CARD_W / 2,
      startY: pos.y + h,
      curX: pos.x + CARD_W / 2,
      curY: pos.y + h + 28,
      targetId: null,
      targetType: null,
      dropState: "none",
    });
    viewportRef.current?.setPointerCapture(e.pointerId);
  };

  const startWireFromLiveNode = (e: PointerEvent, node: CanvasNodeView) => {
    if (e.button !== 0) return;
    e.stopPropagation();
    const pos = getLivePos(node);
    const s = getLiveSize(node);
    const h = getHeight(node.id, s.h);
    setWireDrag({
      fromType: "live_node",
      fromId: node.id,
      startX: pos.x + s.w / 2,
      startY: pos.y + h,
      curX: pos.x + s.w / 2,
      curY: pos.y + h + 28,
      targetId: null,
      targetType: null,
      dropState: "none",
    });
    viewportRef.current?.setPointerCapture(e.pointerId);
  };

  const startPaletteDrag = (e: PointerEvent, kind: PaletteKind, label: string, color?: string) => {
    if (e.button !== 0) return;
    e.stopPropagation();
    setPaletteDrag({
      kind,
      label,
      color,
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
      if (draggingId === c.card_id) {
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
  }, [cards, draggingId, getServerPos, getHeight, visBounds]);

  const visibleLiveNodes = useMemo(() => {
    return liveNodes.filter((n) => {
      if (draggingId === n.id) return true;
      const p = getLivePos(n);
      const s = getLiveSize(n);
      const h = getHeight(n.id, s.h);
      return p.x + s.w >= visBounds.minX && p.x <= visBounds.maxX && p.y + h >= visBounds.minY && p.y <= visBounds.maxY;
    });
  }, [liveNodes, draggingId, getLivePos, getLiveSize, getHeight, visBounds]);

  const visibleDrafts = useMemo(() => {
    return drafts.filter((d) => {
      if (draggingId === d.id) return true;
      const h = getHeight(d.id, estDraftHeight(d));
      return d.x + DRAFT_CARD_W >= visBounds.minX && d.x <= visBounds.maxX && d.y + h >= visBounds.minY && d.y <= visBounds.maxY;
    });
  }, [drafts, draggingId, getHeight, visBounds]);

  const visibleServerIdSet = useMemo(() => new Set(visibleServerCards.map((c) => c.card_id)), [visibleServerCards]);
  const visibleLiveIdSet = useMemo(() => new Set(visibleLiveNodes.map((n) => n.id)), [visibleLiveNodes]);
  const visibleDraftIdSet = useMemo(() => new Set(visibleDrafts.map((d) => d.id)), [visibleDrafts]);

  const visibleServerEdges = useMemo(
    () => edges.filter((e) => visibleServerIdSet.has(e.from_card_id) || visibleServerIdSet.has(e.to_card_id)),
    [edges, visibleServerIdSet]
  );

  const visibleNodeEdges = useMemo(
    () => nodeEdges.filter((e) => visibleLiveIdSet.has(e.from_node_id) || visibleServerIdSet.has(e.to_card_id)),
    [nodeEdges, visibleLiveIdSet, visibleServerIdSet]
  );

  const visibleCanvasLinks = useMemo(
    () => canvasLinks.filter((l) => visibleLiveIdSet.has(l.from_id) || visibleLiveIdSet.has(l.to_id)),
    [canvasLinks, visibleLiveIdSet]
  );

  const handleDisconnectSelectedEdge = useCallback(async () => {
    if (!selectedEdge) return;
    if (selectedEdge.kind === "draft_commit") {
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
    if (selectedEdge.kind === "draft_node") {
      setDrafts((prev) =>
        prev.map((d) =>
          d.id === selectedEdge.draftId
            ? { ...d, nodeIds: d.nodeIds.filter((n) => n !== selectedEdge.nodeId) }
            : d
        )
      );
      setSelectedEdge(null);
      onToast(t("Disconnected live node"), "ok");
      return;
    }
    if (selectedEdge.kind === "canvas_link") {
      try {
        await apiFetch(
          `/canvas/links?from_id=${encodeURIComponent(selectedEdge.link.from_id)}&to_id=${encodeURIComponent(selectedEdge.link.to_id)}`,
          { method: "DELETE" }
        );
        setSelectedEdge(null);
        onRefreshGraph();
        onToast(t("Removed spatial link"), "ok");
      } catch (e) {
        onToast(errorMessage(e), "danger");
      }
      return;
    }
  }, [selectedEdge, onRefreshGraph, onToast, t]);

  const handleSearchSelect = useCallback(
    (res: GraphSearchResult | { type: "draft"; id: string }) => {
      if (res.type === "draft") {
        flyToAny(res.id);
        return;
      }
      if (res.type === "node") {
        flyToAny(res.node_id || res.id);
        return;
      }
      if (res.type === "skill") {
        onOpenSkillsModal("skills", res.id);
        return;
      }
      if (res.type === "branch") {
        onSelectBranch(res.id);
        const targetCard = res.commit_id ? cardByCommitId.get(res.commit_id) : undefined;
        if (targetCard) flyToAny(targetCard.card_id);
        return;
      }
      const targetCard =
        (res.card_id ? cardById.get(res.card_id) : undefined) ||
        (res.commit_id ? cardByCommitId.get(res.commit_id) : undefined);
      if (targetCard) flyToAny(targetCard.card_id);
    },
    [onSelectBranch, onOpenSkillsModal, cardByCommitId, cardById, flyToAny]
  );

  const gridSize = Math.max(12, Math.round(24 * cam.scale));
  const bgPos = `${Math.round(cam.tx)}px ${Math.round(cam.ty)}px`;
  const totalCount = cards.length + liveNodes.length + drafts.length;
  const visibleCount = visibleServerCards.length + visibleLiveNodes.length + visibleDrafts.length;

  const builtinPalette: Array<{ kind: PaletteKind; label: string; tip: string; color: string }> = [
    { kind: "note", label: t("Note"), tip: t("Drag or click to add a live Markdown note"), color: "#3b82f6" },
    { kind: "artifact", label: t("Artifact"), tip: t("Drag or click to add a live HTML, Slides, Markdown, or SVG Artifact"), color: "#8b5cf6" },
    { kind: "table", label: t("Table"), tip: t("Drag or click to add an inline data table"), color: "#0ea5e9" },
    { kind: "attachment", label: t("Attachment"), tip: t("Drag or click to attach images or files"), color: "#10b981" },
    { kind: "draft_turn", label: t("QA card"), tip: t("Drag onto canvas to ask AI (wires to notes, artifacts, or prior turns)"), color: "var(--accent)" },
  ];

  const wireHintText = wireDrag
    ? wireDrag.targetId
      ? wireDrag.dropState === "valid"
        ? wireDrag.targetType === "live_node"
          ? t("Release to link these canvas nodes")
          : t("Release to connect into this QA draft card")
        : t("Immutable history commit — drop on blank canvas or a QA draft instead")
      : wireDrag.fromType === "live_node"
        ? t("Release on blank space to ask AI with this node attached")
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
          {/* SVG Edges Layer */}
          <svg class="canvas-edges-svg" width="1" height="1" aria-hidden="true">
            {/* Commit DAG Edges */}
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

            {/* Live Node -> Turn Snapshot Reference Edges */}
            {visibleNodeEdges.map((ne) => {
              const fromNode = liveNodeById.get(ne.from_node_id);
              const toCard = cardById.get(ne.to_card_id);
              if (!fromNode || !toCard) return null;
              const fp = getLivePos(fromNode);
              const fs = getLiveSize(fromNode);
              const fh = getHeight(fromNode.id, fs.h);
              const tp = getServerPos(toCard);
              const th = getHeight(toCard.card_id, estCardHeight(toCard));
              const d = bezierEdgePath(fp, fs.w, fh, tp, CARD_W, th, false);
              return (
                <path
                  key={`ne:${ne.snapshot_commit_id}:${ne.to_card_id}`}
                  d={d}
                  class={`canvas-edge edge-live-ref ${ne.stale ? "is-stale" : ""}`}
                >
                  <title>
                    {ne.stale
                      ? `${fromNode.title}: snapshot rev ${ne.snapshot_rev} (live is rev ${ne.live_rev})`
                      : `${fromNode.title}: snapshot rev ${ne.snapshot_rev}`}
                  </title>
                </path>
              );
            })}

            {/* Freeform Spatial Canvas Links (Live Node <-> Live Node) */}
            {visibleCanvasLinks.map((lnk) => {
              const fromNode = liveNodeById.get(lnk.from_id);
              const toNode = liveNodeById.get(lnk.to_id);
              if (!fromNode || !toNode) return null;
              const fp = getLivePos(fromNode);
              const fs = getLiveSize(fromNode);
              const fh = getHeight(fromNode.id, fs.h);
              const tp = getLivePos(toNode);
              const ts = getLiveSize(toNode);
              const th = getHeight(toNode.id, ts.h);
              const d = bezierEdgePath(fp, fs.w, fh, tp, ts.w, th, false);
              const isSelected =
                selectedEdge?.kind === "canvas_link" &&
                selectedEdge.link.from_id === lnk.from_id &&
                selectedEdge.link.to_id === lnk.to_id;
              return (
                <g key={`lnk:${lnk.from_id}->${lnk.to_id}`}>
                  <path
                    d={d}
                    class="canvas-edge-hit"
                    onClick={(ev) => {
                      ev.stopPropagation();
                      setSelectedEdge({ kind: "canvas_link", link: lnk });
                    }}
                  />
                  <path d={d} class={`canvas-edge edge-spatial-link ${isSelected ? "is-selected" : ""}`} />
                </g>
              );
            })}

            {/* Draft QA incoming wires (from commits AND from live nodes) */}
            {drafts.map((d) => {
              const th = getHeight(d.id, estDraftHeight(d));
              const els: ComponentChildren[] = [];
              d.parentIds.forEach((pid, ord) => {
                const pc = cardByCommitId.get(pid);
                if (!pc || (!visibleDraftIdSet.has(d.id) && !visibleServerIdSet.has(pc.card_id))) return;
                const fp = getServerPos(pc);
                const fh = getHeight(pc.card_id, estCardHeight(pc));
                const pathD = bezierEdgePath(fp, CARD_W, fh, { x: d.x, y: d.y }, DRAFT_CARD_W, th, false);
                const isSel =
                  selectedEdge?.kind === "draft_commit" &&
                  selectedEdge.draftId === d.id &&
                  selectedEdge.parentCommitId === pid;
                els.push(
                  <g key={`dc:${pid}->${d.id}`}>
                    <path
                      d={pathD}
                      class="canvas-edge-hit"
                      onClick={(ev) => {
                        ev.stopPropagation();
                        setSelectedEdge({ kind: "draft_commit", draftId: d.id, parentCommitId: pid, ord });
                      }}
                    />
                    <path
                      d={pathD}
                      class={`canvas-edge ${ord === 0 ? "edge-primary is-active" : "edge-secondary is-active"} is-draft-edge ${isSel ? "is-selected" : ""}`}
                    />
                  </g>
                );
              });
              d.nodeIds.forEach((nid) => {
                const ln = liveNodeById.get(nid);
                if (!ln || (!visibleDraftIdSet.has(d.id) && !visibleLiveIdSet.has(ln.id))) return;
                const fp = getLivePos(ln);
                const fs = getLiveSize(ln);
                const fh = getHeight(ln.id, fs.h);
                const pathD = bezierEdgePath(fp, fs.w, fh, { x: d.x, y: d.y }, DRAFT_CARD_W, th, false);
                const isSel =
                  selectedEdge?.kind === "draft_node" &&
                  selectedEdge.draftId === d.id &&
                  selectedEdge.nodeId === nid;
                els.push(
                  <g key={`dn:${nid}->${d.id}`}>
                    <path
                      d={pathD}
                      class="canvas-edge-hit"
                      onClick={(ev) => {
                        ev.stopPropagation();
                        setSelectedEdge({ kind: "draft_node", draftId: d.id, nodeId: nid });
                      }}
                    />
                    <path d={pathD} class={`canvas-edge edge-live-ref is-draft-edge ${isSel ? "is-selected" : ""}`} />
                  </g>
                );
              });
              return els;
            })}

            {/* Live wire preview */}
            {wireDrag && (
              <path
                d={wireBezierPath(wireDrag.startX, wireDrag.startY, wireDrag.curX, wireDrag.curY)}
                class="canvas-edge canvas-edge-preview"
              />
            )}
          </svg>

          {/* Live Spatial Canvas Nodes (Note, Artifact, Table, Attachment, Plugin Nodes) */}
          {visibleLiveNodes.map((n) => {
            const p = getLivePos(n);
            const s = getLiveSize(n);
            const isTarget = wireDrag?.targetId === n.id || paletteDrag?.targetCardId === n.id;
            const dropCls = isTarget
              ? wireDrag
                ? wireDrag.dropState === "valid"
                  ? "is-drop-valid"
                  : "is-drop-invalid"
                : "is-drop-valid"
              : "";
            return (
              <LiveNodeCard
                key={n.id}
                node={n}
                descriptor={descriptorByKind.get(n.kind)}
                pos={p}
                size={s}
                activeBranchId={activeBranch?.id ?? null}
                theme={theme}
                isLod={isLod}
                isDragging={draggingId === n.id}
                isFlashing={flashCardId === n.id}
                dropCls={dropCls}
                onMeasure={measureCardRef(n.id)}
                onStartDrag={(e) => startCardDrag(e, n.id, "live_node", p)}
                onStartResize={(e) => startLiveResize(e, n)}
                onStartWire={(e) => startWireFromLiveNode(e, n)}
                onOpenWorkbench={(id) => setWorkbenchNodeId(id)}
                onOpenComments={(node) => setCommentsNode(node)}
                onForkArtifact={(node) => void handleForkArtifactNode(node)}
                onDelete={(node) => void handleDeleteLiveNode(node)}
                onRefreshGraph={onRefreshGraph}
                onToast={onToast}
              />
            );
          })}

          {/* Committed Server Cards (Turns, Checkpoints, Reverts) */}
          {visibleServerCards.map((card) => {
            const pos = getServerPos(card);
            const orderNum = activeOrderMap.get(card.card_id);
            const isOnActive = activeAncestorSet.has(card.card_id);
            const isReverted = revertedSet.has(card.card_id);
            const isCovered = coveredSet.has(card.card_id);
            const headBranches = branchPtrsByCardId.get(card.card_id) || [];
            const isActiveHead = headBranches.some((b) => b.id === activeBranch?.id);
            const isAnyRunning = headBranches.some((b) => b.status === "running" || b.status === "pausing");
            const isTarget = wireDrag?.targetId === card.card_id || paletteDrag?.targetCardId === card.card_id;
            const dropCls = isTarget
              ? wireDrag
                ? wireDrag.dropState === "valid"
                  ? "is-drop-valid"
                  : "is-drop-invalid"
                : "is-drop-valid"
              : "";

            const kindBadge =
              card.kind === "checkpoint"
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
                class={`canvas-card card-kind-${card.kind} ${isOnActive ? "is-on-active" : ""} ${isActiveHead ? "is-active-head" : ""} ${isAnyRunning ? "is-running" : ""} ${isReverted ? "is-reverted" : ""} ${isCovered ? "is-covered" : ""} ${draggingId === card.card_id ? "is-dragging" : ""} ${dropCls} ${isLod ? "is-lod" : ""} ${flashCardId === card.card_id ? "is-flash" : ""}`}
                style={`width:${CARD_W}px;transform:translate3d(${pos.x}px,${pos.y}px,0);`}
                onPointerDown={(e) => startCardDrag(e, card.card_id, "commit", pos)}
              >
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
                    <span class={`canvas-card-title truncate ${isReverted ? "reverted-strike" : ""}`}>
                      {cardTitle}
                    </span>
                  </div>
                  <div class="canvas-card-head-actions">
                    {isReverted && <span class="pill pill-failed xs">{t("Reverted")}</span>}
                    {isCovered && !isReverted && <span class="pill xs">{t("Compacted")}</span>}
                  </div>
                </div>

                {!isLod && (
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
                              <span class="canvas-qa-label">Q</span>
                              <p class={`canvas-qa-text ${isReverted ? "reverted-strike" : ""}`}>
                                {card.user_preview}
                              </p>
                            </div>
                          )}
                          {card.steers && card.steers.length > 0 && (
                            <div class="canvas-steers-list">
                              {card.steers.map((st, idx) => (
                                <div key={idx} class="canvas-steer-strip is-user">
                                  <span>↳ {t("Steer")}</span>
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
                        <p class={`canvas-block-preview ${isReverted ? "reverted-strike" : ""}`}>
                          {card.text_preview || t("(empty)")}
                        </p>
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

                    <button
                      type="button"
                      class="canvas-port canvas-port-out"
                      title={t("Drag to blank canvas for a new QA card, or wire into an existing QA draft")}
                      aria-label={t("Connect from node")}
                      onPointerDown={(e) => startWireFromCommit(e, card)}
                    />
                  </>
                )}
              </div>
            );
          })}

          {/* Local Spatial QA Draft Cards */}
          {visibleDrafts.map((d) => {
            const isWireTarget = wireDrag?.targetId === d.id;
            const dropCls = isWireTarget
              ? wireDrag.dropState === "valid"
                ? "is-drop-valid"
                : "is-drop-invalid"
              : "";
            const runningThis = Boolean(runningDraftIds[d.id]);
            const rt = resolveDraftRunTarget(d);

            return (
              <div
                key={d.id}
                ref={measureCardRef(d.id)}
                data-card-id={d.id}
                class={`canvas-card card-kind-draft_turn ${draggingId === d.id ? "is-dragging" : ""} ${dropCls} ${isLod ? "is-lod" : ""} ${flashCardId === d.id ? "is-flash" : ""}`}
                style={`width:${DRAFT_CARD_W}px;transform:translate3d(${d.x}px,${d.y}px,0);`}
                onPointerDown={(e) => startCardDrag(e, d.id, "draft", { x: d.x, y: d.y })}
              >
                <span class={`canvas-port canvas-port-in ${dropCls === "is-drop-valid" ? "is-hot" : ""}`} aria-hidden="true" />

                <div class="canvas-card-head" data-drag-handle="1">
                  <div class="canvas-card-head-left">
                    <span class="canvas-kind-tag tag-draft_turn">{t("Draft QA")}</span>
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

                {!isLod && (
                  <>
                    <div class="canvas-draft-parents">
                      {d.parentIds.length === 0 && d.nodeIds.length === 0 ? (
                        <span class="xs muted">{t("Wire notes, artifacts, or turns into top port — or run directly")}</span>
                      ) : (
                        <>
                          {d.parentIds.map((pid, idx) => {
                            const pc = cardByCommitId.get(pid);
                            const label = pc?.title || pc?.user_preview?.slice(0, 14) || pid.slice(0, 10);
                            return (
                              <span
                                key={pid}
                                class={`canvas-parent-chip ${idx === 0 ? "is-p1" : ""}`}
                                title={idx === 0 ? t("Primary parent (preserves prompt cache)") : t("Click to promote to primary parent (P1)")}
                              >
                                <button
                                  type="button"
                                  class="canvas-chip-label truncate"
                                  onClick={(e) => {
                                    e.stopPropagation();
                                    if (idx === 0) return;
                                    setDrafts((prev) =>
                                      prev.map((x) =>
                                        x.id === d.id
                                          ? { ...x, parentIds: [pid, ...x.parentIds.filter((p) => p !== pid)] }
                                          : x
                                      )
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
                                        x.id === d.id ? { ...x, parentIds: x.parentIds.filter((p) => p !== pid) } : x
                                      )
                                    );
                                  }}
                                >
                                  ×
                                </button>
                              </span>
                            );
                          })}
                          {d.nodeIds.map((nid) => {
                            const ln = liveNodeById.get(nid);
                            const label = ln?.title || nid.slice(0, 10);
                            return (
                              <span key={nid} class="canvas-parent-chip is-live-node" title={t("Live node snapshot will be frozen into this turn")}>
                                <span class="canvas-chip-label truncate">
                                  ✦ {label}
                                </span>
                                <button
                                  type="button"
                                  aria-label={t("Unlink node")}
                                  onClick={(e) => {
                                    e.stopPropagation();
                                    setDrafts((prev) =>
                                      prev.map((x) =>
                                        x.id === d.id ? { ...x, nodeIds: x.nodeIds.filter((n) => n !== nid) } : x
                                      )
                                    );
                                  }}
                                >
                                  ×
                                </button>
                              </span>
                            );
                          })}
                        </>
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
                      {!hasModels ? (
                        <button
                          type="button"
                          class="btn-ghost btn-xs"
                          onClick={(e) => {
                            e.stopPropagation();
                            onOpenModels();
                          }}
                        >
                          <Icon n="sliders" s={11} />
                          <span>{t("Add AI Model")}</span>
                        </button>
                      ) : rt.canContinue && rt.branch ? (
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
              </div>
            );
          })}
        </div>

        {/* Left Centered Vertical Draggable Node Rail */}
        <div class="node-dock">
          <span class="dock-label">{t("Drag nodes")}</span>
          {builtinPalette.map((it) => (
            <div
              key={it.kind}
              class="palette-node"
              data-palette-kind={it.kind}
              style={`--pal-color:${it.color}`}
              role="button"
              tabIndex={0}
              title={it.tip}
              onPointerDown={(e) => startPaletteDrag(e, it.kind, it.label, it.color)}
              onKeyDown={(e) => {
                if (e.key === "Enter" || e.key === " ") {
                  e.preventDefault();
                  const rect = viewportRef.current?.getBoundingClientRect();
                  const world = rect
                    ? screenToWorld(rect.left + rect.width / 2, rect.top + rect.height / 2)
                    : { x: 200, y: 200 };
                  spawnPaletteNode(it.kind, { x: world.x - 160, y: world.y - 80 }, null);
                }
              }}
            >
              <span class="palette-dot" style={`background:${it.color}`} aria-hidden="true" />
              <span class="truncate">{it.label}</span>
            </div>
          ))}
          {pluginKinds.length > 0 && (
            <>
              <span class="tb-sep-h" />
              <span class="dock-label">{t("Plugins")}</span>
              {pluginKinds.map((pk) => (
                <div
                  key={pk.kind}
                  class="palette-node is-plugin"
                  data-palette-kind={pk.kind}
                  style={`--pal-color:${pk.color}`}
                  role="button"
                  tabIndex={0}
                  title={`${pk.label} (${pk.ext_id})`}
                  onPointerDown={(e) => startPaletteDrag(e, pk.kind, pk.label, pk.color)}
                  onKeyDown={(e) => {
                    if (e.key === "Enter" || e.key === " ") {
                      e.preventDefault();
                      const rect = viewportRef.current?.getBoundingClientRect();
                      const world = rect
                        ? screenToWorld(rect.left + rect.width / 2, rect.top + rect.height / 2)
                        : { x: 200, y: 200 };
                      spawnPaletteNode(pk.kind, { x: world.x - 160, y: world.y - 80 }, null);
                    }
                  }}
                >
                  <span class="palette-dot" style={`background:${pk.color}`} aria-hidden="true" />
                  <span class="truncate">{pk.label}</span>
                </div>
              ))}
            </>
          )}
        </div>

        {/* Right Centered Vertical View & Zoom Rail */}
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
              {selectedEdge.kind === "canvas_link"
                ? t("Spatial link")
                : selectedEdge.kind === "draft_node"
                  ? t("Live node wire")
                  : selectedEdge.kind === "draft_commit"
                    ? `${selectedEdge.ord === 0 ? t("Primary wire (ord=0)") : `${t("Secondary wire")} (ord=${selectedEdge.ord})`}`
                    : `${selectedEdge.edge.ord === 0 ? t("Primary edge (ord=0)") : `${t("Secondary edge")} (ord=${selectedEdge.edge.ord})`}`}
            </span>
            {selectedEdge.kind !== "server" ? (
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

        {/* Transient Wire Hint */}
        {wireDrag && wireHintText && (
          <div
            class={`canvas-wire-hint ${wireDrag.dropState === "valid" ? "is-ok" : wireDrag.dropState === "invalid" ? "is-danger" : ""}`}
          >
            {wireHintText}
          </div>
        )}

        {/* Welcoming Spatial Empty State (works 100% Zero-AI!) */}
        {!loading && totalCount === 0 && (
          <div class="canvas-empty">
            <Icon n="network" s={30} />
            <div style="font-weight:600;color:var(--ink);font-size:15px">
              {t("Your Spatial Workspace")}
            </div>
            <div class="muted small" style="max-width:420px">
              {t("Create notes, live HTML/Slides artifacts, tables, or wire them into AI turns — works completely locally even without AI models.")}
            </div>
            <div class="canvas-empty-actions">
              <button
                type="button"
                class="btn-primary btn-sm"
                onClick={() => {
                  const rect = viewportRef.current?.getBoundingClientRect();
                  const w = rect ? screenToWorld(rect.left + rect.width / 2, rect.top + rect.height / 2) : { x: 120, y: 120 };
                  void createLiveNodeAt("note", { x: w.x - 170, y: w.y - 110 });
                }}
              >
                <Icon n="fileText" s={14} />
                <span>{t("New Note")}</span>
              </button>
              <button
                type="button"
                class="btn-ghost btn-sm"
                onClick={() => {
                  const rect = viewportRef.current?.getBoundingClientRect();
                  const w = rect ? screenToWorld(rect.left + rect.width / 2, rect.top + rect.height / 2) : { x: 160, y: 120 };
                  setPendingArtifactDrop({ x: Math.round(w.x - 210), y: Math.round(w.y - 140) });
                }}
              >
                <Icon n="spark" s={14} />
                <span>{t("New Artifact")}</span>
              </button>
              <button
                type="button"
                class="btn-ghost btn-sm"
                onClick={() => onOpenSkillsModal("skills")}
              >
                <Icon n="bookOpen" s={14} />
                <span>{t("Skills & VFS")}</span>
              </button>
            </div>
            {err && <div class="err-inline small">{err}</div>}
          </div>
        )}
      </div>

      {/* Drag Ghost for Left Rail */}
      {paletteDrag && paletteDrag.moved && (
        <div
          class="palette-ghost"
          data-kind={paletteDrag.kind}
          style={`left:${paletteDrag.clientX}px;top:${paletteDrag.clientY}px;border-color:${paletteDrag.color || "var(--accent)"};`}
        >
          <strong style="font-size:12.5px">{paletteDrag.label}</strong>
          <span class="xs muted">
            {paletteDrag.targetCardId ? t("Drop on card to connect") : t("Release to place here")}
          </span>
        </div>
      )}

      {/* Quick Artifact Template Picker */}
      <ModalDialog
        open={Boolean(pendingArtifactDrop)}
        onClose={() => setPendingArtifactDrop(null)}
        ariaLabel={t("Choose Artifact Type")}
        className="modal modal-compact"
      >
        <div class="modal-head">
          <div class="row gap-1">
            <Icon n="spark" s={14} />
            <span class="modal-title">{t("New Live Artifact")}</span>
          </div>
          <button type="button" class="btn-icon btn-xs" aria-label={t("Close")} onClick={() => setPendingArtifactDrop(null)}>
            <Icon n="x" s={14} />
          </button>
        </div>
        <div class="modal-body">
          <div class="art-starter-grid">
            {ARTIFACT_STARTERS.map((st) => (
              <button
                key={st.type}
                type="button"
                class="art-starter-card"
                onClick={() => void handlePickArtifactStarter(st)}
              >
                <div class="row" style="justify-content:space-between;width:100%">
                  <strong>{st.label}</strong>
                  <span class="pill xs mono">{st.type.toUpperCase()}</span>
                </div>
                <span class="xs muted">{st.desc}</span>
              </button>
            ))}
          </div>
        </div>
      </ModalDialog>

      {/* Full-Bleed Collaborative Artifact Workbench */}
      <ArtifactWorkbench
        nodeId={workbenchNodeId}
        activeBranch={activeBranch}
        hasModels={hasModels}
        runNode={runNode}
        theme={theme}
        refreshNonce={refreshNonce}
        onSelectBranch={onSelectBranch}
        onCreateBranch={onCreateBranch}
        onOpenModels={onOpenModels}
        onRefreshGraph={onRefreshGraph}
        onForked={(forked) => {
          flyToPosition(forked.layout.x, forked.layout.y, forked.layout.w, forked.layout.h, forked.id);
        }}
        onToast={onToast}
        onClose={() => setWorkbenchNodeId(null)}
      />

      {/* Lightweight Comments Modal for Non-Artifact Nodes */}
      <NodeCommentsModal
        node={commentsNode}
        onChanged={onRefreshGraph}
        onToast={onToast}
        onClose={() => setCommentsNode(null)}
      />

      {/* Turn / Commit Detail Modal */}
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
