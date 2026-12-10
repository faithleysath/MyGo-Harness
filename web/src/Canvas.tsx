import type { ComponentChildren, TargetedKeyboardEvent } from "preact";
import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import { apiFetch, errorMessage, formatCost, makeIdempotencyKey, scopedStorageKey } from "./api.ts";
import { ArtifactWorkbench } from "./ArtifactWorkbench.tsx";
import { CanvasTurnDetailModal, NodeCommentsModal, PointerInspectorModal } from "./CanvasModals.tsx";
import { CanvasOutlineView } from "./CanvasOutlineView.tsx";
import { useI18n } from "./i18n.ts";
import type { Locale } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type { IconName } from "./Icons.tsx";
import { LiveNodeCard } from "./LiveNodeCard.tsx";
import type {
  BlockKindDescriptor,
  BlockView,
  BranchInfo,
  CanvasLinkView,
  GlobalGraphView,
  GraphBranchPointer,
  GraphCardView,
  GraphEdgeView,
  LlmCallInfo,
  ModelInfo,
  PlacementView,
  RetryNotice,
} from "./types.ts";
import { ConfirmDialog, ContextMenu, ModalDialog, Spinner, shouldAllowNativeContextMenu, useImeGuard } from "./ui.tsx";
import type { ContextMenuItem, ContextMenuState } from "./ui.tsx";

const CARD_W = 296;
const DRAFT_CARD_W = 324;
const MIN_SCALE = 0.16;
const MAX_SCALE = 2.2;
const LOD_ZOOM = 0.36;
const CULL_MARGIN = 400;

type PaletteKind = "doc" | "artifact" | "csv" | "tsv" | "file" | "canvas" | "draft_turn" | string;

interface LocalDraftNode {
  id: string;
  canvasId?: string;
  kind: "draft_turn";
  x: number;
  y: number;
  parentIds: string[]; // commit_ids
  nodeIds: string[]; // live block ids (blk_*)
  title: string;
  text: string;
  runMode?: "continue" | "new" | null;
  createdAt: number;
}

interface WireDragState {
  fromType: "commit" | "live_node";
  fromId: string; // card_id or blk_id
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
  x?: number;
  y?: number;
}

interface ArtifactStarter {
  type: "html" | "slides" | "markdown" | "svg";
  label: string;
  desc: string;
  title: string;
  entry: string;
  icon: IconName;
  files: Record<string, string>;
}

function getArtifactStarters(locale: Locale): ArtifactStarter[] {
  const zh = locale === "zh";
  return [
    {
      type: "html",
      label: zh ? "交互网页" : "Interactive Web",
      desc: zh ? "网页、小工具或数据面板" : "Web page, mini app, or dashboard",
      title: zh ? "交互网页" : "Interactive Page",
      entry: "index.html",
      icon: "globe",
      files: {
        "index.html": `<!doctype html>
<html lang="${zh ? "zh-CN" : "en"}">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>${zh ? "交互网页" : "Interactive Page"}</title>
  <link rel="stylesheet" href="style.css" />
</head>
<body>
  <main class="card">
    <span class="tag">${zh ? "交互原型" : "Interactive"}</span>
    <h1>${zh ? "产品方案概览" : "Product Overview"}</h1>
    <p>${zh ? "在这里自由编排界面、交互与视觉样式，也可以随时添加批注让 AI 协助完善。" : "Design layouts, refine interactions, or pin comments anywhere for AI to iterate."}</p>
    <div class="metrics">
      <div class="metric"><strong>99.9%</strong><span>${zh ? "可用性" : "Uptime"}</span></div>
      <div class="metric"><strong>12 ms</strong><span>${zh ? "响应速度" : "Latency"}</span></div>
      <div class="metric"><strong id="cnt">0</strong><span>${zh ? "互动次数" : "Clicks"}</span></div>
    </div>
    <button id="cta" type="button">${zh ? "试一试" : "Try interaction"}</button>
  </main>
  <script src="app.js"></script>
</body>
</html>`,
        "style.css": `*{box-sizing:border-box}
body{margin:0;min-height:100vh;display:grid;place-items:center;font-family:-apple-system,BlinkMacSystemFont,'SF Pro Text','PingFang SC',sans-serif;background:#f8fafc;color:#17181d;padding:24px}
.card{width:100%;max-width:480px;background:#fff;border:1px solid rgba(15,23,42,.1);border-radius:16px;padding:28px;box-shadow:0 8px 28px -8px rgba(15,23,42,.08)}
.tag{display:inline-block;padding:3px 10px;border-radius:999px;background:rgba(77,107,254,.1);color:#4d6bfe;font-size:12px;font-weight:500}
h1{margin:12px 0 8px;font-size:24px;line-height:1.25;letter-spacing:-.02em}
p{margin:0 0 20px;color:#646a77;line-height:1.6;font-size:14px}
.metrics{display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin-bottom:20px}
.metric{padding:12px;border-radius:10px;background:#f4f5f7;display:flex;flex-direction:column;gap:2px}
.metric strong{font-size:18px;font-variant-numeric:tabular-nums}
.metric span{font-size:12px;color:#646a77}
button{width:100%;padding:10px 16px;border:none;border-radius:10px;background:#4d6bfe;color:#fff;font-size:14px;font-weight:500;cursor:pointer;transition:background .14s,transform .1s}
button:hover{background:#3d5af1}
button:active{transform:scale(.99)}`,
        "app.js": `let n = 0;
const cnt = document.getElementById('cnt');
document.getElementById('cta')?.addEventListener('click', () => {
  n += 1;
  if (cnt) cnt.textContent = String(n);
});`,
      },
    },
    {
      type: "slides",
      label: zh ? "演示文稿" : "Presentation",
      desc: zh ? "16:9 结构化幻灯片" : "16:9 structured slide deck",
      title: zh ? "项目汇报" : "Project Deck",
      entry: "deck.json",
      icon: "layout",
      files: {
        "deck.json": JSON.stringify(
          zh
            ? {
                title: "项目汇报",
                slides: [
                  {
                    eyebrow: "01 概览",
                    title: "协作空间与实时创作",
                    subtitle: "在同一张无限画布上完成记录、构思与可视化表达",
                    bullets: [
                      "笔记、表格与实时作品并排呈现",
                      "支持定位批注与多版本快照回溯",
                      "按需连接 AI，随时协助修改与对比方案",
                    ],
                  },
                  {
                    eyebrow: "02 下一步",
                    title: "关键里程碑",
                    bullets: [
                      "梳理核心流程与重点页面",
                      "收集批注意见并快速迭代",
                      "对比多个版本，确定最终方案",
                    ],
                  },
                ],
              }
            : {
                title: "Project Deck",
                slides: [
                  {
                    eyebrow: "01 Overview",
                    title: "Spatial Creation & Collaboration",
                    subtitle: "Notes, tables, and live interactive artifacts on one canvas",
                    bullets: [
                      "Live previews right beside your notes and data",
                      "Pinned comments and version snapshots",
                      "Optional AI iteration whenever you want a hand",
                    ],
                  },
                  {
                    eyebrow: "02 Next Steps",
                    title: "Key Milestones",
                    bullets: [
                      "Align on core user flows",
                      "Collect pinned review feedback",
                      "Compare variants side-by-side",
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
      label: zh ? "长文文档" : "Document",
      desc: zh ? "文章、方案或产品说明" : "Article, spec, or RFC",
      title: zh ? "方案文档" : "Design Document",
      entry: "README.md",
      icon: "fileText",
      files: {
        "README.md": zh
          ? `# 方案文档\n\n## 背景与目标\n简述要解决的问题以及预期达成的效果。\n\n## 核心方案\n列出关键流程、结构设计与取舍考量。\n\n## 后续计划\n- 收集评审意见\n- 完善关键细节并确认发布\n`
          : `# Design Document\n\n## Goal\nDescribe what we are building and why it matters.\n\n## Proposal\nOutline key user flows, trade-offs, and milestones.\n\n## Next Steps\n- Gather feedback on open questions\n- Prototype and compare variants\n`,
      },
    },
    {
      type: "svg",
      label: zh ? "矢量图形" : "Vector Graphic",
      desc: zh ? "流程图、结构图或插画" : "SVG diagram or illustration",
      title: zh ? "结构示意图" : "Vector Diagram",
      entry: "diagram.svg",
      icon: "box",
      files: {
        "diagram.svg": `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 480 240">
  <defs>
    <linearGradient id="g" x1="0" y1="0" x2="1" y2="1">
      <stop offset="0%" stop-color="#4d6bfe"/>
      <stop offset="100%" stop-color="#7c96ff"/>
    </linearGradient>
  </defs>
  <rect width="480" height="240" rx="18" fill="#14171d"/>
  <rect x="44" y="76" width="136" height="88" rx="14" fill="url(#g)"/>
  <text x="112" y="126" fill="#fff" font-family="-apple-system,PingFang SC,sans-serif" font-size="16" font-weight="600" text-anchor="middle">${zh ? "画布" : "Canvas"}</text>
  <path d="M192 120 H288" stroke="#9199a8" stroke-width="2.5" stroke-dasharray="6 5"/>
  <rect x="300" y="76" width="136" height="88" rx="14" fill="#1e232d" stroke="#6c8bff" stroke-width="1.5"/>
  <text x="368" y="126" fill="#eceef3" font-family="-apple-system,PingFang SC,sans-serif" font-size="16" font-weight="600" text-anchor="middle">${zh ? "作品" : "Artifact"}</text>
</svg>`,
      },
    },
  ];
}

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

function bezierEdgeGeom(
  fromPos: { x: number; y: number },
  fromW: number,
  fromH: number,
  toPos: { x: number; y: number },
  toW: number,
  toH: number
): { d: string; mx: number; my: number } {
  const bx = fromPos.x + fromW / 2;
  const by = fromPos.y + fromH;
  const tx = toPos.x + toW / 2;
  const ty = toPos.y;

  if (ty >= by + 12) {
    const ctrl = Math.max(36, Math.min(180, (ty - by) * 0.48));
    // Cubic Bezier midpoint at t=0.5: 0.125*P0 + 0.375*P1 + 0.375*P2 + 0.125*P3
    return {
      d: `M ${bx} ${by} C ${bx} ${by + ctrl}, ${tx} ${ty - ctrl}, ${tx} ${ty}`,
      mx: (bx + tx) / 2,
      my: (by + ty) / 2,
    };
  }

  const leftToRight = toPos.x >= fromPos.x;
  const sx = leftToRight ? fromPos.x + fromW : fromPos.x;
  const ex = leftToRight ? toPos.x : toPos.x + toW;
  const sy = fromPos.y + Math.min(fromH * 0.5, 64);
  const ey = toPos.y + Math.min(toH * 0.5, 64);
  const dx = Math.abs(ex - sx);
  const hCtrl = Math.max(44, Math.min(160, dx * 0.48));
  const dir = leftToRight ? 1 : -1;
  const c1x = sx + dir * hCtrl;
  const c2x = ex - dir * hCtrl;
  return {
    d: `M ${sx} ${sy} C ${c1x} ${sy}, ${c2x} ${ey}, ${ex} ${ey}`,
    mx: 0.125 * sx + 0.375 * c1x + 0.375 * c2x + 0.125 * ex,
    my: (sy + ey) / 2,
  };
}

function bezierEdgePath(
  fromPos: { x: number; y: number },
  fromW: number,
  fromH: number,
  toPos: { x: number; y: number },
  toW: number,
  toH: number
): string {
  return bezierEdgeGeom(fromPos, fromW, fromH, toPos, toW, toH).d;
}

function wireBezierPath(x1: number, y1: number, x2: number, y2: number): string {
  const dy = y2 - y1;
  const ctrl = Math.max(40, Math.min(180, Math.abs(dy) * 0.45));
  return `M ${x1} ${y1} C ${x1} ${y1 + ctrl}, ${x2} ${y2 - ctrl}, ${x2} ${y2}`;
}

function computeAutoLayout(
  cards: GraphCardView[],
  edges: GraphEdgeView[],
  liveRects?: Array<{ x: number; y: number; w: number; h: number }>
): Map<string, { x: number; y: number }> {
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

  // Keep auto-laid-out Turn DAG cards clear of live blocks (shift right of colliding live blocks).
  if (liveRects && liveRects.length > 0 && result.size > 0) {
    const PAD = 48;
    let collides = false;
    let minCardX = Infinity;
    for (const [cid, pos] of result.entries()) {
      minCardX = Math.min(minCardX, pos.x);
      const card = byId.get(cid);
      const ch = card ? estCardHeight(card) : 160;
      for (const r of liveRects) {
        if (
          pos.x < r.x + r.w + PAD &&
          pos.x + CARD_W + PAD > r.x &&
          pos.y < r.y + r.h + PAD &&
          pos.y + ch + PAD > r.y
        ) {
          collides = true;
          break;
        }
      }
      if (collides) break;
    }
    if (collides) {
      const maxLiveRight = Math.max(...liveRects.map((r) => r.x + r.w));
      const shiftX = Math.max(0, Math.round(maxLiveRight + 96 - minCardX));
      if (shiftX > 0) {
        for (const [cid, pos] of result.entries()) {
          result.set(cid, { x: pos.x + shiftX, y: pos.y });
        }
      }
    }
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
  canvasId: string | null;
  activeBranch: BranchInfo | null;
  branches?: BranchInfo[];
  hasModels: boolean;
  theme: "light" | "dark";
  refreshNonce: number;
  focusTarget?: { id: string; kind: "node" | "branch" | "card"; nonce: number } | null;
  callsById: Map<string, LlmCallInfo>;
  activeModel?: ModelInfo;
  retryNotice: RetryNotice | null;
  runNode: string;
  nodeNameById?: Map<string, string>;
  multiNode?: boolean;
  onSelectBranch: (bid: string) => void;
  onEnterCanvas?: (canvasId: string) => void;
  onOpenBranchChat?: (bid: string) => void;
  onOpenDoc?: (docId: string) => void;
  onLocateNode?: (nodeId: string) => void;
  onReferenceBlock?: (block: BlockView) => void;
  onCreateBranch: (opts?: { title?: string; canvas_id?: string | null; from_branch_id?: string; head_commit_id?: string; select?: boolean }) => Promise<BranchInfo | null>;
  onOpenModels: () => void;
  onRefreshGraph: () => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}

export function CanvasView({
  canvasId,
  activeBranch,
  branches: allBranches = [],
  hasModels,
  theme,
  refreshNonce,
  focusTarget,
  callsById,
  activeModel,
  retryNotice,
  runNode,
  nodeNameById,
  multiNode,
  onSelectBranch,
  onEnterCanvas,
  onOpenBranchChat,
  onOpenDoc,
  onLocateNode,
  onReferenceBlock,
  onCreateBranch,
  onOpenModels,
  onRefreshGraph,
  onToast,
}: CanvasViewProps) {
  const { locale, t } = useI18n();
  const ime = useImeGuard();
  const viewportRef = useRef<HTMLDivElement>(null);
  const artifactStarters = useMemo(() => getArtifactStarters(locale), [locale]);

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
  const [canvasSubMode, setCanvasSubMode] = useState<"board" | "outline">(() => {
    try {
      return localStorage.getItem("mygo_canvas_submode") === "outline" ? "outline" : "board";
    } catch {
      return "board";
    }
  });
  const switchCanvasSubMode = useCallback((next: "board" | "outline") => {
    setCanvasSubMode(next);
    try {
      localStorage.setItem("mygo_canvas_submode", next);
    } catch {}
  }, []);
  const [workbenchNodeId, setWorkbenchNodeId] = useState<string | null>(null);
  const [commentsNode, setCommentsNode] = useState<BlockView | null>(null);
  const [inspectPointerId, setInspectPointerId] = useState<string | null>(null);
  const [pendingArtifactDrop, setPendingArtifactDrop] = useState<PendingArtifactDrop | null>(null);
  const [selectedCardId, setSelectedCardId] = useState<string | null>(null);
  const [ctxMenu, setCtxMenu] = useState<ContextMenuState | null>(null);
  const [pendingDelete, setPendingDelete] = useState<
    | { kind: "live_node"; node: BlockView }
    | { kind: "orphan_card"; card: GraphCardView }
    | null
  >(null);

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
        const params = new URLSearchParams();
        if (canvasId) params.set("canvas_id", canvasId);
        if (activeBranch?.id) params.set("branch_id", activeBranch.id);
        const qs = params.toString() ? `?${params.toString()}` : "";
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
    [canvasId, activeBranch?.id]
  );

  useEffect(() => {
    setLocalPos({});
    setLivePos({});
    setLiveSize({});
    setSelectedCardId(null);
    setSelectedEdge(null);
    didInitialFitRef.current = false;
  }, [canvasId]);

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

  const effectiveCanvasId = graph?.canvas_id ?? canvasId ?? "";
  const cards = graph?.cards ?? [];
  const edges = graph?.edges ?? [];
  const graphBranches = graph?.branches ?? [];
  const liveNodes = graph?.blocks ?? [];
  const placements = graph?.placements ?? [];
  const canvasLinks = graph?.canvas_links ?? [];
  const pointerEdges = graph?.pointers ?? [];
  const nodeKinds = graph?.block_kinds ?? [];

  const placementByTarget = useMemo(() => {
    const m = new Map<string, PlacementView>();
    for (const p of placements) {
      m.set(`${p.target_kind}:${p.target_id}`, p);
    }
    return m;
  }, [placements]);

  const descriptorByKind = useMemo(
    () => new Map<string, BlockKindDescriptor>(nodeKinds.map((k) => [k.kind, k])),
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
  const coveredSet = useMemo(() => new Set(graph?.covered_card_ids ?? []), [graph?.covered_card_ids]);

  const incomingParentCommitIds = useMemo(() => {
    const m = new Map<string, string[]>();
    const sortedEdges = [...edges].sort((a, b) => a.ord - b.ord);
    for (const e of sortedEdges) {
      if (!m.has(e.to_card_id)) m.set(e.to_card_id, []);
      const arr = m.get(e.to_card_id)!;
      if (!arr.includes(e.parent_commit_id)) arr.push(e.parent_commit_id);
    }
    return m;
  }, [edges]);

  const liveRectsForLayout = useMemo(() => {
    return liveNodes.map((n) => {
      const pl = placementByTarget.get(`block:${n.id}`);
      const d = descriptorByKind.get(n.kind);
      const p = livePos[n.id] ?? (pl ? { x: pl.x, y: pl.y } : { x: 0, y: 0 });
      const s = liveSize[n.id] ?? {
        w: Math.max(240, pl?.w || d?.default_w || 340),
        h: Math.max(140, pl?.h || d?.default_h || 240),
      };
      return { x: p.x, y: p.y, w: s.w, h: s.h };
    });
  }, [liveNodes, placementByTarget, descriptorByKind, livePos, liveSize]);

  const autoLayoutMap = useMemo(
    () => computeAutoLayout(cards, edges, liveRectsForLayout),
    [cards, edges, liveRectsForLayout]
  );

  const getServerPos = useCallback(
    (card: GraphCardView) => {
      if (localPos[card.card_id]) return localPos[card.card_id];
      const pl =
        placementByTarget.get(`turn:${card.card_id}`) ||
        placementByTarget.get(`commit:${card.root_commit_id}`) ||
        placementByTarget.get(`commit:${card.card_id}`);
      if (pl) return { x: pl.x, y: pl.y };
      if (card.layout?.pinned) return { x: card.layout.x, y: card.layout.y };
      return autoLayoutMap.get(card.card_id) ?? { x: card.layout?.x ?? 0, y: card.layout?.y ?? 0 };
    },
    [localPos, placementByTarget, autoLayoutMap]
  );

  const getLivePos = useCallback(
    (n: BlockView) => {
      if (livePos[n.id]) return livePos[n.id];
      const pl = placementByTarget.get(`block:${n.id}`);
      return pl ? { x: pl.x, y: pl.y } : { x: 0, y: 0 };
    },
    [livePos, placementByTarget]
  );

  const getLiveSize = useCallback(
    (n: BlockView) => {
      if (liveSize[n.id]) return liveSize[n.id];
      const pl = placementByTarget.get(`block:${n.id}`);
      const d = descriptorByKind.get(n.kind);
      return {
        w: Math.max(240, pl?.w || d?.default_w || 340),
        h: Math.max(140, pl?.h || d?.default_h || 240),
      };
    },
    [liveSize, placementByTarget, descriptorByKind]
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
    (targetCards?: GraphCardView[], targetLive?: BlockView[]) => {
      const list = targetCards ?? cards;
      const lives = targetLive ?? liveNodes;
      const el = viewportRef.current;
      const vw = el?.clientWidth || vpSize.w;
      const vh = el?.clientHeight || vpSize.h;
      if (list.length === 0 && lives.length === 0 && draftsRef.current.length === 0) {
        setCam({ tx: vw / 2 - 180, ty: 100, scale: 1 });
        return;
      }
      const targetLiveRects = targetLive
        ? targetLive.map((n) => {
            const p = getLivePos(n);
            const s = getLiveSize(n);
            return { x: p.x, y: p.y, w: s.w, h: s.h };
          })
        : liveRectsForLayout;
      const fallbackLayout = targetCards
        ? computeAutoLayout(targetCards, edges, targetLiveRects)
        : autoLayoutMap;
      let minX = Infinity;
      let minY = Infinity;
      let maxX = -Infinity;
      let maxY = -Infinity;
      for (const c of list) {
        const p = targetCards
          ? (localPos[c.card_id] ??
            placementByTarget.get(`turn:${c.card_id}`) ??
            placementByTarget.get(`commit:${c.root_commit_id}`) ??
            placementByTarget.get(`commit:${c.card_id}`) ??
            (c.layout?.pinned
              ? { x: c.layout.x, y: c.layout.y }
              : (fallbackLayout.get(c.card_id) ?? { x: c.layout?.x ?? 0, y: c.layout?.y ?? 0 })))
          : getServerPos(c);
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
    [cards, liveNodes, edges, autoLayoutMap, liveRectsForLayout, localPos, placementByTarget, getServerPos, getLivePos, getLiveSize, vpSize.h, vpSize.w]
  );

  useEffect(() => {
    if (!graph || didInitialFitRef.current || canvasSubMode !== "board") return;
    didInitialFitRef.current = true;
    fitView(graph.cards, graph.blocks || []);
  }, [graph, fitView, canvasSubMode]);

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

  const persistPlacements = useCallback(
    async (
      entries: Array<{
        target_kind: "block" | "turn" | "commit";
        target_id: string;
        x: number;
        y: number;
        w?: number;
        h?: number;
        collapsed?: boolean;
      }>,
      silent = true
    ) => {
      if (entries.length === 0 || !effectiveCanvasId) return;
      try {
        await apiFetch("/canvas/placements", {
          method: "PATCH",
          body: {
            placements: entries.map((e) => ({
              canvas_id: effectiveCanvasId,
              ...e,
            })),
          },
        });
        if (!silent) onToast(t("Layout updated"), "ok");
      } catch (e) {
        onToast(errorMessage(e), "danger");
      }
    },
    [effectiveCanvasId, onToast, t]
  );

  const lastFocusNonceRef = useRef<number>(0);
  useEffect(() => {
    if (!focusTarget || !graph || focusTarget.nonce === lastFocusNonceRef.current) return;
    lastFocusNonceRef.current = focusTarget.nonce;
    const runFocus = () => {
      if (focusTarget.kind === "node") {
        flyToAny(focusTarget.id);
        setSelectedCardId(focusTarget.id);
        return;
      }
      if (focusTarget.kind === "card") {
        const target = cardById.get(focusTarget.id) || cardByCommitId.get(focusTarget.id);
        const cid = target?.card_id || focusTarget.id;
        flyToAny(cid);
        setSelectedCardId(cid);
        return;
      }
      const ptr = graphBranches.find((b) => b.id === focusTarget.id);
      const targetCardId =
        ptr?.head_card_id || (ptr?.head_commit_id ? cardByCommitId.get(ptr.head_commit_id)?.card_id : null);
      if (targetCardId) {
        flyToAny(targetCardId);
        setSelectedCardId(targetCardId);
      } else {
        fitView();
      }
    };
    if (canvasSubMode === "outline") {
      switchCanvasSubMode("board");
      requestAnimationFrame(() => requestAnimationFrame(runFocus));
    } else {
      runFocus();
    }
  }, [focusTarget, graph, graphBranches, cardById, cardByCommitId, flyToAny, fitView, canvasSubMode, switchCanvasSubMode]);

  const handleAutoLayout = useCallback(async () => {
    if (!graph) return;
    const posMap = computeAutoLayout(graph.cards, graph.edges);
    const nextLocal: Record<string, { x: number; y: number }> = {};
    const payload: Array<{
      target_kind: "block" | "turn" | "commit";
      target_id: string;
      x: number;
      y: number;
      w?: number;
      h?: number;
    }> = [];
    let minCommitX = 0;
    for (const [cid, pos] of posMap.entries()) {
      const card = cardById.get(cid);
      nextLocal[cid] = pos;
      minCommitX = Math.min(minCommitX, pos.x);
      payload.push({
        target_kind: card?.kind === "turn" ? "turn" : "commit",
        target_id: card?.kind === "turn" ? cid : card?.root_commit_id || cid,
        x: pos.x,
        y: pos.y,
      });
    }
    setLocalPos(nextLocal);

    const nextLive: Record<string, { x: number; y: number }> = {};
    if (liveNodes.length > 0) {
      const startX = payload.length > 0 ? minCommitX - 480 : 0;
      const cols = payload.length > 0 ? 1 : Math.min(3, liveNodes.length);
      liveNodes.forEach((n, i) => {
        const col = i % cols;
        const row = Math.floor(i / cols);
        const x = Math.round(startX + col * 460);
        const y = Math.round(row * 340);
        const s = getLiveSize(n);
        nextLive[n.id] = { x, y };
        payload.push({ target_kind: "block", target_id: n.id, x, y, w: s.w, h: s.h });
      });
      setLivePos(nextLive);
    }
    if (payload.length > 0) await persistPlacements(payload, false);
    onRefreshGraph();
    setTimeout(() => fitView(), 60);
  }, [graph, cardById, liveNodes, getLiveSize, persistPlacements, onRefreshGraph, fitView]);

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
        canvasId: effectiveCanvasId || undefined,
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
    [effectiveCanvasId, findFreePos, focusCardField, t]
  );

  // Create a live workspace block immediately via POST /blocks
  const createLiveNodeAt = useCallback(
    async (
      paletteKind: string,
      worldPos: { x: number; y: number } | null,
      opts?: {
        title?: string;
        props?: Record<string, unknown>;
        markdown?: string;
        content?: string;
        filename?: string;
        mime_type?: string;
        files?: Record<string, string>;
        openWorkbench?: boolean;
      }
    ) => {
      const pos = worldPos ? findFreePos(worldPos.x, worldPos.y) : null;
      const actualKind = paletteKind === "csv" || paletteKind === "tsv" ? "file" : paletteKind;
      const desc = descriptorByKind.get(actualKind);
      let title = opts?.title;
      const props: Record<string, unknown> = opts?.props ? { ...opts.props } : {};
      let markdown = opts?.markdown;
      let content = opts?.content;
      let filename = opts?.filename;
      let mimeType = opts?.mime_type;

      if (!title) {
        if (paletteKind === "doc") {
          title = locale === "zh" ? "未命名文档" : "Untitled Doc";
          markdown = markdown ?? "";
        } else if (paletteKind === "csv") {
          title = locale === "zh" ? "数据表格" : "Data Table";
          filename = "table.csv";
          mimeType = "text/csv";
          content =
            locale === "zh"
              ? "事项,状态,负责人\n需求梳理,进行中,我\n方案评审,已完成,AI\n"
              : "Item,Status,Owner\nProduct Spec,In Progress,Me\nDesign Review,Done,AI\n";
        } else if (paletteKind === "tsv") {
          title = locale === "zh" ? "TSV 表格" : "TSV Table";
          filename = "table.tsv";
          mimeType = "text/tab-separated-values";
          content =
            locale === "zh"
              ? "事项\t状态\t负责人\n需求梳理\t进行中\t我\n方案评审\t已完成\tAI\n"
              : "Item\tStatus\tOwner\nProduct Spec\tIn Progress\tMe\nDesign Review\tDone\tAI\n";
        } else if (paletteKind === "file") {
          title = locale === "zh" ? "文件" : "File";
        } else if (paletteKind === "canvas") {
          title = locale === "zh" ? "子画布" : "Sub-Canvas";
        } else {
          title = desc?.label || actualKind;
          const fields = Array.isArray(desc?.schema?.fields)
            ? (desc?.schema?.fields as Array<{ key?: string; default?: unknown }>)
            : [];
          for (const f of fields) {
            if (f.key && f.default !== undefined && !(f.key in props)) {
              props[f.key] = f.default;
            }
          }
        }
      }
      try {
        const created = await apiFetch<BlockView>("/blocks", {
          method: "POST",
          body: {
            kind: actualKind,
            title,
            ...(effectiveCanvasId ? { parent_id: effectiveCanvasId } : {}),
            props,
            ...(markdown !== undefined ? { markdown } : {}),
            ...(content !== undefined ? { content } : {}),
            ...(filename ? { filename } : {}),
            ...(mimeType ? { mime_type: mimeType } : {}),
            layout: {
              ...(pos ? { x: pos.x, y: pos.y } : {}),
              w: desc?.default_w,
              h: desc?.default_h,
            },
            files: opts?.files || {},
            ...(activeBranch?.id ? { branch_id: activeBranch.id } : {}),
          },
        });
        setSelectedCardId(created.id);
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
    [findFreePos, descriptorByKind, effectiveCanvasId, activeBranch?.id, onRefreshGraph, onToast, locale]
  );

  // Spawn from bottom creation dock
  const spawnPaletteNode = useCallback(
    (kind: PaletteKind, worldPos: { x: number; y: number }, dropTargetCardId: string | null) => {
      if (kind === "draft_turn") {
        const targetCommit = dropTargetCardId ? cardById.get(dropTargetCardId) : undefined;
        const targetLive = dropTargetCardId ? liveNodeById.get(dropTargetCardId) : undefined;
        spawnDraftTurn(
          targetCommit ? [targetCommit.head_commit_id] : [],
          targetLive && targetLive.kind !== "canvas" ? [targetLive.id] : [],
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
    const drop = pendingArtifactDrop;
    const dropPos =
      drop && typeof drop.x === "number" && typeof drop.y === "number"
        ? { x: drop.x, y: drop.y }
        : null;
    setPendingArtifactDrop(null);
    const created = await createLiveNodeAt("artifact", dropPos, {
      title: starter.title,
      props: { artifact_type: starter.type, entry: starter.entry },
      files: starter.files,
      openWorkbench: false,
    });
    if (created) {
      onToast(`${t("Created artifact")}: ${created.title}`, "ok");
    }
  };

  const handleForkArtifactNode = useCallback(
    async (node: BlockView) => {
      try {
        const forked = await apiFetch<BlockView>(`/blocks/${encodeURIComponent(node.id)}/fork`, {
          method: "POST",
          body: {
            title: `${node.title} (B)`,
            copy_comments: true,
          },
        });
        onRefreshGraph();
        onToast(t("Forked CoW variant side-by-side"), "ok");
        setSelectedCardId(forked.id);
      } catch (e) {
        onToast(errorMessage(e), "danger");
      }
    },
    [onRefreshGraph, onToast, t]
  );

  const handleDeleteLiveNode = useCallback(
    async (node: BlockView) => {
      try {
        await apiFetch(`/blocks/${encodeURIComponent(node.id)}`, { method: "DELETE" });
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

  const handleToggleCollapseCard = useCallback(
    (card: GraphCardView) => {
      const pos = getServerPos(card);
      const nextCollapsed = !card.layout.collapsed;
      setGraph((prev) =>
        prev
          ? {
              ...prev,
              cards: prev.cards.map((c) =>
                c.card_id === card.card_id
                  ? { ...c, layout: { ...c.layout, collapsed: nextCollapsed } }
                  : c
              ),
            }
          : prev
      );
      void persistPlacements(
        [
          {
            target_kind: card.kind === "turn" ? "turn" : "commit",
            target_id: card.kind === "turn" ? card.card_id : card.root_commit_id,
            x: Math.round(pos.x),
            y: Math.round(pos.y),
            collapsed: nextCollapsed,
          },
        ],
        true
      );
    },
    [getServerPos, persistPlacements]
  );

  const handleDeleteOrphanCard = useCallback(
    async (card: GraphCardView) => {
      const cids = [...(card.commit_ids?.length ? card.commit_ids : [card.head_commit_id])].reverse();
      try {
        for (const cid of cids) {
          await apiFetch(`/commits/${encodeURIComponent(cid)}`, { method: "DELETE" });
        }
        if (detailCard?.card_id === card.card_id) setDetailCard(null);
        if (selectedCardId === card.card_id) setSelectedCardId(null);
        onRefreshGraph();
        onToast(t("Card deleted"), "ok");
      } catch (e) {
        onToast(errorMessage(e), "danger");
      }
    },
    [detailCard, selectedCardId, onRefreshGraph, onToast, t]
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
          const created = await onCreateBranch({
            title: shortTitle,
            canvas_id: effectiveCanvasId || undefined,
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
            block_ids: d.nodeIds,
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
      const linkedLive = pointerEdges
        .filter((e) => e.direction === "in" && e.to_card_id === orig.card_id)
        .map((e) => e.from_block_id);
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
    [cardById, incomingParentCommitIds, pointerEdges, onToast, t]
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
        setSelectedCardId(null);
        setCtxMenu(null);
      } else if ((e.key === "Delete" || e.key === "Backspace") && selectedCardId && !workbenchNodeId && !commentsNode && !detailCard && !pendingArtifactDrop && !pendingDelete) {
        const liveTarget = liveNodeById.get(selectedCardId);
        if (liveTarget) {
          e.preventDefault();
          setPendingDelete({ kind: "live_node", node: liveTarget });
          return;
        }
        const draftTarget = draftsRef.current.find((d) => d.id === selectedCardId);
        if (draftTarget) {
          e.preventDefault();
          setSelectedCardId(null);
          setDrafts((prev) => prev.filter((x) => x.id !== draftTarget.id));
          return;
        }
        const commitTarget = cardById.get(selectedCardId);
        if (commitTarget) {
          e.preventDefault();
          if (!commitTarget.attached) {
            setPendingDelete({ kind: "orphan_card", card: commitTarget });
          } else {
            onToast(
              locale === "zh"
                ? "已挂载的历史对话不能直接删除，请从早期节点分叉（Fork）或删除分支。"
                : "Attached history turns cannot be deleted directly. Fork from an earlier turn or delete the branch.",
              "default"
            );
          }
        }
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
  }, [fitView, zoomAround, selectedCardId, workbenchNodeId, commentsNode, detailCard, pendingArtifactDrop, pendingDelete, liveNodeById, cardById, onToast, t]);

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
    if (!spaceHeldRef.current && target?.closest(".canvas-card, .node-dock, .canvas-controls, .canvas-edge-bar, .canvas-empty-actions, .ui-ctx-menu")) {
      return;
    }
    setSelectedEdge(null);
    setSelectedCardId(null);
    setCtxMenu(null);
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

  const onViewportDblClick = (e: MouseEvent) => {
    const target = e.target as HTMLElement | null;
    if (target?.closest(".canvas-card, .node-dock, .canvas-controls, .canvas-edge-bar, .canvas-empty-actions, .ui-ctx-menu")) {
      return;
    }
    const world = screenToWorld(e.clientX, e.clientY);
    void createLiveNodeAt("doc", { x: Math.round(world.x - 160), y: Math.round(world.y - 80) });
  };

  const onViewportContextMenu = (e: MouseEvent) => {
    const target = e.target as HTMLElement | null;
    if (target?.closest(".node-dock, .canvas-controls, .canvas-edge-bar, .ui-ctx-menu")) {
      return;
    }
    if (shouldAllowNativeContextMenu(e)) return;
    e.preventDefault();
    const world = screenToWorld(e.clientX, e.clientY);
    const wx = Math.round(world.x);
    const wy = Math.round(world.y);
    setCtxMenu({
      x: e.clientX,
      y: e.clientY,
      ariaLabel: t("Canvas"),
      items: [
        {
          key: "new-doc",
          label: locale === "zh" ? "新建文档" : "New Doc",
          icon: "fileText",
          onSelect: () => void createLiveNodeAt("doc", { x: wx - 150, y: wy - 70 }),
        },
        {
          key: "new-artifact",
          label: t("New Artifact"),
          icon: "spark",
          onSelect: () => setPendingArtifactDrop({ x: wx - 200, y: wy - 120 }),
        },
        {
          key: "new-csv",
          label: locale === "zh" ? "新建 CSV 表格" : "New CSV Table",
          icon: "table",
          onSelect: () => void createLiveNodeAt("csv", { x: wx - 180, y: wy - 90 }),
        },
        {
          key: "new-tsv",
          label: locale === "zh" ? "新建 TSV 表格" : "New TSV Table",
          icon: "table",
          onSelect: () => void createLiveNodeAt("tsv", { x: wx - 180, y: wy - 90 }),
        },
        {
          key: "add-file",
          label: t("Add File"),
          icon: "paperclip",
          onSelect: () => void createLiveNodeAt("file", { x: wx - 140, y: wy - 80 }),
        },
        {
          key: "new-subcanvas",
          label: locale === "zh" ? "新建嵌套子画布" : "New Sub-Canvas",
          icon: "network",
          onSelect: () => void createLiveNodeAt("canvas", { x: wx - 140, y: wy - 70 }),
        },
        {
          key: "ask-ai",
          label: t("Ask AI"),
          icon: "chat",
          onSelect: () => {
            const id = spawnDraftTurn([], [], { x: wx - 160, y: wy - 80 });
            setSelectedCardId(id);
          },
        },
        { type: "separator", key: "sep-view" },
        { key: "fit", label: t("Fit"), icon: "fit", shortcut: "F", onSelect: () => fitView() },
        { key: "layout", label: t("Layout"), icon: "layout", onSelect: () => void handleAutoLayout() },
        {
          key: "reset-zoom",
          label: t("Reset zoom (100%)"),
          icon: "refresh",
          shortcut: "0",
          onSelect: () => setCam((c) => ({ ...c, scale: 1 })),
        },
      ],
    });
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
      void persistPlacements([{ target_kind: "block", target_id: r.nodeId, x: r.origX, y: r.origY, w: nw, h: nh }]);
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
          if (card) {
            void persistPlacements(
              [
                {
                  target_kind: card.kind === "turn" ? "turn" : "commit",
                  target_id: card.kind === "turn" ? card.card_id : card.root_commit_id,
                  x: nx,
                  y: ny,
                },
              ],
              true
            );
          }
        } else if (drag.kind === "live_node") {
          const n = liveNodeById.get(drag.id);
          if (n) {
            const s = getLiveSize(n);
            void persistPlacements([{ target_kind: "block", target_id: n.id, x: nx, y: ny, w: s.w, h: s.h }]);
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
            body: { canvas_id: effectiveCanvasId, from_id: wd.fromId, to_id: wd.targetId, label: "" },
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

  const startLiveResize = (e: PointerEvent, n: BlockView) => {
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

  const startWireFromLiveNode = (e: PointerEvent, node: BlockView) => {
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

  const canvasDrafts = useMemo(
    () => drafts.filter((d) => !d.canvasId || !effectiveCanvasId || d.canvasId === effectiveCanvasId),
    [drafts, effectiveCanvasId]
  );

  const visibleDrafts = useMemo(() => {
    return canvasDrafts.filter((d) => {
      if (draggingId === d.id) return true;
      const h = getHeight(d.id, estDraftHeight(d));
      return d.x + DRAFT_CARD_W >= visBounds.minX && d.x <= visBounds.maxX && d.y + h >= visBounds.minY && d.y <= visBounds.maxY;
    });
  }, [canvasDrafts, draggingId, getHeight, visBounds]);

  const visibleServerIdSet = useMemo(() => new Set(visibleServerCards.map((c) => c.card_id)), [visibleServerCards]);
  const visibleLiveIdSet = useMemo(() => new Set(visibleLiveNodes.map((n) => n.id)), [visibleLiveNodes]);
  const visibleDraftIdSet = useMemo(() => new Set(visibleDrafts.map((d) => d.id)), [visibleDrafts]);

  const visibleServerEdges = useMemo(
    () => edges.filter((e) => visibleServerIdSet.has(e.from_card_id) || visibleServerIdSet.has(e.to_card_id)),
    [edges, visibleServerIdSet]
  );

  const visiblePointerEdges = useMemo(
    () => pointerEdges.filter((e) => visibleLiveIdSet.has(e.from_block_id) || visibleServerIdSet.has(e.to_card_id)),
    [pointerEdges, visibleLiveIdSet, visibleServerIdSet]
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
        await apiFetch("/canvas/links", {
          method: "DELETE",
          body: {
            canvas_id: selectedEdge.link.canvas_id || effectiveCanvasId,
            from_id: selectedEdge.link.from_id,
            to_id: selectedEdge.link.to_id,
            label: selectedEdge.link.label || "",
          },
        });
        setSelectedEdge(null);
        onRefreshGraph();
        onToast(t("Removed spatial link"), "ok");
      } catch (e) {
        onToast(errorMessage(e), "danger");
      }
      return;
    }
  }, [selectedEdge, effectiveCanvasId, onRefreshGraph, onToast, t]);

  const frozenPointersByCardId = useMemo(() => {
    const map = new Map<string, typeof pointerEdges>();
    for (const pe of pointerEdges) {
      if (pe.target_deleted || !liveNodeById.has(pe.from_block_id)) {
        const list = map.get(pe.to_card_id) || [];
        list.push(pe);
        map.set(pe.to_card_id, list);
      }
    }
    return map;
  }, [pointerEdges, liveNodeById]);

  const gridSize = Math.max(12, Math.round(24 * cam.scale));
  const bgPos = `${Math.round(cam.tx)}px ${Math.round(cam.ty)}px`;
  const totalCount = cards.length + liveNodes.length + canvasDrafts.length;

  const builtinPalette: Array<{ kind: PaletteKind; label: string; tip: string; icon: IconName; accent?: boolean }> = [
    { kind: "doc", label: locale === "zh" ? "文档" : "Doc", tip: t("Drag or click to add a live Markdown note"), icon: "fileText" },
    { kind: "artifact", label: t("Artifact"), tip: t("Drag or click to add a live HTML, Slides, Markdown, or SVG Artifact"), icon: "spark" },
    { kind: "csv", label: "CSV", tip: t("Drag or click to add an inline data table"), icon: "table" },
    { kind: "tsv", label: "TSV", tip: locale === "zh" ? "拖放或点击添加 TSV 制表符表格" : "Drag or click to add an inline TSV table", icon: "table" },
    { kind: "file", label: locale === "zh" ? "文件" : "File", tip: t("Drag or click to attach images or files"), icon: "paperclip" },
    { kind: "canvas", label: locale === "zh" ? "子画布" : "Sub-Canvas", tip: locale === "zh" ? "创建嵌套子画布入口" : "Add a nested sub-canvas portal", icon: "network" },
    { kind: "draft_turn", label: t("Ask AI"), tip: t("Drag onto canvas to ask AI (wires to notes, artifacts, or prior turns)"), icon: "chat", accent: true },
  ];

  const handleAskAiFromNode = useCallback(
    (node: BlockView) => {
      const p = getLivePos(node);
      const s = getLiveSize(node);
      const id = spawnDraftTurn([], [node.id], { x: p.x + s.w + 48, y: p.y });
      setSelectedCardId(id);
    },
    [getLivePos, getLiveSize, spawnDraftTurn]
  );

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

  const currentCanvasMeta = useMemo(
    () => (graph?.canvases || []).find((c) => c.id === effectiveCanvasId) || null,
    [graph?.canvases, effectiveCanvasId]
  );
  const childCanvases = useMemo(
    () => (graph?.canvases || []).filter((c) => c.parent_id === effectiveCanvasId),
    [graph?.canvases, effectiveCanvasId]
  );
  const canvasBranches = useMemo(
    () => allBranches.filter((b) => (b.canvas_id || effectiveCanvasId) === effectiveCanvasId),
    [allBranches, effectiveCanvasId]
  );

  return (
    <div class="canvas-shell">
      <div class="canvas-submode-bar" role="tablist" aria-label={locale === "zh" ? "画布视角" : "Canvas View"}>
        <button
          type="button"
          role="tab"
          aria-selected={canvasSubMode === "board"}
          class={`canvas-submode-btn ${canvasSubMode === "board" ? "active" : ""}`}
          onClick={() => switchCanvasSubMode("board")}
        >
          <Icon n="network" s={12} />
          <span>{locale === "zh" ? "无限画布" : "Board"}</span>
        </button>
        <button
          type="button"
          role="tab"
          aria-selected={canvasSubMode === "outline"}
          class={`canvas-submode-btn ${canvasSubMode === "outline" ? "active" : ""}`}
          onClick={() => switchCanvasSubMode("outline")}
        >
          <Icon n="bookOpen" s={12} />
          <span>{locale === "zh" ? "文档流" : "Outline"}</span>
        </button>
      </div>

      {canvasSubMode === "outline" ? (
        <CanvasOutlineView
          canvas={currentCanvasMeta}
          childCanvases={childCanvases}
          blocks={liveNodes}
          placements={placements}
          branches={canvasBranches}
          pointers={pointerEdges}
          theme={theme}
          onEnterCanvas={(cid) => onEnterCanvas?.(cid)}
          onOpenDoc={(docId) => onOpenDoc?.(docId)}
          onOpenWorkbench={(artId) => setWorkbenchNodeId(artId)}
          onOpenBranchChat={(bid) => onOpenBranchChat?.(bid)}
          onLocateOnBoard={(blkId) => {
            switchCanvasSubMode("board");
            setSelectedCardId(blkId);
            requestAnimationFrame(() => {
              requestAnimationFrame(() => {
                flyToAny(blkId);
              });
            });
          }}
          onReferenceBlock={(blk) => {
            if (onReferenceBlock) {
              onReferenceBlock(blk);
            } else {
              switchCanvasSubMode("board");
              handleAskAiFromNode(blk);
            }
          }}
          onCreateBlock={(kind) => {
            if (kind === "artifact") {
              setPendingArtifactDrop({});
              return;
            }
            void createLiveNodeAt(kind, null).then((created) => {
              if (created && kind === "doc" && onOpenDoc) {
                onOpenDoc(created.id);
              }
            });
          }}
          onCreateBranch={() => void onCreateBranch({ canvas_id: effectiveCanvasId })}
          onDeleteBlock={(blk) => setPendingDelete({ kind: "live_node", node: blk })}
          onRefreshGraph={onRefreshGraph}
          onToast={onToast}
        />
      ) : (
      <div
        ref={viewportRef}
        class={`canvas-viewport ${panning ? "is-panning" : ""} ${spaceHeld ? "is-space-pan" : ""} ${altHeld ? "is-alt-held" : ""} ${wireDrag ? "is-wiring" : ""}`}
        style={`background-size:${gridSize}px ${gridSize}px;background-position:${bgPos};`}
        onWheel={onViewportWheel}
        onPointerDown={onViewportPointerDown}
        onPointerMove={onViewportPointerMove}
        onPointerUp={onViewportPointerUp}
        onPointerCancel={onViewportPointerUp}
        onDblClick={onViewportDblClick}
        onContextMenu={onViewportContextMenu}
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
              const d = bezierEdgePath(fp, CARD_W, fh, tp, CARD_W, th);
              const isSelected =
                selectedEdge?.kind === "server" &&
                selectedEdge.edge.parent_commit_id === e.parent_commit_id &&
                selectedEdge.edge.child_commit_id === e.child_commit_id;
              const isOnActive = activeAncestorSet.has(e.from_card_id) && activeAncestorSet.has(e.to_card_id);
              const edgeCls =
                e.edge_kind === "checkpoint"
                  ? "edge-checkpoint"
                  : e.ord > 0
                    ? "edge-secondary"
                    : "edge-primary";
              return (
                <g key={`${e.parent_commit_id}->${e.child_commit_id}:${e.edge_kind}`}>
                  <path
                    d={d}
                    class="canvas-edge-hit"
                    onClick={(ev) => {
                      ev.stopPropagation();
                      setSelectedEdge({ kind: "server", edge: e });
                    }}
                  />
                  <path
                    d={d}
                    class={`canvas-edge ${edgeCls} ${isOnActive ? "is-active" : "is-dim"} ${isSelected ? "is-selected" : ""}`}
                  />
                </g>
              );
            })}

            {/* Bidirectional One-Shot Pointer Edges (Block <-> Turn) */}
            {visiblePointerEdges.map((pe) => {
              const liveBlk = liveNodeById.get(pe.from_block_id);
              const card = cardById.get(pe.to_card_id);
              if (!liveBlk || !card) return null;
              const bp = getLivePos(liveBlk);
              const bs = getLiveSize(liveBlk);
              const bh = getHeight(liveBlk.id, bs.h);
              const cp = getServerPos(card);
              const ch = getHeight(card.card_id, estCardHeight(card));
              const geom =
                pe.direction === "out"
                  ? bezierEdgeGeom(cp, CARD_W, ch, bp, bs.w, bh)
                  : bezierEdgeGeom(bp, bs.w, bh, cp, CARD_W, ch);
              const { d, mx, my } = geom;
              const badgeText = pe.target_deleted
                ? locale === "zh" ? "已冻结" : "Frozen"
                : pe.stale
                  ? locale === "zh" ? "有更新" : "Updated"
                  : pe.watch_muted
                    ? locale === "zh" ? "已静音" : "Muted"
                    : "";
              const badgeW = Math.max(58, Math.round(badgeText.length * (locale === "zh" ? 13 : 7.5) + 18));
              const badgeCls = pe.target_deleted
                ? "is-frozen"
                : pe.stale
                  ? "is-stale"
                  : "is-muted";
              return (
                <g key={`ptr:${pe.pointer_id}`}>
                  <path
                    d={d}
                    class="canvas-edge-hit"
                    style="cursor:pointer"
                    onClick={(ev) => {
                      ev.stopPropagation();
                      setInspectPointerId(pe.pointer_id);
                    }}
                  />
                  <path
                    d={d}
                    class={`canvas-edge ${pe.direction === "out" ? "edge-live-out" : "edge-live-ref"} ${pe.stale ? "is-stale" : ""} ${pe.watch_muted ? "is-muted" : ""}`}
                  >
                    <title>
                      {`${pe.direction === "out" ? "OUT" : "IN"} · ${pe.target_title}${pe.target_deleted ? " (deleted)" : pe.stale ? " (stale)" : ""} — Click to inspect snapshot`}
                    </title>
                  </path>
                  {badgeText && (
                    <g
                      class={`canvas-ptr-badge ${badgeCls}`}
                      transform={`translate(${Math.round(mx)}, ${Math.round(my)})`}
                      style="cursor:pointer"
                      onClick={(ev) => {
                        ev.stopPropagation();
                        setInspectPointerId(pe.pointer_id);
                      }}
                    >
                      <rect x={-badgeW / 2} y={-10} width={badgeW} height={20} rx={10} />
                      <text text-anchor="middle" dy="0.35em" font-size="10">
                        {badgeText}
                      </text>
                    </g>
                  )}
                </g>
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
              const d = bezierEdgePath(fp, fs.w, fh, tp, ts.w, th);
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
                    onContextMenu={(ev) => {
                      ev.preventDefault();
                      ev.stopPropagation();
                      setSelectedEdge({ kind: "canvas_link", link: lnk });
                      setCtxMenu({
                        x: ev.clientX,
                        y: ev.clientY,
                        ariaLabel: t("Context menu"),
                        items: [
                          {
                            key: "del-link",
                            label: t("Remove edge"),
                            icon: "trash",
                            danger: true,
                            onSelect: () => {
                              void apiFetch("/canvas/links", {
                                method: "DELETE",
                                body: {
                                  canvas_id: lnk.canvas_id || effectiveCanvasId,
                                  from_id: lnk.from_id,
                                  to_id: lnk.to_id,
                                  label: lnk.label || "",
                                },
                              })
                                .then(() => {
                                  setSelectedEdge(null);
                                  onRefreshGraph();
                                  onToast(t("Removed spatial link"), "ok");
                                })
                                .catch((err2) => onToast(errorMessage(err2), "danger"));
                            },
                          },
                        ],
                      });
                    }}
                  />
                  <path d={d} class={`canvas-edge edge-spatial-link ${isSelected ? "is-selected" : ""}`} />
                </g>
              );
            })}

            {/* Draft QA incoming wires (from commits AND from live nodes) */}
            {canvasDrafts.map((d) => {
              const th = getHeight(d.id, estDraftHeight(d));
              const els: ComponentChildren[] = [];
              d.parentIds.forEach((pid, ord) => {
                const pc = cardByCommitId.get(pid);
                if (!pc || (!visibleDraftIdSet.has(d.id) && !visibleServerIdSet.has(pc.card_id))) return;
                const fp = getServerPos(pc);
                const fh = getHeight(pc.card_id, estCardHeight(pc));
                const pathD = bezierEdgePath(fp, CARD_W, fh, { x: d.x, y: d.y }, DRAFT_CARD_W, th);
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
                      onContextMenu={(ev) => {
                        ev.preventDefault();
                        ev.stopPropagation();
                        setSelectedEdge({ kind: "draft_commit", draftId: d.id, parentCommitId: pid, ord });
                        const edgeItems: ContextMenuItem[] = [];
                        if (ord > 0) {
                          edgeItems.push({
                            key: "promote",
                            label: t("Promote to primary"),
                            icon: "spark",
                            onSelect: () => {
                              setDrafts((prev) =>
                                prev.map((x) =>
                                  x.id === d.id
                                    ? { ...x, parentIds: [pid, ...x.parentIds.filter((p) => p !== pid)] }
                                    : x
                                )
                              );
                              setSelectedEdge(null);
                              onToast(t("Promoted to primary parent (ord=0) for prompt cache"), "ok");
                            },
                          });
                        }
                        edgeItems.push({
                          key: "del-draft-edge",
                          label: t("Remove edge"),
                          icon: "trash",
                          danger: true,
                          onSelect: () => {
                            setDrafts((prev) =>
                              prev.map((x) =>
                                x.id === d.id ? { ...x, parentIds: x.parentIds.filter((p) => p !== pid) } : x
                              )
                            );
                            setSelectedEdge(null);
                            onToast(t("Disconnected wire"), "ok");
                          },
                        });
                        setCtxMenu({ x: ev.clientX, y: ev.clientY, ariaLabel: t("Context menu"), items: edgeItems });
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
                const pathD = bezierEdgePath(fp, fs.w, fh, { x: d.x, y: d.y }, DRAFT_CARD_W, th);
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
                      onContextMenu={(ev) => {
                        ev.preventDefault();
                        ev.stopPropagation();
                        setSelectedEdge({ kind: "draft_node", draftId: d.id, nodeId: nid });
                        setCtxMenu({
                          x: ev.clientX,
                          y: ev.clientY,
                          ariaLabel: t("Context menu"),
                          items: [
                            {
                              key: "del-dn",
                              label: t("Remove edge"),
                              icon: "trash",
                              danger: true,
                              onSelect: () => {
                                setDrafts((prev) =>
                                  prev.map((x) =>
                                    x.id === d.id ? { ...x, nodeIds: x.nodeIds.filter((id) => id !== nid) } : x
                                  )
                                );
                                setSelectedEdge(null);
                                onToast(t("Disconnected live node"), "ok");
                              },
                            },
                          ],
                        });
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
                isSelected={selectedCardId === n.id}
                isDragging={draggingId === n.id}
                isFlashing={flashCardId === n.id}
                dropCls={dropCls}
                onMeasure={measureCardRef(n.id)}
                onSelect={() => {
                  setSelectedCardId(n.id);
                  setCtxMenu(null);
                }}
                onContextMenu={(e) => {
                  const items: ContextMenuItem[] = [];
                  if (n.kind === "doc" && onOpenDoc) {
                    items.push({
                      key: "open-doc",
                      label: locale === "zh" ? "全页编辑文档" : "Open Doc Editor",
                      icon: "expand",
                      onSelect: () => onOpenDoc(n.id),
                    });
                  }
                  if (n.kind === "artifact") {
                    items.push({
                      key: "wb",
                      label: t("Open Workbench"),
                      icon: "expand",
                      onSelect: () => setWorkbenchNodeId(n.id),
                    });
                    items.push({
                      key: "dup",
                      label: t("Duplicate"),
                      icon: "gitBranch",
                      onSelect: () => void handleForkArtifactNode(n),
                    });
                  }
                  items.push({
                    key: "comments",
                    label: t("Comments"),
                    icon: "message",
                    onSelect: () => {
                      if (n.kind === "artifact") setWorkbenchNodeId(n.id);
                      else setCommentsNode(n);
                    },
                  });
                  items.push({
                    key: "ask",
                    label: t("Ask AI with this"),
                    icon: "spark",
                    onSelect: () => handleAskAiFromNode(n),
                  });
                  items.push({ type: "separator", key: "sep-del" });
                  items.push({
                    key: "del",
                    label: t("Delete"),
                    icon: "trash",
                    shortcut: "⌫",
                    danger: true,
                    onSelect: () => setPendingDelete({ kind: "live_node", node: n }),
                  });
                  setCtxMenu({ x: e.clientX, y: e.clientY, ariaLabel: n.title || t("Context menu"), items });
                }}
                onStartDrag={(e) => startCardDrag(e, n.id, "live_node", p)}
                onStartResize={(e) => startLiveResize(e, n)}
                onStartWire={(e) => startWireFromLiveNode(e, n)}
                onAskAi={handleAskAiFromNode}
                onOpenWorkbench={(id) => setWorkbenchNodeId(id)}
                onOpenDoc={onOpenDoc}
                onOpenComments={(node) => setCommentsNode(node)}
                onEnterCanvas={onEnterCanvas}
                onForkArtifact={(node) => void handleForkArtifactNode(node)}
                onDelete={(node) => setPendingDelete({ kind: "live_node", node })}
                onRefreshGraph={onRefreshGraph}
                onToast={onToast}
              />
            );
          })}

          {/* Committed Server Cards (Turns, Checkpoints) */}
          {visibleServerCards.map((card) => {
            const pos = getServerPos(card);
            const orderNum = activeOrderMap.get(card.card_id);
            const isOnActive = activeAncestorSet.has(card.card_id);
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
                : null;

            const cardTitle =
              card.title ||
              (card.kind === "turn"
                ? card.user_preview?.slice(0, 22) || t("Turn")
                : card.kind === "checkpoint"
                  ? t("Checkpoint")
                  : card.card_id.slice(0, 12));

            const isCollapsed = Boolean(card.layout.collapsed);
            const isOrphan = !card.attached;

            return (
              <div
                key={card.card_id}
                ref={measureCardRef(card.card_id)}
                data-card-id={card.card_id}
                class={`canvas-card card-kind-${card.kind} ${selectedCardId === card.card_id ? "is-selected" : ""} ${isOnActive ? "is-on-active" : ""} ${isActiveHead ? "is-active-head" : ""} ${isAnyRunning ? "is-running" : ""} ${isCovered ? "is-covered" : ""} ${isCollapsed ? "is-collapsed" : ""} ${isOrphan ? "is-orphan" : ""} ${draggingId === card.card_id ? "is-dragging" : ""} ${dropCls} ${isLod ? "is-lod" : ""} ${flashCardId === card.card_id ? "is-flash" : ""}`}
                style={`width:${CARD_W}px;transform:translate3d(${pos.x}px,${pos.y}px,0);`}
                onPointerDown={(e) => {
                  setSelectedCardId(card.card_id);
                  setCtxMenu(null);
                  startCardDrag(e, card.card_id, "commit", pos);
                }}
                onContextMenu={(e) => {
                  if (shouldAllowNativeContextMenu(e)) return;
                  e.preventDefault();
                  e.stopPropagation();
                  setSelectedCardId(card.card_id);
                  const menuItems: ContextMenuItem[] = [
                    {
                      key: "details",
                      label: t("View details"),
                      icon: "eye",
                      onSelect: () => setDetailCard(card),
                    },
                    {
                      key: "continue",
                      label: t("Continue with AI"),
                      icon: "spark",
                      onSelect: () => {
                        const id = spawnDraftTurn([card.head_commit_id], [], {
                          x: pos.x,
                          y: pos.y + getHeight(card.card_id, estCardHeight(card)) + 44,
                        });
                        setSelectedCardId(id);
                      },
                    },
                    {
                      key: "fork",
                      label: t("Fork from here"),
                      icon: "gitBranch",
                      onSelect: () => {
                        void onCreateBranch({
                          from_branch_id: activeBranch?.id,
                          canvas_id: effectiveCanvasId || undefined,
                          head_commit_id: card.head_commit_id,
                        }).then((br) => {
                          if (br) onToast(t("Forked from this turn"), "ok");
                        });
                      },
                    },
                    {
                      key: "collapse",
                      label: isCollapsed ? t("Expand card") : t("Collapse card"),
                      icon: isCollapsed ? "chevronDown" : "chevron",
                      onSelect: () => handleToggleCollapseCard(card),
                    },
                  ];
                  if (isOrphan) {
                    menuItems.push({ type: "separator", key: "sep-del" });
                    menuItems.push({
                      key: "delete-orphan",
                      label: t("Delete turn"),
                      icon: "trash",
                      shortcut: "⌫",
                      danger: true,
                      onSelect: () => setPendingDelete({ kind: "orphan_card", card }),
                    });
                  }
                  setCtxMenu({ x: e.clientX, y: e.clientY, ariaLabel: cardTitle, items: menuItems });
                }}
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
                          title={`${br.title || br.id} (${br.status}) — ${t("Double-click to open chat")}`}
                          onClick={(e) => {
                            e.stopPropagation();
                            onSelectBranch(br.id);
                          }}
                          onDblClick={(e) => {
                            e.stopPropagation();
                            onOpenBranchChat?.(br.id);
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

                <div
                  class="canvas-card-head"
                  data-drag-handle="1"
                  onDblClick={(e) => {
                    e.stopPropagation();
                    handleToggleCollapseCard(card);
                  }}
                >
                  <div class="canvas-card-head-left">
                    {orderNum != null && <span class="canvas-order-badge mono">#{orderNum}</span>}
                    {kindBadge && <span class={`canvas-kind-tag ${kindBadge.cls}`}>{kindBadge.text}</span>}
                    <span class="canvas-card-title truncate">
                      {cardTitle}
                    </span>
                  </div>
                  <div class="canvas-card-head-actions">
                    {isCovered && <span class="pill xs">{t("Compacted")}</span>}
                    <button
                      type="button"
                      class="btn-icon btn-xs hover-reveal"
                      title={isCollapsed ? t("Expand card") : t("Collapse card")}
                      aria-label={isCollapsed ? t("Expand card") : t("Collapse card")}
                      onPointerDown={(e) => e.stopPropagation()}
                      onClick={(e) => {
                        e.stopPropagation();
                        handleToggleCollapseCard(card);
                      }}
                    >
                      <Icon n={isCollapsed ? "chevronDown" : "chevron"} s={12} />
                    </button>
                    {isOrphan && (
                      <button
                        type="button"
                        class="btn-icon btn-xs hover-reveal"
                        title={t("Delete turn")}
                        aria-label={t("Delete turn")}
                        onPointerDown={(e) => e.stopPropagation()}
                        onClick={(e) => {
                          e.stopPropagation();
                          setPendingDelete({ kind: "orphan_card", card });
                        }}
                      >
                        <Icon n="trash" s={12} />
                      </button>
                    )}
                  </div>
                </div>

                {!isLod && !isCollapsed && (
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
                              <span class="canvas-qa-label">{locale === "zh" ? "问" : "Q"}</span>
                              <p class="canvas-qa-text">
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
                              <span class="canvas-qa-label">{locale === "zh" ? "答" : "A"}</span>
                              <p class="canvas-qa-text">
                                {card.assistant_preview}
                              </p>
                            </div>
                          ) : (
                            <div class="canvas-qa-a">
                              <span class="canvas-qa-label">{locale === "zh" ? "答" : "A"}</span>
                              <p class="canvas-qa-text muted">
                                {card.status === "running" ? t("Working…") : t("Queued / awaiting model…")}
                              </p>
                            </div>
                          )}
                        </>
                      ) : (
                        <p class="canvas-block-preview">
                          {card.text_preview || t("(empty)")}
                        </p>
                      )}
                    </div>

                    {(frozenPointersByCardId.get(card.card_id)?.length ?? 0) > 0 && (
                      <div class="canvas-frozen-ptrs">
                        {frozenPointersByCardId.get(card.card_id)!.map((fp) => (
                          <button
                            key={fp.pointer_id}
                            type="button"
                            class="canvas-frozen-ptr-chip"
                            title={locale === "zh" ? "原块已删除或位于其他画布 — 点击查看冻结快照" : "Block deleted or on another canvas — click to inspect frozen snapshot"}
                            onPointerDown={(e) => e.stopPropagation()}
                            onClick={(e) => {
                              e.stopPropagation();
                              setInspectPointerId(fp.pointer_id);
                            }}
                          >
                            <Icon n="archive" s={11} />
                            <span class="truncate">{fp.target_title || fp.from_block_id}</span>
                            <span class="xs muted">{fp.target_deleted ? (locale === "zh" ? "已冻结" : "Frozen") : (locale === "zh" ? "快照" : "Snap")}</span>
                          </button>
                        ))}
                      </div>
                    )}

                    <div class="canvas-card-foot">
                      <div class="canvas-card-meta mono">
                        {card.kind === "turn" ? (
                          <>
                            <span>{card.step_count} {t("steps")}</span>
                            {card.tool_call_count > 0 && <span>{card.tool_call_count} {t("tools")}</span>}
                            {card.total_cost_nano_usd > 0 && <span>{formatCost(card.total_cost_nano_usd)}</span>}
                          </>
                        ) : (
                          <span>{t("Checkpoint")}</span>
                        )}
                      </div>
                      <div class="canvas-card-btns" />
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
                class={`canvas-card card-kind-draft_turn ${selectedCardId === d.id ? "is-selected" : ""} ${draggingId === d.id ? "is-dragging" : ""} ${dropCls} ${isLod ? "is-lod" : ""} ${flashCardId === d.id ? "is-flash" : ""}`}
                style={`width:${DRAFT_CARD_W}px;transform:translate3d(${d.x}px,${d.y}px,0);`}
                onPointerDown={(e) => {
                  setSelectedCardId(d.id);
                  setCtxMenu(null);
                  startCardDrag(e, d.id, "draft", { x: d.x, y: d.y });
                }}
                onContextMenu={(e) => {
                  if (shouldAllowNativeContextMenu(e)) return;
                  e.preventDefault();
                  e.stopPropagation();
                  setSelectedCardId(d.id);
                  setCtxMenu({
                    x: e.clientX,
                    y: e.clientY,
                    ariaLabel: d.title || t("Ask AI"),
                    items: [
                      {
                        key: "run",
                        label: t("Send now"),
                        icon: "play",
                        shortcut: "⌘↵",
                        disabled: runningThis || !d.text.trim(),
                        onSelect: () => void handleRunDraftTurn(d.id),
                      },
                      { type: "separator", key: "sep-del" },
                      {
                        key: "remove",
                        label: t("Remove draft"),
                        icon: "trash",
                        shortcut: "⌫",
                        danger: true,
                        onSelect: () => {
                          setSelectedCardId(null);
                          setDrafts((prev) => prev.filter((x) => x.id !== d.id));
                        },
                      },
                    ],
                  });
                }}
              >
                <span class={`canvas-port canvas-port-in ${dropCls === "is-drop-valid" ? "is-hot" : ""}`} aria-hidden="true" />

                <div class="canvas-card-head" data-drag-handle="1">
                  <div class="canvas-card-head-left">
                    <span class="canvas-kind-tag tag-draft_turn">
                      <Icon n="spark" s={12} />
                      <span>{t("Ask AI")}</span>
                    </span>
                    <span class="canvas-card-title truncate">{d.title !== t("Draft QA") ? d.title : ""}</span>
                  </div>
                  <button
                    type="button"
                    class="btn-icon btn-xs hover-reveal"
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
                    {(d.parentIds.length > 0 || d.nodeIds.length > 0) && (
                      <div class="canvas-draft-parents">
                        {d.parentIds.map((pid, idx) => {
                          const pc = cardByCommitId.get(pid);
                          const label = pc?.title || pc?.user_preview?.slice(0, 14) || t("Turn");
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
                                {label}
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
                          const label = ln?.title || t("Note");
                          return (
                            <span key={nid} class="canvas-parent-chip is-live-node" title={t("Live node snapshot will be frozen into this turn")}>
                              <Icon n="paperclip" s={11} />
                              <span class="canvas-chip-label truncate">{label}</span>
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
                      </div>
                    )}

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

        {/* Floating Bottom-Center Creation Dock (Figma / Affine style) */}
        <div class="node-dock no-scrollbar" role="toolbar" aria-label={t("Drag nodes")}>
          {builtinPalette.map((it, idx) => (
            <>
              {idx === 5 && <span class="dock-sep" aria-hidden="true" />}
              <div
                key={it.kind}
                class={`palette-node ${it.accent ? "is-accent" : ""}`}
                data-palette-kind={it.kind}
                role="button"
                tabIndex={0}
                title={it.tip}
                onPointerDown={(e) => startPaletteDrag(e, it.kind, it.label)}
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
                <Icon n={it.icon} s={14} />
                <span>{it.label}</span>
              </div>
            </>
          ))}
          {pluginKinds.length > 0 && (
            <>
              <span class="dock-sep" aria-hidden="true" />
              {pluginKinds.map((pk) => {
                const pIcon: IconName =
                  pk.icon === "git-pull-request" ? "gitPr" : pk.icon === "circle-dot" ? "circleDot" : "box";
                return (
                  <div
                    key={pk.kind}
                    class="palette-node is-plugin"
                    data-palette-kind={pk.kind}
                    style={`--pal-color:${pk.color}`}
                    role="button"
                    tabIndex={0}
                    title={pk.label}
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
                    <Icon n={pIcon} s={14} />
                    <span>{pk.label}</span>
                  </div>
                );
              })}
            </>
          )}
        </div>

        {/* Floating Bottom-Right Compact Zoom & View Pill */}
        <div class="canvas-controls">
          <button
            type="button"
            title={t("Zoom out")}
            aria-label={t("Zoom out")}
            onClick={() => zoomAround(1 / 1.2)}
          >
            <Icon n="minus" s={13} />
          </button>
          <button
            type="button"
            class="canvas-zoom-pct mono"
            title={t("Reset zoom (100%)")}
            onClick={() => setCam((c) => ({ ...c, scale: 1 }))}
          >
            {Math.round(cam.scale * 100)}%
          </button>
          <button
            type="button"
            title={t("Zoom in")}
            aria-label={t("Zoom in")}
            onClick={() => zoomAround(1.2)}
          >
            <Icon n="plus" s={13} />
          </button>
          <span class="tb-sep-v" aria-hidden="true" />
          <button
            type="button"
            title={t("Fit all nodes (F)")}
            aria-label={t("Fit")}
            onClick={() => fitView()}
          >
            <Icon n="fit" s={13} />
          </button>
          <button
            type="button"
            title={t("Auto topological layout")}
            aria-label={t("Layout")}
            onClick={() => void handleAutoLayout()}
          >
            <Icon n="layout" s={13} />
          </button>
          {activeBranch && (
            <button
              type="button"
              title={t("Focus active branch head")}
              aria-label={t("Focus")}
              onClick={focusActiveBranch}
            >
              <Icon n="crosshair" s={13} />
            </button>
          )}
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
                    ? selectedEdge.ord === 0
                      ? t("Primary wire (ord=0)")
                      : t("Secondary wire")
                    : selectedEdge.edge.ord === 0
                      ? t("Primary edge (ord=0)")
                      : t("Secondary edge")}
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

        {loading && totalCount === 0 && (
          <div class="canvas-empty">
            <div class="row gap-2 muted small">
              <Spinner size={14} />
              <span>{t("Loading…")}</span>
            </div>
          </div>
        )}

        {/* Minimal, Serene Empty State */}
        {!loading && totalCount === 0 && (
          <div class="canvas-empty">
            <div class="canvas-empty-icon">
              <Icon n="spark" s={20} />
            </div>
            <div class="canvas-empty-title">{t("Your Spatial Workspace")}</div>
            <div class="canvas-empty-actions">
              <button
                type="button"
                class="btn-primary btn-sm"
                onClick={() => {
                  const rect = viewportRef.current?.getBoundingClientRect();
                  const w = rect ? screenToWorld(rect.left + rect.width / 2, rect.top + rect.height / 2) : { x: 120, y: 120 };
                  void createLiveNodeAt("doc", { x: w.x - 170, y: w.y - 110 });
                }}
              >
                <Icon n="fileText" s={14} />
                <span>{locale === "zh" ? "新建文档" : "New Doc"}</span>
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
                onClick={() => {
                  const rect = viewportRef.current?.getBoundingClientRect();
                  const w = rect ? screenToWorld(rect.left + rect.width / 2, rect.top + rect.height / 2) : { x: 160, y: 120 };
                  void createLiveNodeAt("csv", { x: w.x - 190, y: w.y - 110 });
                }}
              >
                <Icon n="table" s={14} />
                <span>{locale === "zh" ? "新建 CSV" : "New CSV"}</span>
              </button>
              <button
                type="button"
                class="btn-ghost btn-sm"
                onClick={() => {
                  const rect = viewportRef.current?.getBoundingClientRect();
                  const w = rect ? screenToWorld(rect.left + rect.width / 2, rect.top + rect.height / 2) : { x: 160, y: 120 };
                  void createLiveNodeAt("tsv", { x: w.x - 190, y: w.y - 110 });
                }}
              >
                <Icon n="table" s={14} />
                <span>{locale === "zh" ? "新建 TSV" : "New TSV"}</span>
              </button>
            </div>
            {err && <div class="err-inline small">{err}</div>}
          </div>
        )}
      </div>
      )}

      {/* Unified Top-Layer Right-Click Context Menu */}
      <ContextMenu menu={ctxMenu} onClose={() => setCtxMenu(null)} />

      {/* Drag Ghost for Creation Dock */}
      {paletteDrag && paletteDrag.moved && (
        <div
          class="palette-ghost"
          data-kind={paletteDrag.kind}
          style={`left:${paletteDrag.clientX}px;top:${paletteDrag.clientY}px;`}
        >
          <strong style="font-size:13px">{paletteDrag.label}</strong>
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
            {artifactStarters.map((st) => (
              <button
                key={st.type}
                type="button"
                class="art-starter-card"
                onClick={() => void handlePickArtifactStarter(st)}
              >
                <div class="row gap-1" style="width:100%">
                  <Icon n={st.icon} s={15} />
                  <strong>{st.label}</strong>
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
          setSelectedCardId(forked.id);
        }}
        onToast={onToast}
        onClose={() => setWorkbenchNodeId(null)}
      />

      {/* Lightweight Comments Modal for Non-Artifact Blocks */}
      <NodeCommentsModal
        node={commentsNode}
        onChanged={onRefreshGraph}
        onToast={onToast}
        onClose={() => setCommentsNode(null)}
      />

      {/* One-Shot Pointer Frozen Snapshot Inspector Modal */}
      <PointerInspectorModal
        pointerId={inspectPointerId}
        onJumpToBlock={(bid) => {
          if (liveNodeById.has(bid)) {
            flyToAny(bid);
            setSelectedCardId(bid);
          } else if (onLocateNode) {
            onLocateNode(bid);
          }
        }}
        onChanged={onRefreshGraph}
        onToast={onToast}
        onClose={() => setInspectPointerId(null)}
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
        onClose={() => setDetailCard(null)}
      />

      {/* Destructive Canvas Node / Turn Delete Guard */}
      <ConfirmDialog
        open={Boolean(pendingDelete)}
        title={
          pendingDelete?.kind === "live_node"
            ? `${t("Delete")} "${pendingDelete.node.title || pendingDelete.node.kind}"?`
            : t("Delete history card?")
        }
        description={
          pendingDelete?.kind === "live_node"
            ? t("This permanently deletes the canvas node and its linked comments from the workspace.")
            : t("This permanently removes this unattached turn card from history.")
        }
        confirmLabel={t("Delete permanently")}
        danger
        onConfirm={async () => {
          const target = pendingDelete;
          if (!target) return;
          setSelectedCardId(null);
          if (target.kind === "live_node") {
            await handleDeleteLiveNode(target.node);
          } else {
            await handleDeleteOrphanCard(target.card);
          }
          setPendingDelete(null);
        }}
        onCancel={() => setPendingDelete(null)}
      />
    </div>
  );
}
