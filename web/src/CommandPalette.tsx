import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { apiFetch } from "./api.ts";
import { formatRelTimeLoc, useI18n } from "./i18n.ts";
import { Icon, type IconName } from "./Icons.tsx";
import type { BranchInfo, GraphSearchResp, GraphSearchResult } from "./types.ts";
import { EmptyState, ModalDialog, SkeletonLines } from "./ui.tsx";

export interface CommandPaletteAction {
  id: string;
  label: string;
  hint?: string;
  icon: IconName;
  shortcut?: string;
  keywords?: string;
  onRun: () => void;
}

export interface CommandPaletteProps {
  open: boolean;
  branches: BranchInfo[];
  activeBranchId: string | null;
  actions: CommandPaletteAction[];
  onSelectBranch: (branchId: string) => void;
  onLocateNode: (nodeId: string) => void;
  onLocateCommit: (cardId: string, commitId?: string | null, canvasId?: string | null) => void;
  onOpenSkill: (skillName: string) => void;
  onClose: () => void;
}

interface PaletteEntry {
  key: string;
  group: "actions" | "branches" | "canvas" | "skills";
  icon: IconName;
  label: string;
  sub?: string;
  badge?: string;
  shortcut?: string;
  active?: boolean;
  onSelect: () => void;
}

export function CommandPalette({
  open,
  branches,
  activeBranchId,
  actions,
  onSelectBranch,
  onLocateNode,
  onLocateCommit,
  onOpenSkill,
  onClose,
}: CommandPaletteProps) {
  const { locale, t } = useI18n();
  const inputRef = useRef<HTMLInputElement>(null);
  const listRef = useRef<HTMLDivElement>(null);
  const [query, setQuery] = useState("");
  const [remoteResults, setRemoteResults] = useState<GraphSearchResult[]>([]);
  const [loading, setLoading] = useState(false);
  const [selIdx, setSelIdx] = useState(0);

  useEffect(() => {
    if (!open) return;
    setQuery("");
    setSelIdx(0);
    requestAnimationFrame(() => inputRef.current?.focus({ preventScroll: true }));
  }, [open]);

  useEffect(() => {
    if (!open) return;
    const ctrl = new AbortController();
    const q = query.trim();
    setLoading(true);
    const timer = setTimeout(() => {
      const qs = new URLSearchParams({ q, limit: "30" });
      apiFetch<GraphSearchResp>(`/graph/search?${qs.toString()}`, { signal: ctrl.signal })
        .then((res) => {
          if (ctrl.signal.aborted) return;
          setRemoteResults(res.results || []);
          setLoading(false);
        })
        .catch(() => {
          if (!ctrl.signal.aborted) setLoading(false);
        });
    }, q ? 80 : 0);
    return () => {
      clearTimeout(timer);
      ctrl.abort();
    };
  }, [open, query]);

  const entries = useMemo<PaletteEntry[]>(() => {
    const q = query.trim().toLowerCase();
    const out: PaletteEntry[] = [];

    // 1. Quick actions
    const matchedActions = actions.filter((a) => {
      if (!q) return true;
      return `${a.label} ${a.hint || ""} ${a.keywords || ""}`.toLowerCase().includes(q);
    });
    for (const a of matchedActions) {
      out.push({
        key: `act:${a.id}`,
        group: "actions",
        icon: a.icon,
        label: a.label,
        sub: a.hint,
        shortcut: a.shortcut,
        onSelect: () => {
          onClose();
          a.onRun();
        },
      });
    }

    // 2. Conversations (instant local search over branches)
    const sortedBranches = branches.toSorted((a, b) => (b.updated_at || 0) - (a.updated_at || 0));
    const matchedBranches = sortedBranches
      .filter((b) => {
        if (!q) return true;
        const title = (b.title || t("Untitled branch")).toLowerCase();
        return title.includes(q) || b.id.toLowerCase().includes(q);
      })
      .slice(0, q ? 12 : 6);

    for (const b of matchedBranches) {
      out.push({
        key: `br:${b.id}`,
        group: "branches",
        icon: "chat",
        label: b.title || t("Untitled branch"),
        sub: formatRelTimeLoc(b.updated_at || b.created_at, locale),
        active: b.id === activeBranchId,
        onSelect: () => {
          onClose();
          onSelectBranch(b.id);
        },
      });
    }

    // 3. Remote Skills
    const skills = remoteResults.filter((r) => r.type === "skill").slice(0, q ? 8 : 4);
    for (const sk of skills) {
      out.push({
        key: `sk:${sk.id}`,
        group: "skills",
        icon: "bookOpen",
        label: `/${sk.label}`,
        sub: sk.sub,
        onSelect: () => {
          onClose();
          onOpenSkill(sk.id);
        },
      });
    }

    // 4. Remote Workspace Blocks & Commits
    const canvasItems = remoteResults
      .filter((r) => r.type === "block" || r.type === "commit")
      .slice(0, q ? 12 : 6);

    const kindBadge = (k?: string) =>
      k === "doc"
        ? locale === "zh"
          ? "文档"
          : "Doc"
        : k === "artifact"
          ? t("Artifact")
          : k === "file"
            ? locale === "zh"
              ? "文件"
              : "File"
            : k === "canvas"
              ? locale === "zh"
                ? "画布"
                : "Canvas"
              : k === "turn"
                ? t("Turn")
                : k === "checkpoint"
                  ? t("Checkpoint")
                  : k || t("Node");

    const kindIcon = (r: GraphSearchResult): IconName => {
      if (r.type === "commit") return "gitBranch";
      if (r.kind === "artifact") return "spark";
      if (r.kind === "doc") return "fileText";
      if (r.kind === "file") return "paperclip";
      if (r.kind === "canvas") return "network";
      return "box";
    };

    for (const item of canvasItems) {
      out.push({
        key: `${item.type}:${item.id}`,
        group: "canvas",
        icon: kindIcon(item),
        label: item.label,
        sub: item.sub,
        badge: kindBadge(item.kind),
        onSelect: () => {
          onClose();
          if (item.type === "block") {
            onLocateNode(item.block_id || item.id);
          } else {
            onLocateCommit(item.card_id || item.id, item.commit_id, item.canvas_id);
          }
        },
      });
    }

    return out;
  }, [query, actions, branches, activeBranchId, remoteResults, locale, t, onClose, onSelectBranch, onLocateNode, onLocateCommit, onOpenSkill]);

  useEffect(() => {
    setSelIdx(0);
  }, [query, entries.length]);

  useEffect(() => {
    if (!open || !listRef.current) return;
    const activeEl = listRef.current.querySelector<HTMLElement>('[data-pal-active="true"]');
    activeEl?.scrollIntoView({ block: "nearest" });
  }, [selIdx, open]);

  const groupTitle = (g: PaletteEntry["group"]): string => {
    if (g === "actions") return t("Quick actions");
    if (g === "branches") return t("Conversations");
    if (g === "skills") return t("Global Skills");
    return t("Canvas & Commits");
  };

  let lastGroup: PaletteEntry["group"] | null = null;

  return (
    <ModalDialog
      open={open}
      onClose={onClose}
      ariaLabel={t("Command Palette")}
      className="modal modal-compact cmd-palette-modal"
    >
      <div class="cmd-head">
        <Icon n="search" s={15} cls="muted" />
        <input
          ref={inputRef}
          type="text"
          class="cmd-input"
          value={query}
          placeholder={t("Search conversations, canvas nodes, skills, or commands…")}
          aria-label={t("Command Palette")}
          onInput={(e) => setQuery(e.currentTarget.value)}
          onKeyDown={(e) => {
            if (e.key === "ArrowDown") {
              e.preventDefault();
              setSelIdx((i) => (entries.length ? (i + 1) % entries.length : 0));
            } else if (e.key === "ArrowUp") {
              e.preventDefault();
              setSelIdx((i) => (entries.length ? (i - 1 + entries.length) % entries.length : 0));
            } else if (e.key === "Enter" && entries[selIdx]) {
              e.preventDefault();
              entries[selIdx].onSelect();
            }
          }}
        />
        {query && (
          <button
            type="button"
            class="btn-icon btn-xs"
            aria-label={t("Clear filter")}
            onClick={() => {
              setQuery("");
              inputRef.current?.focus();
            }}
          >
            <Icon n="x" s={12} />
          </button>
        )}
        <kbd class="kbd-chip">Esc</kbd>
      </div>

      <div ref={listRef} class="cmd-list no-scrollbar" role="listbox" aria-label={t("Command Palette")}>
        {loading && entries.length === 0 ? (
          <div style="padding:12px 16px">
            <SkeletonLines rows={4} compact />
          </div>
        ) : entries.length === 0 ? (
          <EmptyState
            compact
            icon="search"
            title={t("No matching results")}
            description={t("Try another keyword or clear the query to see quick actions.")}
            actions={
              query ? (
                <button type="button" class="btn-ghost btn-xs" onClick={() => setQuery("")}>
                  {t("Clear filter")}
                </button>
              ) : undefined
            }
          />
        ) : (
          entries.map((entry, idx) => {
            const showHeader = entry.group !== lastGroup;
            lastGroup = entry.group;
            const isSel = idx === selIdx;
            return (
              <div key={entry.key}>
                {showHeader && <div class="cmd-group-label">{groupTitle(entry.group)}</div>}
                <button
                  type="button"
                  role="option"
                  aria-selected={isSel}
                  data-pal-active={isSel ? "true" : undefined}
                  class={`cmd-item ${isSel ? "is-sel" : ""}`}
                  onMouseEnter={() => setSelIdx(idx)}
                  onClick={entry.onSelect}
                >
                  <span class={`cmd-item-ic ${entry.active ? "is-accent" : ""}`}>
                    <Icon n={entry.icon} s={14} />
                  </span>
                  <span class="cmd-item-copy">
                    <span class="cmd-item-label truncate">{entry.label}</span>
                    {entry.sub && <span class="cmd-item-sub truncate">{entry.sub}</span>}
                  </span>
                  {entry.active && <span class="pill pill-running xs">{t("Active")}</span>}
                  {entry.badge && <span class="pill xs">{entry.badge}</span>}
                  {entry.shortcut && <kbd class="kbd-chip">{entry.shortcut}</kbd>}
                </button>
              </div>
            );
          })
        )}
      </div>

      <div class="cmd-foot">
        <span class="cmd-foot-hint">
          <kbd class="kbd-chip">↑↓</kbd>
          <span>{t("Navigate")}</span>
        </span>
        <span class="cmd-foot-hint">
          <kbd class="kbd-chip">↵</kbd>
          <span>{t("Open item")}</span>
        </span>
        <span class="cmd-foot-hint">
          <kbd class="kbd-chip">Esc</kbd>
          <span>{t("Close")}</span>
        </span>
      </div>
    </ModalDialog>
  );
}
