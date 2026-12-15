import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { errorMessage } from "../shared/errors.ts";
import { formatRelTimeLoc, useI18n } from "../shared/i18n.ts";
import { Icon, type IconName } from "../ui/Icons.tsx";
import type { BranchInfo, SkillSummary } from "../shared/types.ts";
import { EmptyState, ModalDialog, SkeletonLines, useImeGuard } from "../ui/ui.tsx";
import { useDirectoryEntries } from "../vfs/useDirectoryEntries.ts";
import { listenWorkspace } from "../shared/eventsBus.ts";
import { classifyVfsEntry } from "../vfs/vfsUtils.ts";
import * as skillsApi from "../api/skills.ts";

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
  onOpenDoc: (entryId: string) => void;
  onOpenVfsPath: (path: string) => void;
  onOpenSkill: (skillName: string) => void;
  onClose: () => void;
}

interface PaletteEntry {
  key: string;
  group: "actions" | "branches" | "files" | "skills";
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
  onOpenDoc,
  onOpenVfsPath,
  onOpenSkill,
  onClose,
}: CommandPaletteProps) {
  const { locale, t } = useI18n();
  const inputRef = useRef<HTMLInputElement>(null);
  const listRef = useRef<HTMLDivElement>(null);
  const [query, setQuery] = useState("");
  const ime = useImeGuard();
  const [skills, setSkills] = useState<SkillSummary[]>([]);
  const [skillError, setSkillError] = useState("");
  const term = query.trim();
  const searching = Boolean(term);
  const lastSlash = term.lastIndexOf("/");
  const searchDir = term.startsWith("/") && lastSlash > 0 ? term.slice(0, lastSlash) : "/";
  const { entries: files, error: fileError, loading } = useDirectoryEntries(open ? searchDir : null, searching, searching ? 100 : 0);
  const [selIdx, setSelIdx] = useState(0);

  useEffect(() => {
    if (!open) return;
    setQuery("");
    setSelIdx(0);
    const frame = requestAnimationFrame(() => inputRef.current?.focus({ preventScroll: true }));
    let request: AbortController | null = null;
    const loadSkills = () => {
      request?.abort();
      const ctrl = new AbortController();
      request = ctrl;
      setSkillError("");
      skillsApi.listVfsSkills({ signal: ctrl.signal })
        .then((res) => { if (!ctrl.signal.aborted) setSkills(res.skills); })
        .catch((e) => { if (!ctrl.signal.aborted) setSkillError(errorMessage(e)); });
    };
    setSkills([]);
    loadSkills();
    const stop = listenWorkspace((...[name]) => {
      if (name === "skills.updated" || name === "resync") loadSkills();
    });
    return () => { cancelAnimationFrame(frame); stop(); request?.abort(); };
  }, [open]);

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

    const skillQuery = q.replace(/^\//, "");
    for (const sk of skills.filter((sk) =>
      `${sk.name} ${sk.description}`.toLowerCase().includes(skillQuery)
    ).slice(0, q ? 8 : 4)) {
      out.push({
        key: `sk:${sk.name}`,
        group: "skills",
        icon: "bookOpen",
        label: `/${sk.name}`,
        sub: sk.description,
        onSelect: () => { onClose(); onOpenSkill(sk.name); },
      });
    }

    for (const file of files.filter((file) => file.path.toLowerCase().includes(q)).slice(0, q ? 16 : 6)) {
      const info = classifyVfsEntry(file);
      out.push({
        key: `entry:${file.entry_id || file.path}`,
        group: "files",
        icon: info.icon,
        label: file.name,
        sub: file.path,
        badge: locale === "zh" ? info.labelZh : info.labelEn,
        onSelect: () => {
          onClose();
          if (info.category === "markdown" && file.entry_id) onOpenDoc(file.entry_id);
          else onOpenVfsPath(file.path);
        },
      });
    }

    return out;
  }, [query, actions, branches, activeBranchId, skills, files, locale, t, onClose, onSelectBranch, onOpenDoc, onOpenVfsPath, onOpenSkill]);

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
    return t("Workspace Files");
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
          placeholder={locale === "zh" ? "搜索文件、技能、对话或命令…" : "Search files, skills, conversations or commands…"}
          aria-label={t("Command Palette")}
          role="combobox"
          aria-autocomplete="list"
          aria-expanded={open}
          aria-controls="command-results"
          aria-activedescendant={entries[selIdx] ? `command-result-${selIdx}` : undefined}
          onCompositionStart={ime.onCompositionStart}
          onCompositionEnd={ime.onCompositionEnd}
          onInput={(e) => setQuery(e.currentTarget.value)}
          onKeyDown={(e) => {
            if (ime.isImeEnter(e)) {
              e.stopPropagation();
              if (e.key === "Escape") e.preventDefault();
              return;
            }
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

      {skillError && <div class="err-inline small" role="status">{t("Global Skills")} · {skillError}</div>}
      {fileError && <div class="err-inline small" role="status">{t("Workspace Files")} · {fileError}</div>}
      <div id="command-results" ref={listRef} class="cmd-list no-scrollbar" role="listbox" aria-label={t("Command Palette")}>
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
                  id={`command-result-${idx}`}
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
