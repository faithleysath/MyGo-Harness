import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import { apiFetch, copyText, errorMessage } from "./api.ts";
import { useI18n } from "./i18n.ts";
import type { Msg } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { SkillEditor } from "./SkillEditor.tsx";
import type { SkillSummary } from "./types.ts";
import { listenWorkspace } from "./useVfsListing.ts";
import {
  ConfirmDialog,
  ContextMenu,
  EmptyState,
  SkeletonLines,
  shouldAllowNativeContextMenu,
  useImeGuard,
} from "./ui.tsx";
import type { ContextMenuState } from "./ui.tsx";
import { VfsExplorer } from "./VfsExplorer.tsx";

export interface LibraryViewProps {
  tab: "skills" | "vfs";
  selectedSkillHint?: string | null;
  vfsJumpPath?: string | null;
  onOpenDoc: (entryId: string) => void;
  onOpenCanvas?: (directoryId: string | null) => void;
  onSkillsCountChange?: (count: number) => void;
  onOpenVfsPath?: (path: string) => void;
  onVfsJumpHandled?: () => void;
  onDirtyChange?: (dirty: boolean) => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}

const SKILL_TEMPLATES: Record<string, { labelKey: Msg; description: string; content: string }> = {
  blank: {
    labelKey: "Blank Skill",
    description: "Reusable workflow instructions and scripts",
    content: `---
name: my-skill
description: Reusable workflow instructions and helper scripts
---

# Instructions

Describe when the agent should read this skill and the exact steps to follow.
`,
  },
  "html-artifact": {
    labelKey: "Interactive Web Guide",
    description: "High-craft single-page interactive HTML/CSS/JS artifacts with crisp typography",
    content: `---
name: html-artifact-craft
description: Design and build high-craft interactive HTML/CSS/JS artifacts
---

# Interactive Web Guide

Create a directory in the workspace VFS for this artifact. When updating it, use its existing path.

1. Put the page in \`index.html\` with local styles and scripts.
2. Use high-contrast type, a responsive layout, and controls appropriate to the content.
3. Read each existing file and pass its current \`base_revision\` when saving with \`PUT /vfs/file\`. Preserve other files in the directory.
4. Use \`POST /snapshots\` with the directory's real \`path\` and a short \`label\` to freeze a reviewable version.
`,
  },
  "slides-deck": {
    labelKey: "Slide Deck Guide",
    description: "Create crisp executive slide decks in deck.json format",
    content: `---
name: slides-deck-designer
description: Author clean 16:9 presentation decks stored as deck.json artifacts
---

# Slide Deck Guide

Write \`deck.json\` in the chosen workspace directory with this schema:

\`\`\`json
{
  "title": "Deck Title",
  "slides": [
    {
      "eyebrow": "SECTION",
      "title": "Headline (max 8 words)",
      "subtitle": "Optional concise subheadline",
      "bullets": ["Crisp takeaway 1", "Crisp takeaway 2", "Crisp takeaway 3"]
    }
  ]
}
\`\`\`

Keep at most 3–5 concise bullets per slide. Read the existing deck revision before saving with \`PUT /vfs/file\`. Supply its \`base_revision\` and take a directory snapshot with \`POST /snapshots\` using its current path.
`,
  },
};

interface PendingConfirm {
  title: string;
  description: string;
  confirmLabel: string;
  danger?: boolean;
  onConfirm: () => Promise<void> | void;
}

export function LibraryView({
  tab,
  selectedSkillHint = null,
  vfsJumpPath = null,
  onOpenDoc,
  onOpenCanvas,
  onSkillsCountChange,
  onOpenVfsPath,
  onVfsJumpHandled,
  onDirtyChange,
  onToast,
}: LibraryViewProps) {
  const { t } = useI18n();
  const ime = useImeGuard();

  // Skills state
  const [skills, setSkills] = useState<SkillSummary[]>([]);
  const [issues, setIssues] = useState<{entry_id: string; path: string; reason: string}[]>([]);
  const [skillsLoading, setSkillsLoading] = useState(true);
  const [skillQuery, setSkillQuery] = useState("");
  const [selectedSkill, setSelectedSkill] = useState<string | null>(selectedSkillHint);
  const [isSkillDirty, setSkillDirty] = useState(false);
  const skillsRequest = useRef<AbortController | null>(null);
  const creating = useRef(false);
  const [creatingSkill, setCreatingSkill] = useState(false);
  const [newSkillName, setNewSkillName] = useState("");
  const [newSkillTpl, setNewSkillTpl] = useState("blank");

  const [vfsDirty, setVfsDirty] = useState(false);
  const [ctxMenu, setCtxMenu] = useState<ContextMenuState | null>(null);
  const [confirmState, setConfirmState] = useState<PendingConfirm | null>(null);

  useEffect(() => {
    if (selectedSkillHint) {
      setSelectedSkill(selectedSkillHint);
    }
  }, [selectedSkillHint]);

  const loadSkills = useCallback(async () => {
    skillsRequest.current?.abort();
    const request = new AbortController();
    skillsRequest.current = request;
    setSkillsLoading(true);
    try {
      const { skills: list, conflicts } = await apiFetch<{ skills: SkillSummary[]; conflicts: typeof issues }>("/skills", { signal: request.signal });
      if (request.signal.aborted) return;
      setSkills(list);
      setIssues(conflicts);
      onSkillsCountChange?.(list.length);
    } catch (e) {
      if (!request.signal.aborted) onToast(errorMessage(e), "danger");
    } finally {
      if (!request.signal.aborted) setSkillsLoading(false);
    }
  }, [onSkillsCountChange, onToast]);

  useEffect(() => {
    if (tab !== "skills") return;
    void loadSkills();
    const unsubscribe = listenWorkspace((name, data) => {
      if (name === "skills.updated" || name === "resync" || (name === "workspace.changed" && data.entry_ids?.length)) void loadSkills();
    });
    return () => { unsubscribe(); skillsRequest.current?.abort(); };
  }, [tab, loadSkills]);

  useEffect(() => {
    if (tab === "skills" && !skillsLoading && !isSkillDirty && !skills.some((s) => s.name === selectedSkill)) {
      setSelectedSkill(skills[0]?.name ?? null);
    }
  }, [tab, skillsLoading, isSkillDirty, skills, selectedSkill]);

  useEffect(() => {
    onDirtyChange?.(tab === "skills" ? isSkillDirty : vfsDirty);
    return () => onDirtyChange?.(false);
  }, [tab, isSkillDirty, vfsDirty, onDirtyChange]);

  const guardUnsaved = (dirty: boolean, action: () => void) => {
    if (!dirty) {
      action();
      return;
    }
    setConfirmState({
      title: t("Discard unsaved changes?"),
      description: t("Your current edits have not been saved yet and will be lost."),
      confirmLabel: t("Discard changes"),
      danger: true,
      onConfirm: () => {
        setConfirmState(null);
        action();
      },
    });
  };

  const handleCreateSkill = async () => {
    const clean = newSkillName
      .trim()
      .toLowerCase()
      .replace(/[^a-z0-9-_]+/g, "-")
      .replace(/^-+|-+$/g, "");
    if (creating.current) return;
    if (!/^[a-z0-9][a-z0-9_-]{0,63}$/.test(clean)) {
      onToast(t("Enter a valid skill name (lowercase letters, digits, hyphens)"), "danger");
      return;
    }
    const tpl = SKILL_TEMPLATES[newSkillTpl] || SKILL_TEMPLATES.blank;
    const content = tpl.content.replace(/^name:\s*.+$/m, `name: ${clean}`);
    creating.current = true;
    try {
      const created = await apiFetch<SkillSummary>("/skills", {
        method: "POST",
        body: { name: clean, description: tpl.description, content },
      });
      setCreatingSkill(false);
      setNewSkillName("");
      setSkills((current) => [...current.filter((s) => s.name !== created.name), created]);
      setSkillDirty(false);
      setSelectedSkill(created.name);
      void loadSkills();
      onToast(`${t("Created skill")} "${created.name}"`, "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      creating.current = false;
    }
  };

  const createSkill = () => guardUnsaved(isSkillDirty, () => void handleCreateSkill());

  const requestDeleteSkill = (name: string) => {
    setConfirmState({
      title: `${t("Delete skill")} "${name}"?`,
      description: t("This permanently removes the skill and all companion files from workspace storage."),
      confirmLabel: t("Delete skill"),
      danger: true,
      onConfirm: async () => {
        try {
          await apiFetch(`/skills/${encodeURIComponent(name)}`, { method: "DELETE" });
          if (selectedSkill === name) { setSkillDirty(false); setSelectedSkill(null); }
          setConfirmState(null);
          await loadSkills();
          onToast(t("Skill deleted"), "ok");
        } catch (e) {
          setConfirmState(null);
          onToast(errorMessage(e), "danger");
        }
      },
    });
  };

  const filteredSkills = useMemo(() => {
    const q = skillQuery.trim().toLowerCase();
    if (!q) return skills;
    return skills.filter(
      (s) => s.name.toLowerCase().includes(q) || (s.description || "").toLowerCase().includes(q)
    );
  }, [skills, skillQuery]);

  return (
    <div class="library-page">
      {tab === "skills" ? (
        <div class="sv-body">
          <div class="sv-sidebar">
            <div class="sv-sidebar-head">
              <span class="sv-sidebar-title">
                {t("All skills")} <span class="mono muted tnum">({skills.length})</span>
              </span>
              <button
                type="button"
                class="btn-primary btn-xs"
                onClick={() => setCreatingSkill((v) => !v)}
              >
                <Icon n="plus" s={12} />
                <span>{t("New Skill")}</span>
              </button>
            </div>

            {skills.length > 5 && (
              <div class="sv-filter-wrap">
                <div class="search-box compact">
                  <Icon n="search" s={13} />
                  <input
                    type="text"
                    value={skillQuery}
                    onCompositionStart={ime.onCompositionStart}
                    onCompositionEnd={ime.onCompositionEnd}
                    placeholder={t("Filter skills…")}
                    onInput={(e) => setSkillQuery(e.currentTarget.value)}
                  />
                  {skillQuery && (
                    <button
                      type="button"
                      class="search-clear"
                      aria-label={t("Clear filter")}
                      onClick={() => setSkillQuery("")}
                    >
                      <Icon n="x" s={12} />
                    </button>
                  )}
                </div>
              </div>
            )}

            {creatingSkill && (
              <div class="sv-new-card">
                <input
                  type="text"
                  class="canvas-inline-input mono"
                  placeholder="landing-page"
                  value={newSkillName}
                  autoFocus
                  onCompositionStart={ime.onCompositionStart}
                  onCompositionEnd={ime.onCompositionEnd}
                  onInput={(e) => setNewSkillName(e.currentTarget.value)}
                  onKeyDown={(e) => {
                    if (ime.isImeEnter(e)) return;
                    if (e.key === "Enter") createSkill();
                    else if (e.key === "Escape") setCreatingSkill(false);
                  }}
                />
                <select
                  class="canvas-inline-input"
                  value={newSkillTpl}
                  onChange={(e) => setNewSkillTpl(e.currentTarget.value)}
                >
                  {Object.entries(SKILL_TEMPLATES).map(([k, v]) => (
                    <option key={k} value={k}>
                      {t(v.labelKey)}
                    </option>
                  ))}
                </select>
                <div class="row gap-1" style="justify-content:flex-end">
                  <button type="button" class="btn-ghost btn-xs" onClick={() => setCreatingSkill(false)}>
                    {t("Cancel")}
                  </button>
                  <button type="button" class="btn-primary btn-xs" onClick={createSkill}>
                    {t("Create")}
                  </button>
                </div>
              </div>
            )}

            <div class="sv-list no-scrollbar">
              {issues.map(issue => <button type="button" class="sv-item" key={issue.entry_id} disabled={!onOpenVfsPath}
                onClick={() => guardUnsaved(isSkillDirty, () => onOpenVfsPath?.(issue.path))}>
                {issue.path} · {issue.reason}
              </button>)}
              {skillsLoading && skills.length === 0 ? (
                <div style="padding:8px">
                  <SkeletonLines rows={4} compact />
                </div>
              ) : !skills.length && issues.length ? null : skills.length === 0 ? (
                <EmptyState
                  compact
                  icon="bookOpen"
                  title={t("No global skills yet")}
                  description={t("Create reusable instructions and scripts shared across all branches.")}
                  actions={
                    <button type="button" class="btn-primary btn-xs" onClick={() => setCreatingSkill(true)}>
                      <Icon n="plus" s={12} />
                      <span>{t("New Skill")}</span>
                    </button>
                  }
                />
              ) : filteredSkills.length === 0 ? (
                <EmptyState
                  compact
                  icon="search"
                  title={t("No matching skills")}
                  actions={
                    <button type="button" class="btn-ghost btn-xs" onClick={() => setSkillQuery("")}>
                      {t("Clear filter")}
                    </button>
                  }
                />
              ) : (
                filteredSkills.map((sk) => (
                  <button
                    key={sk.name}
                    type="button"
                    class={`sv-item ${selectedSkill === sk.name ? "active" : ""}`}
                    onClick={() => {
                      if (sk.name === selectedSkill) return;
                      guardUnsaved(isSkillDirty, () => setSelectedSkill(sk.name));
                    }}
                    onContextMenu={(e) => {
                      if (shouldAllowNativeContextMenu(e)) return;
                      e.preventDefault();
                      e.stopPropagation();
                      setCtxMenu({
                        x: e.clientX,
                        y: e.clientY,
                        ariaLabel: sk.name,
                        items: [
                          {
                            key: "copy-cmd",
                            label: t("Copy slash command"),
                            icon: "copy",
                            onSelect: () => {
                              void copyText(`/${sk.name}`).then((ok) => {
                                if (ok) onToast(t("Copied to clipboard"), "ok");
                              });
                            },
                          },
                          ...(onOpenVfsPath
                            ? [
                                {
                                  key: "open-vfs",
                                  label: t("Open in Files"),
                                  icon: "folderOpen" as const,
                                  onSelect: () => onOpenVfsPath(sk.path),
                                },
                              ]
                            : []),
                          { type: "separator", key: "sep-del" },
                          {
                            key: "del-skill",
                            label: t("Delete skill"),
                            icon: "trash",
                            danger: true,
                            onSelect: () => requestDeleteSkill(sk.name),
                          },
                        ],
                      });
                    }}
                  >
                    <div class="sv-item-top">
                      <span class="sv-item-name truncate">/{sk.name}</span>
                      {selectedSkill === sk.name && isSkillDirty && <span class="ext-dirty-dot" />}
                    </div>
                    <div class="xs muted truncate">{sk.description || t("No description")}</div>
                  </button>
                ))
              )}
            </div>
          </div>

          <div class="sv-main">
            {selectedSkill ? (
              <SkillEditor key={selectedSkill} name={selectedSkill}
                catalogHash={skills.find((skill) => skill.name === selectedSkill)?.content_hash}
                onDirtyChange={setSkillDirty} onOpenVfsPath={onOpenVfsPath}
                onDelete={() => requestDeleteSkill(selectedSkill)} onSaved={loadSkills} onToast={onToast} />
            ) : (
              <EmptyState
                icon="bookOpen"
                title={t("Select a skill to edit")}
                description={t("Choose a skill from the sidebar, or create a new one with reusable instructions.")}
                actions={
                  <button type="button" class="btn-primary btn-sm" onClick={() => setCreatingSkill(true)}>
                    <Icon n="plus" s={13} />
                    <span>{t("New Skill")}</span>
                  </button>
                }
              />
            )}
          </div>
        </div>
      ) : (
        <VfsExplorer
          onOpenDoc={onOpenDoc}
          onOpenCanvas={onOpenCanvas}
          jumpPath={vfsJumpPath}
          onJumpHandled={onVfsJumpHandled}
          onDirtyChange={setVfsDirty}
          onToast={onToast}
        />
      )}

      <ContextMenu menu={ctxMenu} onClose={() => setCtxMenu(null)} />
      <ConfirmDialog
        open={Boolean(confirmState)}
        title={confirmState?.title || ""}
        description={confirmState?.description}
        confirmLabel={confirmState?.confirmLabel || t("Delete")}
        danger={confirmState?.danger ?? true}
        onConfirm={() => confirmState?.onConfirm()}
        onCancel={() => setConfirmState(null)}
      />
    </div>
  );
}
