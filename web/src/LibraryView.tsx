import type { TargetedKeyboardEvent } from "preact";
import { useCallback, useEffect, useMemo, useState } from "preact/hooks";
import { apiFetch, copyText, errorMessage } from "./api.ts";
import { useI18n } from "./i18n.ts";
import type { Msg } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type { SkillDetailResp, SkillSummary } from "./types.ts";
import {
  ConfirmDialog,
  ContextMenu,
  EmptyState,
  SkeletonLines,
  Spinner,
  shouldAllowNativeContextMenu,
  useImeGuard,
} from "./ui.tsx";
import type { ContextMenuState } from "./ui.tsx";
import { VfsExplorer } from "./VfsExplorer.tsx";

export interface LibraryViewProps {
  tab: "skills" | "vfs";
  selectedSkillHint?: string | null;
  vfsJumpPath?: string | null;
  skillsRefreshNonce: number;
  vfsRefreshNonce: number;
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

When creating or updating an HTML Artifact under \`/artifacts/<blk_id>/\`:

1. Keep styling self-contained in \`index.html\` or local \`style.css\` / \`app.js\` (no broken CDN assumptions).
2. Use generous whitespace, high-contrast typography, responsive grid layout, and subtle motion.
3. Prefer interactive controls (tabs, filters, charts, live state) over static walls of text.
4. After writing files with \`vfs.write\`, call \`vfs.snapshot("/artifacts/<blk_id>", "<short summary>")\` and resolve handled comments via \`blocks.resolveComment(commentId, reply)\`.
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

Write \`deck.json\` inside \`/artifacts/<blk_id>/deck.json\` with this schema:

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

Keep at most 3–5 concise bullets per slide. Save a version snapshot after each revision.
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
  skillsRefreshNonce,
  vfsRefreshNonce,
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
  const [skillsLoading, setSkillsLoading] = useState(true);
  const [skillQuery, setSkillQuery] = useState("");
  const [selectedSkill, setSelectedSkill] = useState<string | null>(selectedSkillHint);
  const [skillFiles, setSkillFiles] = useState<Record<string, string>>({});
  const [origSkillFiles, setOrigSkillFiles] = useState<Record<string, string>>({});
  const [activeSkillFile, setActiveSkillFile] = useState("SKILL.md");
  const [savingSkill, setSavingSkill] = useState(false);
  const [creatingSkill, setCreatingSkill] = useState(false);
  const [newSkillName, setNewSkillName] = useState("");
  const [newSkillTpl, setNewSkillTpl] = useState("blank");
  const [addingSkillFile, setAddingSkillFile] = useState(false);
  const [newSkillFileName, setNewSkillFileName] = useState("");

  const [vfsDirty, setVfsDirty] = useState(false);
  const [ctxMenu, setCtxMenu] = useState<ContextMenuState | null>(null);
  const [confirmState, setConfirmState] = useState<PendingConfirm | null>(null);

  useEffect(() => {
    if (selectedSkillHint) {
      setSelectedSkill(selectedSkillHint);
    }
  }, [selectedSkillHint]);

  const loadSkills = useCallback(async () => {
    setSkillsLoading(true);
    try {
      const res = await apiFetch<{ skills: SkillSummary[] }>("/skills");
      const list = res.skills || [];
      setSkills(list);
      onSkillsCountChange?.(list.length);
      setSelectedSkill((cur) => {
        if (cur && list.some((s) => s.name === cur)) return cur;
        return list[0]?.name ?? null;
      });
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setSkillsLoading(false);
    }
  }, [onSkillsCountChange, onToast]);

  const loadSkillDetail = useCallback(
    async (name: string) => {
      try {
        const res = await apiFetch<SkillDetailResp>(`/skills/${encodeURIComponent(name)}`);
        const mapped: Record<string, string> = {};
        for (const [rel, f] of Object.entries(res.files || {})) {
          mapped[rel] = f.content;
        }
        setSkillFiles(mapped);
        setOrigSkillFiles(mapped);
        setActiveSkillFile((cur) =>
          cur in mapped ? cur : "SKILL.md" in mapped ? "SKILL.md" : Object.keys(mapped)[0] || "SKILL.md"
        );
      } catch (e) {
        onToast(errorMessage(e), "danger");
      }
    },
    [onToast]
  );

  useEffect(() => {
    void loadSkills();
  }, [skillsRefreshNonce, loadSkills]);

  useEffect(() => {
    if (!selectedSkill) {
      setSkillFiles({});
      setOrigSkillFiles({});
      return;
    }
    void loadSkillDetail(selectedSkill);
  }, [selectedSkill, skillsRefreshNonce, loadSkillDetail]);

  const skillFileNames = useMemo(
    () =>
      Object.keys(skillFiles).sort((a, b) =>
        a === "SKILL.md" ? -1 : b === "SKILL.md" ? 1 : a.localeCompare(b)
      ),
    [skillFiles]
  );

  const isSkillDirty = useMemo(() => {
    const a = Object.keys(skillFiles).sort();
    const b = Object.keys(origSkillFiles).sort();
    if (a.length !== b.length) return true;
    return a.some((k, i) => k !== b[i] || skillFiles[k] !== origSkillFiles[k]);
  }, [skillFiles, origSkillFiles]);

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
    if (!clean) {
      onToast(t("Enter a valid skill name (lowercase letters, digits, hyphens)"), "danger");
      return;
    }
    const tpl = SKILL_TEMPLATES[newSkillTpl] || SKILL_TEMPLATES.blank;
    const content = tpl.content.replace(/^name:\s*.+$/m, `name: ${clean}`);
    try {
      const created = await apiFetch<SkillSummary>("/skills", {
        method: "POST",
        body: { name: clean, description: tpl.description, content },
      });
      setCreatingSkill(false);
      setNewSkillName("");
      await loadSkills();
      setSelectedSkill(created.name);
      onToast(`${t("Created skill")} "${created.name}"`, "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const handleSaveSkill = async () => {
    if (!selectedSkill || savingSkill || !isSkillDirty) return;
    setSavingSkill(true);
    try {
      await apiFetch(`/skills/${encodeURIComponent(selectedSkill)}/files`, {
        method: "PUT",
        body: { files: skillFiles, delete_missing: true },
      });
      setOrigSkillFiles({ ...skillFiles });
      await loadSkills();
      onToast(t("Skill saved & synced to VFS"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setSavingSkill(false);
    }
  };

  const requestDeleteSkill = (name: string) => {
    setConfirmState({
      title: `${t("Delete skill")} "${name}"?`,
      description: t("This permanently removes the skill and all companion files from workspace storage."),
      confirmLabel: t("Delete skill"),
      danger: true,
      onConfirm: async () => {
        try {
          await apiFetch(`/skills/${encodeURIComponent(name)}`, { method: "DELETE" });
          if (selectedSkill === name) setSelectedSkill(null);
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

  const requestRemoveSkillFile = (fileName: string) => {
    setConfirmState({
      title: `${t("Remove file")} "${fileName}"?`,
      description: t("The file will be removed from this skill once saved."),
      confirmLabel: t("Remove file"),
      danger: true,
      onConfirm: () => {
        setSkillFiles((prev) => {
          const next = { ...prev };
          delete next[fileName];
          return next;
        });
        setActiveSkillFile("SKILL.md");
        setConfirmState(null);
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
                    if (e.key === "Enter" && !ime.isImeEnter(e)) void handleCreateSkill();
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
                  <button type="button" class="btn-primary btn-xs" onClick={() => void handleCreateSkill()}>
                    {t("Create")}
                  </button>
                </div>
              </div>
            )}

            <div class="sv-list no-scrollbar">
              {skillsLoading && skills.length === 0 ? (
                <div style="padding:8px">
                  <SkeletonLines rows={4} compact />
                </div>
              ) : skills.length === 0 ? (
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
                                  onSelect: () => onOpenVfsPath(`/skills/${sk.name}`),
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
              <>
                <div class="wb-code-bar">
                  <div class="ext-file-tabs no-scrollbar">
                    {skillFileNames.map((fn) => (
                      <button
                        key={fn}
                        type="button"
                        class={`ext-file-tab mono ${activeSkillFile === fn ? "active" : ""}`}
                        onClick={() => setActiveSkillFile(fn)}
                      >
                        <span>{fn}</span>
                        {skillFiles[fn] !== origSkillFiles[fn] && <span class="ext-dirty-dot" />}
                      </button>
                    ))}
                    {addingSkillFile ? (
                      <div class="ext-new-file-inline">
                        <input
                          type="text"
                          class="mono xs"
                          placeholder="helper.py"
                          value={newSkillFileName}
                          autoFocus
                          onCompositionStart={ime.onCompositionStart}
                          onCompositionEnd={ime.onCompositionEnd}
                          onInput={(e) => setNewSkillFileName(e.currentTarget.value)}
                          onKeyDown={(e) => {
                            if (e.key === "Enter" && !ime.isImeEnter(e)) {
                              const clean = newSkillFileName.trim().replace(/^\/+/, "");
                              if (clean && !clean.includes("..")) {
                                setSkillFiles((prev) => ({ ...prev, [clean]: prev[clean] ?? "" }));
                                setActiveSkillFile(clean);
                                setAddingSkillFile(false);
                                setNewSkillFileName("");
                              }
                            } else if (e.key === "Escape") {
                              setAddingSkillFile(false);
                              setNewSkillFileName("");
                            }
                          }}
                        />
                      </div>
                    ) : (
                      <button
                        type="button"
                        class="btn-ghost btn-xs"
                        title={t("Add companion script or template")}
                        aria-label={t("Add companion script or template")}
                        onClick={() => setAddingSkillFile(true)}
                      >
                        <Icon n="plus" s={12} />
                      </button>
                    )}
                  </div>
                  <div class="row gap-1">
                    {onOpenVfsPath && (
                      <button
                        type="button"
                        class="btn-ghost btn-xs"
                        title={t("Open in Files")}
                        onClick={() => onOpenVfsPath(`/skills/${selectedSkill}`)}
                      >
                        <Icon n="folderOpen" s={12} />
                        <span>{t("Open in Files")}</span>
                      </button>
                    )}
                    {activeSkillFile !== "SKILL.md" && (
                      <button
                        type="button"
                        class="btn-ghost btn-xs"
                        title={t("Remove file")}
                        aria-label={t("Remove file")}
                        onClick={() => requestRemoveSkillFile(activeSkillFile)}
                      >
                        <Icon n="trash" s={12} />
                      </button>
                    )}
                    <button
                      type="button"
                      class="btn-danger-muted btn-xs"
                      onClick={() => requestDeleteSkill(selectedSkill)}
                    >
                      {t("Delete skill")}
                    </button>
                    <button
                      type="button"
                      class="btn-primary btn-xs"
                      disabled={!isSkillDirty || savingSkill}
                      onClick={() => void handleSaveSkill()}
                    >
                      {savingSkill && <Spinner size={12} />}
                      <span>{savingSkill ? t("Saving…") : `${t("Save")} (⌘S)`}</span>
                    </button>
                  </div>
                </div>
                <textarea
                  class="wb-code-textarea mono"
                  spellcheck={false}
                  value={skillFiles[activeSkillFile] ?? ""}
                  onInput={(e) => {
                    const val = e.currentTarget.value;
                    setSkillFiles((prev) => ({ ...prev, [activeSkillFile]: val }));
                  }}
                  onKeyDown={(e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
                    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "s") {
                      e.preventDefault();
                      if (isSkillDirty) void handleSaveSkill();
                    }
                  }}
                />
                <div class="wb-code-foot xs muted">
                  <span class="mono">/skills/{selectedSkill}/{activeSkillFile}</span>
                  <span>{isSkillDirty ? t("Unsaved") : t("Saved")}</span>
                </div>
              </>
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
          refreshNonce={vfsRefreshNonce}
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
