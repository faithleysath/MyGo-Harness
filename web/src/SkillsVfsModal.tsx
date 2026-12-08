import type { TargetedKeyboardEvent } from "preact";
import { useCallback, useEffect, useMemo, useState } from "preact/hooks";
import { apiFetch, copyText, errorMessage, formatBytesCompact } from "./api.ts";
import { useI18n } from "./i18n.ts";
import type { Msg } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type { SkillDetailResp, SkillSummary, VfsEntryInfo, VfsReadResp } from "./types.ts";
import { ContextMenu, InlineConfirm, ModalDialog, shouldAllowNativeContextMenu } from "./ui.tsx";
import type { ContextMenuItem, ContextMenuState } from "./ui.tsx";

export interface SkillsVfsModalProps {
  open: boolean;
  initialTab?: "skills" | "vfs";
  initialSkillName?: string | null;
  skillsRefreshNonce: number;
  vfsRefreshNonce: number;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
  onClose: () => void;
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

When creating or updating an HTML Artifact under \`/artifacts/<cnd_id>/\`:

1. Keep styling self-contained in \`index.html\` or local \`style.css\` / \`app.js\` (no broken CDN assumptions).
2. Use generous whitespace, high-contrast typography, responsive grid layout, and subtle motion.
3. Prefer interactive controls (tabs, filters, charts, live state) over static walls of text.
4. After writing files with \`vfs.write\`, call \`nodes.snapshot(nodeId, "<short summary>")\` and resolve handled comments via \`nodes.resolveComment(commentId, reply)\`.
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

Write \`deck.json\` inside \`/artifacts/<cnd_id>/deck.json\` with this schema:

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

export function SkillsVfsModal({
  open,
  initialTab = "skills",
  initialSkillName = null,
  skillsRefreshNonce,
  vfsRefreshNonce,
  onToast,
  onClose,
}: SkillsVfsModalProps) {
  const { t } = useI18n();
  const [tab, setTab] = useState<"skills" | "vfs">(initialTab);

  // Skills state
  const [skills, setSkills] = useState<SkillSummary[]>([]);
  const [skillsLoading, setSkillsLoading] = useState(false);
  const [selectedSkill, setSelectedSkill] = useState<string | null>(null);
  const [skillFiles, setSkillFiles] = useState<Record<string, string>>({});
  const [origSkillFiles, setOrigSkillFiles] = useState<Record<string, string>>({});
  const [activeSkillFile, setActiveSkillFile] = useState("SKILL.md");
  const [savingSkill, setSavingSkill] = useState(false);
  const [confirmDelSkill, setConfirmDelSkill] = useState(false);
  const [creatingSkill, setCreatingSkill] = useState(false);
  const [newSkillName, setNewSkillName] = useState("");
  const [newSkillTpl, setNewSkillTpl] = useState("blank");
  const [addingSkillFile, setAddingSkillFile] = useState(false);
  const [newSkillFileName, setNewSkillFileName] = useState("");

  // VFS state
  const [vfsDir, setVfsDir] = useState("/");
  const [vfsEntries, setVfsEntries] = useState<VfsEntryInfo[]>([]);
  const [vfsLoading, setVfsLoading] = useState(false);
  const [selectedVfsPath, setSelectedVfsPath] = useState<string | null>(null);
  const [vfsFileContent, setVfsFileContent] = useState("");
  const [origVfsContent, setOrigVfsContent] = useState("");
  const [vfsFileMeta, setVfsFileMeta] = useState<VfsEntryInfo | null>(null);
  const [vfsIsBinary, setVfsIsBinary] = useState(false);
  const [savingVfs, setSavingVfs] = useState(false);
  const [newVfsModal, setNewVfsModal] = useState<"file" | "dir" | null>(null);
  const [newVfsName, setNewVfsName] = useState("");

  useEffect(() => {
    if (!open) return;
    setTab(initialTab);
    if (initialSkillName) {
      setTab("skills");
      setSelectedSkill(initialSkillName);
    }
  }, [open, initialTab, initialSkillName]);

  const loadSkills = useCallback(async () => {
    setSkillsLoading(true);
    try {
      const res = await apiFetch<{ skills: SkillSummary[] }>("/skills");
      const list = res.skills || [];
      setSkills(list);
      setSelectedSkill((cur) => {
        if (cur && list.some((s) => s.name === cur)) return cur;
        return list[0]?.name ?? null;
      });
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setSkillsLoading(false);
    }
  }, [onToast]);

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
        setActiveSkillFile((cur) => (cur in mapped ? cur : "SKILL.md" in mapped ? "SKILL.md" : Object.keys(mapped)[0] || "SKILL.md"));
        setConfirmDelSkill(false);
      } catch (e) {
        onToast(errorMessage(e), "danger");
      }
    },
    [onToast]
  );

  useEffect(() => {
    if (!open) return;
    void loadSkills();
  }, [open, skillsRefreshNonce, loadSkills]);

  useEffect(() => {
    if (!open || !selectedSkill) {
      setSkillFiles({});
      setOrigSkillFiles({});
      return;
    }
    void loadSkillDetail(selectedSkill);
  }, [open, selectedSkill, skillsRefreshNonce, loadSkillDetail]);

  const loadVfsDir = useCallback(
    async (dir: string) => {
      setVfsLoading(true);
      try {
        const res = await apiFetch<{ entries: VfsEntryInfo[] }>(
          `/vfs?path=${encodeURIComponent(dir)}&recursive=false`
        );
        const sorted = (res.entries || []).toSorted((a, b) => {
          if (a.entry_type !== b.entry_type) return a.entry_type === "dir" ? -1 : 1;
          return a.name.localeCompare(b.name);
        });
        setVfsEntries(sorted);
      } catch (e) {
        onToast(errorMessage(e), "danger");
      } finally {
        setVfsLoading(false);
      }
    },
    [onToast]
  );

  useEffect(() => {
    if (!open || tab !== "vfs") return;
    void loadVfsDir(vfsDir);
  }, [open, tab, vfsDir, vfsRefreshNonce, loadVfsDir]);

  const openVfsFile = async (entry: VfsEntryInfo) => {
    if (entry.entry_type === "dir") {
      setVfsDir(entry.path);
      setSelectedVfsPath(null);
      setVfsFileMeta(null);
      return;
    }
    try {
      const res = await apiFetch<VfsReadResp>(`/vfs/file?path=${encodeURIComponent(entry.path)}`);
      setSelectedVfsPath(entry.path);
      setVfsFileMeta(res.entry);
      setVfsIsBinary(Boolean(res.is_binary));
      const txt = res.content ?? "";
      setVfsFileContent(txt);
      setOrigVfsContent(txt);
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const skillFileNames = useMemo(() => Object.keys(skillFiles).sort((a, b) => (a === "SKILL.md" ? -1 : b === "SKILL.md" ? 1 : a.localeCompare(b))), [skillFiles]);
  const isSkillDirty = useMemo(() => {
    const a = Object.keys(skillFiles).sort();
    const b = Object.keys(origSkillFiles).sort();
    if (a.length !== b.length) return true;
    return a.some((k, i) => k !== b[i] || skillFiles[k] !== origSkillFiles[k]);
  }, [skillFiles, origSkillFiles]);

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

  const handleDeleteSkillByName = async (name: string) => {
    try {
      await apiFetch(`/skills/${encodeURIComponent(name)}`, { method: "DELETE" });
      if (selectedSkill === name) setSelectedSkill(null);
      setConfirmDelSkill(false);
      await loadSkills();
      onToast(t("Skill deleted"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const handleDeleteSkill = async () => {
    if (!selectedSkill) return;
    await handleDeleteSkillByName(selectedSkill);
  };

  const [ctxMenu, setCtxMenu] = useState<ContextMenuState | null>(null);

  const handleSaveVfsFile = async () => {
    if (!selectedVfsPath || savingVfs || vfsIsBinary || vfsFileContent === origVfsContent) return;
    setSavingVfs(true);
    try {
      const info = await apiFetch<VfsEntryInfo>("/vfs/file", {
        method: "PUT",
        body: { path: selectedVfsPath, content: vfsFileContent },
      });
      setVfsFileMeta(info);
      setOrigVfsContent(vfsFileContent);
      await loadVfsDir(vfsDir);
      onToast(t("VFS file saved"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setSavingVfs(false);
    }
  };

  const handleCreateVfsItem = async () => {
    const clean = newVfsName.trim().replace(/^\/+/, "");
    if (!clean || clean.includes("..")) {
      onToast(t("Invalid path name"), "danger");
      return;
    }
    const fullPath = vfsDir === "/" ? `/${clean}` : `${vfsDir}/${clean}`;
    try {
      if (newVfsModal === "dir") {
        await apiFetch("/vfs/mkdir", { method: "POST", body: { path: fullPath } });
      } else {
        await apiFetch("/vfs/file", { method: "PUT", body: { path: fullPath, content: "" } });
      }
      setNewVfsModal(null);
      setNewVfsName("");
      await loadVfsDir(vfsDir);
      if (newVfsModal === "file") {
        const entry: VfsEntryInfo = {
          path: fullPath,
          parent_dir: vfsDir,
          name: clean,
          entry_type: "file",
          mime_type: "text/plain",
          byte_len: 0,
          rev: 1,
          updated_at: Date.now(),
        };
        void openVfsFile(entry);
      }
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const handleDeleteVfsEntry = async (entry: VfsEntryInfo) => {
    try {
      await apiFetch(
        `/vfs/file?path=${encodeURIComponent(entry.path)}&recursive=${entry.entry_type === "dir" ? "true" : "false"}`,
        { method: "DELETE" }
      );
      if (selectedVfsPath === entry.path) {
        setSelectedVfsPath(null);
        setVfsFileMeta(null);
      }
      await loadVfsDir(vfsDir);
      onToast(t("Deleted from VFS"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const breadcrumbs = useMemo(() => {
    const rootLabel = t("Root");
    if (vfsDir === "/") return [{ label: rootLabel, path: "/" }];
    const parts = vfsDir.split("/").filter(Boolean);
    const out = [{ label: rootLabel, path: "/" }];
    let acc = "";
    for (const p of parts) {
      acc += `/${p}`;
      out.push({ label: p, path: acc });
    }
    return out;
  }, [vfsDir, t]);

  return (
    <ModalDialog
      open={open}
      onClose={onClose}
      ariaLabel={t("Skills & Files")}
      className="modal skills-vfs-modal"
    >
      <div class="modal-head">
        <div class="row gap-2">
          <span class="modal-title">{t("Skills & Files")}</span>
          <div class="wb-seg">
            <button
              type="button"
              class={`wb-seg-btn ${tab === "skills" ? "active" : ""}`}
              onClick={() => setTab("skills")}
            >
              <Icon n="bookOpen" s={13} />
              <span>{t("Global Skills")} ({skills.length})</span>
            </button>
            <button
              type="button"
              class={`wb-seg-btn ${tab === "vfs" ? "active" : ""}`}
              onClick={() => setTab("vfs")}
            >
              <Icon n="folder" s={13} />
              <span>{t("Workspace Files")}</span>
            </button>
          </div>
        </div>
        <button type="button" class="btn-icon btn-xs" aria-label={t("Close")} onClick={onClose}>
          <Icon n="x" s={15} />
        </button>
      </div>

      {tab === "skills" ? (
        <div class="sv-body">
          <div class="sv-sidebar">
            <div class="sv-sidebar-head">
              <span class="small muted" style="font-weight:500">{t("All skills")}</span>
              <button
                type="button"
                class="btn-primary btn-xs"
                onClick={() => setCreatingSkill((v) => !v)}
              >
                <Icon n="plus" s={12} />
                <span>{t("New Skill")}</span>
              </button>
            </div>

            {creatingSkill && (
              <div class="sv-new-card">
                <input
                  type="text"
                  class="canvas-inline-input mono"
                  placeholder="landing-page"
                  value={newSkillName}
                  autoFocus
                  onInput={(e) => setNewSkillName(e.currentTarget.value)}
                  onKeyDown={(e) => {
                    if (e.key === "Enter") void handleCreateSkill();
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
                <div class="row" style="justify-content:flex-end;gap:6px">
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
              {skillsLoading && skills.length === 0 && (
                <div class="muted small" style="padding:16px;text-align:center">{t("Loading…")}</div>
              )}
              {!skillsLoading && skills.length === 0 && (
                <div class="muted small" style="padding:20px;text-align:center">
                  {t("No global skills yet. Create one to share reusable instructions & scripts across all branches and cluster nodes.")}
                </div>
              )}
              {skills.map((sk) => (
                <button
                  key={sk.name}
                  type="button"
                  class={`sv-item ${selectedSkill === sk.name ? "active" : ""}`}
                  onClick={() => setSelectedSkill(sk.name)}
                  onContextMenu={(e) => {
                    if (shouldAllowNativeContextMenu(e)) return;
                    e.preventDefault();
                    e.stopPropagation();
                    setSelectedSkill(sk.name);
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
                        { type: "separator", key: "sep-del" },
                        {
                          key: "del-skill",
                          label: t("Delete skill"),
                          icon: "trash",
                          danger: true,
                          onSelect: () => void handleDeleteSkillByName(sk.name),
                        },
                      ],
                    });
                  }}
                >
                  <div class="sv-item-top">
                    <span class="truncate" style="font-weight:600;font-size:13px">{sk.name}</span>
                  </div>
                  <div class="xs muted truncate">{sk.description || t("No description")}</div>
                </button>
              ))}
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
                          onInput={(e) => setNewSkillFileName(e.currentTarget.value)}
                          onKeyDown={(e) => {
                            if (e.key === "Enter") {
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
                        onClick={() => setAddingSkillFile(true)}
                      >
                        <Icon n="plus" s={12} />
                      </button>
                    )}
                  </div>
                  <div class="row gap-1">
                    {activeSkillFile !== "SKILL.md" && (
                      <button
                        type="button"
                        class="btn-ghost btn-xs"
                        title={t("Remove file")}
                        onClick={() => {
                          setSkillFiles((prev) => {
                            const next = { ...prev };
                            delete next[activeSkillFile];
                            return next;
                          });
                          setActiveSkillFile("SKILL.md");
                        }}
                      >
                        <Icon n="trash" s={12} />
                      </button>
                    )}
                    {confirmDelSkill ? (
                      <InlineConfirm
                        confirmLabel={t("Delete")}
                        cancelLabel={t("Cancel")}
                        onConfirm={() => void handleDeleteSkill()}
                        onCancel={() => setConfirmDelSkill(false)}
                      />
                    ) : (
                      <button
                        type="button"
                        class="btn-danger-muted btn-xs"
                        onClick={() => setConfirmDelSkill(true)}
                      >
                        {t("Delete skill")}
                      </button>
                    )}
                    <button
                      type="button"
                      class="btn-primary btn-xs"
                      disabled={!isSkillDirty || savingSkill}
                      onClick={() => void handleSaveSkill()}
                    >
                      {savingSkill ? t("Saving…") : `${t("Save")} (⌘S)`}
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
                  <span class="mono">{activeSkillFile}</span>
                  <span>{isSkillDirty ? t("Unsaved") : t("Saved")}</span>
                </div>
              </>
            ) : (
              <div class="art-preview-empty muted small">
                {t("Select or create a global skill on the left.")}
              </div>
            )}
          </div>
        </div>
      ) : (
        <div class="sv-body">
          <div class="sv-sidebar">
            <div class="sv-sidebar-head">
              <div class="sv-crumbs no-scrollbar">
                {breadcrumbs.map((bc, idx) => (
                  <button
                    key={bc.path}
                    type="button"
                    class="sv-crumb mono xs"
                    onClick={() => {
                      setVfsDir(bc.path);
                      setSelectedVfsPath(null);
                      setVfsFileMeta(null);
                    }}
                  >
                    {idx > 0 ? `/ ${bc.label}` : bc.label}
                  </button>
                ))}
              </div>
              <div class="row gap-1">
                <button
                  type="button"
                  class="btn-ghost btn-xs"
                  title={t("New folder")}
                  onClick={() => {
                    setNewVfsModal("dir");
                    setNewVfsName("");
                  }}
                >
                  <Icon n="folder" s={12} />
                </button>
                <button
                  type="button"
                  class="btn-primary btn-xs"
                  title={t("New file")}
                  onClick={() => {
                    setNewVfsModal("file");
                    setNewVfsName("");
                  }}
                >
                  <Icon n="plus" s={12} />
                </button>
              </div>
            </div>

            {newVfsModal && (
              <div class="sv-new-card">
                <input
                  type="text"
                  class="canvas-inline-input mono"
                  placeholder={newVfsModal === "dir" ? "folder-name" : "notes.md"}
                  value={newVfsName}
                  autoFocus
                  onInput={(e) => setNewVfsName(e.currentTarget.value)}
                  onKeyDown={(e) => {
                    if (e.key === "Enter") void handleCreateVfsItem();
                    else if (e.key === "Escape") setNewVfsModal(null);
                  }}
                />
                <div class="row" style="justify-content:flex-end;gap:6px">
                  <button type="button" class="btn-ghost btn-xs" onClick={() => setNewVfsModal(null)}>
                    {t("Cancel")}
                  </button>
                  <button type="button" class="btn-primary btn-xs" onClick={() => void handleCreateVfsItem()}>
                    {t("Create")}
                  </button>
                </div>
              </div>
            )}

            <div class="sv-list no-scrollbar">
              {vfsDir !== "/" && (
                <button
                  type="button"
                  class="sv-vfs-row"
                  onClick={() => {
                    const parent = vfsDir.slice(0, vfsDir.lastIndexOf("/")) || "/";
                    setVfsDir(parent);
                    setSelectedVfsPath(null);
                  }}
                >
                  <Icon n="folder" s={13} />
                  <span class="mono">..</span>
                </button>
              )}
              {vfsLoading && vfsEntries.length === 0 && (
                <div class="muted small" style="padding:14px;text-align:center">{t("Loading…")}</div>
              )}
              {!vfsLoading && vfsEntries.length === 0 && (
                <div class="muted small" style="padding:14px">{t("Empty directory")}</div>
              )}
              {vfsEntries.map((ent) => (
                <div
                  key={ent.path}
                  class={`sv-vfs-row ${selectedVfsPath === ent.path ? "active" : ""}`}
                  onContextMenu={(e) => {
                    if (shouldAllowNativeContextMenu(e)) return;
                    e.preventDefault();
                    e.stopPropagation();
                    const menuItems: ContextMenuItem[] = [
                      {
                        key: "copy-path",
                        label: t("Copy path"),
                        icon: "copy",
                        onSelect: () => {
                          void copyText(ent.path).then((ok) => {
                            if (ok) onToast(t("Copied to clipboard"), "ok");
                          });
                        },
                      },
                    ];
                    if (ent.entry_type === "dir") {
                      menuItems.push({
                        key: "new-file-in",
                        label: t("New file"),
                        icon: "plus",
                        onSelect: () => {
                          setVfsDir(ent.path);
                          setSelectedVfsPath(null);
                          setNewVfsModal("file");
                          setNewVfsName("");
                        },
                      });
                    }
                    menuItems.push({ type: "separator", key: "sep-del" });
                    menuItems.push({
                      key: "del-vfs",
                      label: t("Delete"),
                      icon: "trash",
                      danger: true,
                      onSelect: () => void handleDeleteVfsEntry(ent),
                    });
                    setCtxMenu({ x: e.clientX, y: e.clientY, ariaLabel: ent.name, items: menuItems });
                  }}
                >
                  <button
                    type="button"
                    class="sv-vfs-row-btn"
                    onClick={() => void openVfsFile(ent)}
                  >
                    <Icon n={ent.entry_type === "dir" ? "folder" : "fileText"} s={13} />
                    <span class="mono truncate">{ent.name}</span>
                    {ent.entry_type === "file" && (
                      <span class="xs muted mono" style="margin-left:auto">
                        {formatBytesCompact(ent.byte_len)}
                      </span>
                    )}
                  </button>
                  <button
                    type="button"
                    class="btn-icon btn-xs sv-vfs-del"
                    title={t("Delete")}
                    onClick={(e) => {
                      e.stopPropagation();
                      void handleDeleteVfsEntry(ent);
                    }}
                  >
                    <Icon n="trash" s={11} />
                  </button>
                </div>
              ))}
            </div>
          </div>

          <div class="sv-main">
            {selectedVfsPath && vfsFileMeta ? (
              <>
                <div class="wb-code-bar">
                  <div class="row gap-2 truncate">
                    <span class="mono truncate" style="font-weight:600;font-size:13px">{vfsFileMeta.name}</span>
                    <span class="xs muted mono">{formatBytesCompact(vfsFileMeta.byte_len)}</span>
                  </div>
                  {!vfsIsBinary && (
                    <button
                      type="button"
                      class="btn-primary btn-xs"
                      disabled={savingVfs || vfsFileContent === origVfsContent}
                      onClick={() => void handleSaveVfsFile()}
                    >
                      {savingVfs ? t("Saving…") : `${t("Save")} (⌘S)`}
                    </button>
                  )}
                </div>
                {vfsIsBinary ? (
                  <div class="art-preview-empty muted small">
                    {t("Binary blob stored in SQLite VFS")} ({formatBytesCompact(vfsFileMeta.byte_len)})
                  </div>
                ) : (
                  <textarea
                    class="wb-code-textarea mono"
                    spellcheck={false}
                    value={vfsFileContent}
                    onInput={(e) => setVfsFileContent(e.currentTarget.value)}
                    onKeyDown={(e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
                      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "s") {
                        e.preventDefault();
                        void handleSaveVfsFile();
                      }
                    }}
                  />
                )}
              </>
            ) : (
              <div class="art-preview-empty muted small">
                {t("Select a file in the distributed SQLite VFS tree to inspect or edit.")}
              </div>
            )}
          </div>
        </div>
      )}
      <ContextMenu menu={ctxMenu} onClose={() => setCtxMenu(null)} />
    </ModalDialog>
  );
}
