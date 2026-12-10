import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import type { TargetedKeyboardEvent } from "preact";
import { apiFetch, errorMessage } from "../api.ts";
import { invalidateExtensionFrames, SAFE_MODE, safeModeUrl } from "../ExtHost.tsx";
import { useI18n } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import type { ClusterStatus, ExtensionFilesResp, ExtensionSummary } from "../types.ts";
import { ActionMenu, InlineConfirm, MenuSelect } from "../ui.tsx";
import type { ActionMenuItem, MenuSelectOption, ToastItem } from "../ui.tsx";

type ToastFn = (text: string, tone?: ToastItem["tone"]) => void;

const BUILTIN_COPY: Record<string, { zh: { name: string; desc: string }; en: { name: string; desc: string } }> = {
  compaction: {
    zh: { name: "上下文压缩", desc: "零额外模型调用的确定性历史压缩、原文回查与检查点生成。" },
    en: { name: "Deterministic Compaction", desc: "Zero-LLM history compaction, lossless recall, and checkpoint creation." },
  },
  "node-awareness": {
    zh: { name: "节点感知", desc: "向模型注入当前执行节点信息，跨机切换自动记录事件。" },
    en: { name: "Node Awareness", desc: "Injects execution node metadata and logs cross-node handoffs." },
  },
  "graceful-migration": {
    zh: { name: "分支迁移", desc: "将运行中的分支与工作区平滑交接至另一集群节点。" },
    en: { name: "Graceful Migration", desc: "Hands off active branches and workspaces cleanly to another node." },
  },
  "creator-mode": {
    zh: { name: "创造模式", desc: "支持 Agent 在 SQLite 中编写与更新扩展代码，启用操作仍由人类确认。" },
    en: { name: "Creator Mode", desc: "Lets the agent author and update SQLite extensions while humans control enabling." },
  },
  "github-nodes": {
    zh: { name: "GitHub 节点", desc: "向无限画布注册 GitHub PR 与 Issue 实时节点，支持一键拉取最新状态与自定义上下文注入。" },
    en: { name: "GitHub Nodes", desc: "Registers live GitHub PR and Issue canvas nodes with one-click refresh and custom LLM context formatting." },
  },
};

const MANIFEST_TAB = "manifest.json";

interface ApprovalReview {
  id: string;
  scope: "local" | "cluster";
  hash: string;
  permissions: string[];
  selected: string[];
}

interface FileEntry {
  kind: "text";
  content: string;
}
interface BinaryFileEntry {
  kind: "binary";
  base64: string;
}
type EditorFileEntry = FileEntry | BinaryFileEntry;

function formatByteLen(s: string): string {
  const n = new TextEncoder().encode(s).length;
  if (n < 1024) return `${n} B`;
  return `${(n / 1024).toFixed(1)} KB`;
}

function ExtensionCodeEditor({
  ext,
  onSaved,
  onToast,
}: {
  ext: ExtensionSummary;
  onSaved: () => Promise<void>;
  onToast?: ToastFn;
}) {
  const { t } = useI18n();
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [err, setErr] = useState("");
  const [manifestText, setManifestText] = useState("");
  const [origManifest, setOrigManifest] = useState("");
  const [files, setFiles] = useState<Record<string, EditorFileEntry>>({});
  const [origFiles, setOrigFiles] = useState<Record<string, EditorFileEntry>>({});
  const [activeFile, setActiveFile] = useState<string>(MANIFEST_TAB);
  const composing = useRef(false);
  const [addingFile, setAddingFile] = useState(false);
  const [newFilePath, setNewFilePath] = useState("");
  const [confirmDelFile, setConfirmDelFile] = useState<string | null>(null);

  const loadFiles = useCallback(async () => {
    setLoading(true);
    setErr("");
    try {
      const resp = await apiFetch<ExtensionFilesResp>(`/extensions/${encodeURIComponent(ext.id)}/files`);
      let prettyManifest = resp.manifest_json || "";
      try {
        prettyManifest = JSON.stringify(JSON.parse(prettyManifest || JSON.stringify(resp.manifest)), null, 2);
      } catch {
        if (!prettyManifest) prettyManifest = JSON.stringify(resp.manifest, null, 2);
      }
      const parsed: Record<string, EditorFileEntry> = {};
      for (const [k, v] of Object.entries(resp.files || {})) {
        if (typeof v === "string") {
          parsed[k] = { kind: "text", content: v };
        } else if (v && typeof v === "object" && "base64" in v) {
          parsed[k] = { kind: "binary", base64: String(v.base64) };
        }
      }
      setManifestText(prettyManifest);
      setOrigManifest(prettyManifest);
      setFiles(parsed);
      setOrigFiles(parsed);
      setActiveFile((cur) => (cur === MANIFEST_TAB || cur in parsed ? cur : MANIFEST_TAB));
    } catch (e) {
      setErr(errorMessage(e));
    } finally {
      setLoading(false);
    }
  }, [ext.id]);

  useEffect(() => {
    void loadFiles();
  }, [loadFiles, ext.content_hash]);

  const fileNames = useMemo(() => [MANIFEST_TAB, ...Object.keys(files).sort()], [files]);

  const isDirty = useMemo(() => {
    if (manifestText !== origManifest) return true;
    const keysA = Object.keys(files).sort();
    const keysB = Object.keys(origFiles).sort();
    if (keysA.length !== keysB.length) return true;
    for (let i = 0; i < keysA.length; i += 1) {
      const k = keysA[i];
      if (k !== keysB[i]) return true;
      const a = files[k];
      const b = origFiles[k];
      if (a.kind !== b.kind) return true;
      if (a.kind === "text" && b.kind === "text" && a.content !== b.content) return true;
      if (a.kind === "binary" && b.kind === "binary" && a.base64 !== b.base64) return true;
    }
    return false;
  }, [manifestText, origManifest, files, origFiles]);

  const activeEntry: EditorFileEntry | null =
    activeFile === MANIFEST_TAB ? { kind: "text", content: manifestText } : files[activeFile] || null;

  const updateActiveText = (next: string) => {
    if (activeFile === MANIFEST_TAB) {
      setManifestText(next);
    } else {
      setFiles((prev) => ({ ...prev, [activeFile]: { kind: "text", content: next } }));
    }
  };

  const handleSave = async () => {
    if (saving) return;
    setErr("");
    let parsedManifest: Record<string, unknown>;
    try {
      const raw = JSON.parse(manifestText);
      if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
        throw new Error(t("manifest.json must be a JSON object"));
      }
      parsedManifest = raw as Record<string, unknown>;
    } catch (e) {
      setErr(`${t("Invalid manifest.json")}: ${errorMessage(e)}`);
      setActiveFile(MANIFEST_TAB);
      return;
    }

    const outFiles: Record<string, string | { base64: string }> = {};
    for (const [k, v] of Object.entries(files)) {
      outFiles[k] = v.kind === "text" ? v.content : { base64: v.base64 };
    }

    setSaving(true);
    try {
      const updated = await apiFetch<ExtensionSummary>(`/extensions/${encodeURIComponent(ext.id)}/files`, {
        method: "PUT",
        body: { manifest: parsedManifest, files: outFiles },
      });
      if (updated.content_hash !== ext.content_hash) invalidateExtensionFrames(ext.id);
      await onSaved();
      onToast?.(
        ext.scope === "cluster"
          ? t("Code saved (cluster extension disabled until re-enabled with admin signature)")
          : t("Extension code saved"),
        "ok"
      );
      await loadFiles();
    } catch (e) {
      setErr(errorMessage(e));
    } finally {
      setSaving(false);
    }
  };

  const handleEditorKeyDown = (e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
    if (composing.current || e.isComposing || e.keyCode === 229) return;
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "s") {
      e.preventDefault();
      if (isDirty) void handleSave();
      return;
    }
    if (e.key === "Tab") {
      e.preventDefault();
      const ta = e.currentTarget;
      const start = ta.selectionStart;
      const end = ta.selectionEnd;
      const val = ta.value;
      const next = `${val.slice(0, start)}  ${val.slice(end)}`;
      updateActiveText(next);
      requestAnimationFrame(() => {
        ta.selectionStart = ta.selectionEnd = start + 2;
      });
    }
  };

  const handleAddFile = () => {
    const clean = newFilePath.trim().replace(/^\/+/, "");
    if (!clean || clean === MANIFEST_TAB || clean.includes("..")) {
      setErr(t("Enter a valid relative file path (e.g. tools.js or ui/panel.html)"));
      return;
    }
    if (clean in files) {
      setActiveFile(clean);
      setAddingFile(false);
      setNewFilePath("");
      return;
    }
    setFiles((prev) => ({ ...prev, [clean]: { kind: "text", content: "" } }));
    setActiveFile(clean);
    setAddingFile(false);
    setNewFilePath("");
    setErr("");
  };

  const handleDeleteFile = (path: string) => {
    setFiles((prev) => {
      const next = { ...prev };
      delete next[path];
      return next;
    });
    if (activeFile === path) setActiveFile(MANIFEST_TAB);
    setConfirmDelFile(null);
  };

  if (loading) {
    return <div class="ext-code-shell muted small">{t("Loading extension source…")}</div>;
  }

  const activeText = activeEntry?.kind === "text" ? activeEntry.content : "";
  const lineCount = activeEntry?.kind === "text" ? activeText.split("\n").length : 0;

  return (
    <div class="ext-code-shell">
      <div class="ext-code-bar">
        <div class="ext-file-tabs no-scrollbar" role="tablist">
          {fileNames.map((fname) => {
            const fileDirty =
              fname === MANIFEST_TAB
                ? manifestText !== origManifest
                : (() => {
                    const a = files[fname];
                    const b = origFiles[fname];
                    if (!a || !b || a.kind !== b.kind) return true;
                    return a.kind === "text" && b.kind === "text"
                      ? a.content !== b.content
                      : a.kind === "binary" && b.kind === "binary" && a.base64 !== b.base64;
                  })();
            return (
              <button
                key={fname}
                type="button"
                role="tab"
                aria-selected={activeFile === fname}
                class={`ext-file-tab mono ${activeFile === fname ? "active" : ""}`}
                onClick={() => {
                  setActiveFile(fname);
                  setConfirmDelFile(null);
                }}
              >
                <span>{fname}</span>
                {fileDirty && <span class="ext-dirty-dot" aria-label={t("Unsaved changes")} />}
              </button>
            );
          })}
          {addingFile ? (
            <div class="ext-new-file-inline">
              <input
                type="text"
                class="mono xs"
                placeholder="tools.js"
                value={newFilePath}
                autoFocus
                onCompositionStart={() => { composing.current = true; }} onCompositionEnd={() => { composing.current = false; }}
                onInput={(e) => setNewFilePath(e.currentTarget.value)}
                onKeyDown={(e) => {
                  if (composing.current || e.isComposing || e.keyCode === 229) return;
                  if (e.key === "Enter") {
                    e.preventDefault();
                    handleAddFile();
                  } else if (e.key === "Escape") {
                    setAddingFile(false);
                    setNewFilePath("");
                  }
                }}
              />
              <button type="button" class="btn-primary btn-xs" onClick={handleAddFile}>
                {t("Add")}
              </button>
              <button
                type="button"
                class="btn-icon btn-xs"
                onClick={() => {
                  setAddingFile(false);
                  setNewFilePath("");
                }}
              >
                <Icon n="x" s={12} />
              </button>
            </div>
          ) : (
            <button
              type="button"
              class="btn-icon btn-xs"
              title={t("New file")}
              aria-label={t("New file")}
              onClick={() => setAddingFile(true)}
            >
              <Icon n="plus" s={12} />
            </button>
          )}
        </div>

        <div class="row gap-1" style="flex-shrink:0">
          {activeFile !== MANIFEST_TAB &&
            (confirmDelFile === activeFile ? (
              <InlineConfirm
                confirmLabel={t("Delete")}
                cancelLabel={t("Cancel")}
                onConfirm={() => handleDeleteFile(activeFile)}
                onCancel={() => setConfirmDelFile(null)}
              />
            ) : (
              <button
                type="button"
                class="btn-icon btn-xs"
                title={t("Delete file")}
                aria-label={t("Delete file")}
                onClick={() => setConfirmDelFile(activeFile)}
              >
                <Icon n="trash" s={12} />
              </button>
            ))}
          {isDirty && (
            <button
              type="button"
              class="btn-ghost btn-xs"
              disabled={saving}
              onClick={() => {
                setManifestText(origManifest);
                setFiles(origFiles);
                setErr("");
              }}
            >
              {t("Discard")}
            </button>
          )}
          <button
            type="button"
            class="btn-primary btn-xs"
            disabled={!isDirty || saving}
            onClick={() => void handleSave()}
          >
            <Icon n="check" s={12} />
            <span>{saving ? t("Saving…") : t("Save")}</span>
          </button>
        </div>
      </div>

      {err && <div class="err-inline small" style="margin:6px 8px 0">{err}</div>}

      {activeEntry?.kind === "binary" ? (
        <div class="ext-binary-notice muted small">
          <Icon n="fileText" s={16} />
          <span>
            {t("Binary file")} ({Math.round((activeEntry.base64.length * 3) / 4)} B) —{" "}
            {t("binary assets are preserved as-is when saving.")}
          </span>
        </div>
      ) : (
        <textarea
          class="ext-code-textarea mono"
          spellcheck={false}
          wrap="off"
          value={activeText}
          aria-label={activeFile}
          onCompositionStart={() => { composing.current = true; }} onCompositionEnd={() => { composing.current = false; }}
          onInput={(e) => updateActiveText(e.currentTarget.value)}
          onKeyDown={handleEditorKeyDown}
        />
      )}

      <div class="ext-code-foot mono xs muted">
        <span>{activeFile}</span>
        {activeEntry?.kind === "text" && (
          <>
            <span>{lineCount} {t("lines")}</span>
            <span>{formatByteLen(activeText)}</span>
          </>
        )}
        <span style="margin-left:auto">⌘S {t("to save")}</span>
      </div>
    </div>
  );
}

export function ExtensionsTab({
  extensions,
  clusterStatus,
  onRefresh,
  onToast,
}: {
  extensions: ExtensionSummary[];
  clusterStatus?: ClusterStatus | null;
  onRefresh: () => Promise<void>;
  onToast?: ToastFn;
}) {
  const { locale, t } = useI18n();
  const [busyId, setBusyId] = useState<string | null>(null);
  const [confirmDelId, setConfirmDelId] = useState<string | null>(null);
  const [review, setReview] = useState<ApprovalReview | null>(null);
  const composing = useRef(false);
  const startComposition = () => { composing.current = true; };
  const endComposition = () => { composing.current = false; };
  const [adminPass, setAdminPass] = useState("");
  const [expandedIds, setExpandedIds] = useState<Record<string, boolean>>({});
  const [codeOpenIds, setCodeOpenIds] = useState<Record<string, boolean>>({});
  const [creating, setCreating] = useState(false);
  const [newExtId, setNewExtId] = useState("");
  const [newExtName, setNewExtName] = useState("");
  const [newExtDesc, setNewExtDesc] = useState("");
  const [createErr, setCreateErr] = useState("");

  useEffect(() => {
    if (review && !extensions.some(ext => ext.id === review.id && ext.content_hash === review.hash && ext.scope === review.scope && !ext.enabled)) {
      setReview(null);
      setAdminPass("");
    }
  }, [extensions, review]);

  const isClusterAdmin = Boolean(clusterStatus?.self.is_active_admin);
  const nodeOptions: MenuSelectOption[] = clusterStatus
    ? [
        { value: "", label: t("Any / local") },
        {
          value: clusterStatus.self.node_id,
          label: clusterStatus.self.name,
          sublabel: t("This node"),
          dot: "self",
        },
        ...clusterStatus.peers
          .filter((p) => !p.revoked && !p.expired)
          .map((p) => ({
            value: p.node_id,
            label: p.name,
            dot: (p.online ? "online" : "offline") as "online" | "offline",
          })),
      ]
    : [];

  const runAction = async (id: string, fn: () => Promise<void>, okMsg?: string) => {
    setBusyId(id);
    try {
      await fn();
      await onRefresh();
      if (okMsg) onToast?.(okMsg, "ok");
    } catch (e) {
      onToast?.(errorMessage(e), "danger");
    } finally {
      setBusyId(null);
    }
  };

  const handleToggleEnabled = (ext: ExtensionSummary, nextEnabled: boolean) => {
    if (!nextEnabled) {
      void runAction(
        ext.id,
        async () => {
          await apiFetch(`/extensions/${encodeURIComponent(ext.id)}/disable`, {
            method: "POST",
            body: {},
          });
          invalidateExtensionFrames(ext.id);
        },
        t("Extension disabled")
      );
      return;
    }

    if (["builtin", "trusted_local", "trusted_gov"].includes(ext.trust_status)) {
      void runAction(ext.id, async () => {
        await apiFetch("/extensions/" + encodeURIComponent(ext.id) + "/enable", { method: "POST", body: {} });
      }, t("Extension enabled"));
      return;
    }
    if (ext.trust_status === "hash_mismatch") { onToast?.(t("Hash changed"), "danger"); return; }
    if (ext.scope === "cluster" && !isClusterAdmin) {
      onToast?.(t("Cluster-scoped extensions require an active cluster admin to enable."), "danger");
      return;
    }
    if (ext.scope !== "local" && ext.scope !== "cluster") return;
    setReview({ id: ext.id, hash: ext.content_hash, scope: ext.scope, permissions: [...ext.requested_permissions], selected: [...ext.requested_permissions] });
    setAdminPass("");
  };

  const handleCreateExtension = async (e: Event) => {
    e.preventDefault();
    if (composing.current) return;
    const id = newExtId.trim().toLowerCase();
    if (!/^[a-z0-9][a-z0-9_-]{1,62}$/.test(id)) {
      setCreateErr(t("ID must be 2–63 lowercase letters, digits, hyphens, or underscores."));
      return;
    }
    setCreateErr("");
    setBusyId("__create__");
    try {
      const manifest = {
        id,
        version: "0.1.0",
        name: newExtName.trim() || id,
        description: newExtDesc.trim(),
        permissions: ["codemode.module"],
        entry: { tools: "tools.js" },
      };
      const starterJs = `export async function hello(name = "world") {\n  return { message: \`Hello, \${name}!\` };\n}\n`;
      await apiFetch<ExtensionSummary>("/extensions", {
        method: "POST",
        body: {
          manifest,
          files: { "tools.js": starterJs },
          scope: "local",
          auto_attach: false,
        },
      });
      await onRefresh();
      setCreating(false);
      setNewExtId("");
      setNewExtName("");
      setNewExtDesc("");
      setCodeOpenIds((prev) => ({ ...prev, [id]: true }));
      onToast?.(t("Extension created (disabled by default)"), "ok");
    } catch (err) {
      setCreateErr(errorMessage(err));
    } finally {
      setBusyId(null);
    }
  };

  const renderRow = (ext: ExtensionSummary) => {
    const busy = busyId === ext.id;
    const isExpanded = Boolean(expandedIds[ext.id]);
    const isCodeOpen = Boolean(codeOpenIds[ext.id]);
    const builtinMeta = BUILTIN_COPY[ext.id]?.[locale];
    const displayName = builtinMeta?.name || ext.name || ext.id;
    const displayDesc = builtinMeta?.desc || ext.description;
    const canPinNode =
      nodeOptions.length > 0 && (ext.services.length > 0 || ext.crons.length > 0 || ext.scope === "cluster");

    const menuItems: ActionMenuItem[] = [
      {
        label: isCodeOpen ? t("Close code editor") : t("View / Edit code"),
        icon: "fileText",
        onClick: () => setCodeOpenIds((prev) => ({ ...prev, [ext.id]: !isCodeOpen })),
      },
      {
        label: isExpanded ? t("Hide details") : t("Details"),
        icon: "expand",
        onClick: () => setExpandedIds((prev) => ({ ...prev, [ext.id]: !isExpanded })),
      },
    ];
    if (ext.has_builtin) {
      menuItems.push({
        label: t("Reset to built-in"),
        icon: "rotateCw",
        disabled: busy,
        onClick: () =>
          void runAction(
            ext.id,
            async () => {
              await apiFetch(`/extensions/${encodeURIComponent(ext.id)}/reset`, {
                method: "POST",
              });
              invalidateExtensionFrames(ext.id);
            },
            t("Extension reset to built-in")
          ),
      });
    }
    if (!ext.has_builtin) {
      menuItems.push({
        label: t("Delete"),
        icon: "trash",
        danger: true,
        disabled: busy,
        onClick: () => setConfirmDelId(ext.id),
      });
    }

    return (
      <div key={ext.id} class="list-row ext-row">
        <div class="ext-row-top">
          <div class="ext-row-info">
            <div class="row gap-1" style="flex-wrap:wrap">
              <button
                type="button"
                class="ext-name-btn"
                aria-expanded={isExpanded}
                onClick={() => setExpandedIds((prev) => ({ ...prev, [ext.id]: !isExpanded }))}
              >
                <span>{displayName}</span>
                <Icon n="chevronDown" s={12} cls={`chev-flip ${isExpanded ? "open" : ""}`} />
              </button>
              <span class="mono xs muted">v{ext.version}</span>
              <span class={`pill ${ext.enabled ? "pill-running" : ""}`}>
                {ext.enabled ? t("Enabled") : t("Disabled")}
              </span>
              {ext.auto_attach && (
                <span class="pill xs">
                  {locale === "zh" ? "自动挂载" : "Auto-attach"}
                </span>
              )}
              {ext.has_builtin && (
                <span class="pill">
                  {ext.is_builtin ? t("Built-in") : t("Built-in (modified)")}
                </span>
              )}
              {ext.scope === "cluster" && <span class="pill">{t("Cluster")}</span>}
            </div>
            {displayDesc && <div class="muted small ext-desc">{displayDesc}</div>}
          </div>

          <div class="ext-row-actions">
            <button
              type="button"
              class={isCodeOpen ? "btn-primary btn-xs" : "btn-ghost btn-xs"}
              onClick={() => setCodeOpenIds((prev) => ({ ...prev, [ext.id]: !isCodeOpen }))}
            >
              <Icon n="fileText" s={12} />
              <span>{t("Code")}</span>
            </button>

            <label class="ui-switch" title={ext.enabled ? t("Enabled") : t("Disabled")}>
              <input
                type="checkbox"
                switch
                role="switch"
                aria-label={displayName}
                checked={ext.enabled}
                disabled={busy}
                onChange={(e) => handleToggleEnabled(ext, e.currentTarget.checked)}
              />
              <span class="ui-switch-track" aria-hidden="true" />
            </label>

            {confirmDelId === ext.id ? (
              <InlineConfirm
                confirmLabel={t("Delete")}
                cancelLabel={t("Cancel")}
                disabled={busy}
                onConfirm={() => {
                  setConfirmDelId(null);
                  void runAction(
                    ext.id,
                    async () => {
                      await apiFetch(`/extensions/${encodeURIComponent(ext.id)}?purge_db=true`, {
                        method: "DELETE",
                      });
                      invalidateExtensionFrames(ext.id);
                    },
                    t("Extension deleted")
                  );
                }}
                onCancel={() => setConfirmDelId(null)}
              />
            ) : (
              <ActionMenu items={menuItems} ariaLabel={t("More actions")} />
            )}
          </div>
        </div>

        {review?.id === ext.id && review.hash === ext.content_hash && review.scope === ext.scope && (
          <form class="form-box" onSubmit={(e) => {
            e.preventDefault();
            if (busy || composing.current || (review.scope === "cluster" && (!isClusterAdmin || !adminPass))) return;
            const body = {
              mode: review.scope, content_hash: review.hash, permissions: review.selected,
              ...(review.scope === "cluster" ? { admin_passphrase: adminPass } : {}),
            };
            setAdminPass("");
            void runAction(review.id, async () => {
              await apiFetch("/extensions/" + encodeURIComponent(review.id) + "/enable", { method: "POST", body });
              setReview(null);
            }, t("Extension approved"));
          }}>
            <strong>{t("Requested permissions")}</strong>
            <div class="mono xs muted" style={{ overflowWrap: "anywhere" }}>BLAKE3 {review.hash}</div>
            {review.permissions.length ? review.permissions.map(permission => (
              <label key={permission} class="row gap-1 mono small">
                <input type="checkbox" checked={review.selected.includes(permission)} disabled={busy} onChange={e => {
                  const checked = e.currentTarget.checked;
                  setReview(cur => cur && { ...cur, selected: checked ? [...cur.selected, permission] : cur.selected.filter(p => p !== permission) });
                }} /> {permission}
              </label>
            )) : <span class="muted small">{locale === "zh" ? "此版本未请求权限" : "This version requests no permissions"}</span>}
            {review.scope === "cluster" && <input type="password" class="small" autoComplete="current-password"
              aria-label={t("Enter local admin password")} placeholder={t("Enter local admin password")} value={adminPass}
              onCompositionStart={startComposition} onCompositionEnd={endComposition}
              onInput={e => setAdminPass(e.currentTarget.value)} />}
            <div class="row gap-1">
              <button type="submit" class="btn-primary btn-xs" disabled={busy || (review.scope === "cluster" && (!isClusterAdmin || !adminPass))}>
                {review.scope === "cluster" ? t("Approve cluster") : t("Approve locally")}
              </button>
              <button type="button" class="btn-ghost btn-xs" disabled={busy} onClick={() => { setReview(null); setAdminPass(""); }}>{t("Cancel")}</button>
            </div>
          </form>
        )}

        {isExpanded && (
          <div class="ext-detail-drawer">
            <div class="ext-detail-meta mono xs muted">
              <span>{ext.id}</span>
              <span class="meta-div" aria-hidden="true" />
              <span>BLAKE3 {ext.content_hash.slice(0, 12)}</span>
              <span class="meta-div" aria-hidden="true" />
              <span>{ext.files.length} {t("files")}</span>
            </div>

            {ext.node_kinds && ext.node_kinds.length > 0 && (
              <div class="ext-perm-row">
                <span class="xs muted">{t("Canvas node kinds")}</span>
                <div class="row gap-1" style="flex-wrap:wrap">
                  {ext.node_kinds.map((nk) => (
                    <span
                      key={nk.kind}
                      class="pill xs"
                      style={nk.color ? `border-color:${nk.color};color:${nk.color}` : undefined}
                    >
                      {nk.label} (ext:{ext.id}:{nk.kind})
                    </span>
                  ))}
                </div>
              </div>
            )}

            {ext.requested_permissions.length > 0 && (
              <div class="ext-perm-row">
                <span class="xs muted">{t("Requested permissions")}</span>
                <div class="row gap-1" style="flex-wrap:wrap">
                  {ext.requested_permissions.map((p) => {
                    const granted = ext.effective_permissions.includes(p);
                    return (
                      <span key={p} class={`pill mono xs ${granted ? "" : "pill-paused"}`}>
                        {p}
                      </span>
                    );
                  })}
                </div>
              </div>
            )}

            <div class="ext-pin-row">
              <span class="xs muted">
                {locale === "zh" ? "新建分支自动挂载 (auto_attach)" : "Auto-attach to new branches"}
              </span>
              <label class="ui-switch">
                <input
                  type="checkbox"
                  switch
                  role="switch"
                  checked={ext.auto_attach}
                  disabled={busy}
                  onChange={(e) => {
                    const checked = e.currentTarget.checked;
                    void runAction(
                      ext.id,
                      async () => {
                        await apiFetch(`/extensions/${encodeURIComponent(ext.id)}`, {
                          method: "PATCH",
                          body: { auto_attach: checked },
                        });
                      },
                      checked
                        ? locale === "zh"
                          ? "已开启新建分支自动挂载"
                          : "Auto-attach enabled"
                        : locale === "zh"
                          ? "已关闭新建分支自动挂载"
                          : "Auto-attach disabled"
                    );
                  }}
                />
                <span class="ui-switch-track" aria-hidden="true" />
              </label>
            </div>

            {canPinNode && (
              <div class="ext-pin-row">
                <span class="xs muted">{t("Pin to node")}</span>
                <MenuSelect
                  compact
                  value={ext.pin_node_id}
                  options={nodeOptions}
                  disabled={busy}
                  ariaLabel={t("Pin to node")}
                  onChange={(val) =>
                    void runAction(ext.id, async () => {
                      await apiFetch(`/extensions/${encodeURIComponent(ext.id)}/pin`, {
                        method: "POST",
                        body: { pin_node_id: val },
                      });
                    })
                  }
                />
              </div>
            )}
          </div>
        )}

        {isCodeOpen && (
          <ExtensionCodeEditor ext={ext} onSaved={onRefresh} onToast={onToast} />
        )}
      </div>
    );
  };

  return (
    <div class="tab-stack">
      <div class="panel">
        <div class="panel-head">
          <div class="row gap-1">
            <h4>{t("Extensions")}</h4>
            <span class="mono muted xs">({extensions.length})</span>
          </div>
          <div class="row gap-1">
            <button
              type="button"
              class={creating ? "btn-ghost btn-xs" : "btn-primary btn-xs"}
              onClick={() => {
                setCreating((v) => !v);
                setCreateErr("");
              }}
            >
              <Icon n={creating ? "x" : "plus"} s={12} />
              <span>{creating ? t("Cancel") : t("New extension")}</span>
            </button>
            <a class="btn-ghost btn-xs" href={safeModeUrl(!SAFE_MODE)}>
              <Icon n="shield" s={12} />
              <span>{SAFE_MODE ? t("Exit safe mode") : t("Enter safe mode")}</span>
            </a>
            <button
              type="button"
              class="btn-icon btn-xs"
              aria-label={t("Refresh")}
              title={t("Refresh")}
              onClick={() => void onRefresh()}
            >
              <Icon n="refresh" s={13} />
            </button>
          </div>
        </div>

        {creating && (
          <form class="form-box" style="margin-bottom:10px" onSubmit={handleCreateExtension}>
            <div class="grid-2">
              <label class="field">
                <span>{t("Extension ID")}</span>
                <input
                  type="text"
                  class="mono"
                  placeholder="my-extension"
                  value={newExtId}
                  onCompositionStart={startComposition} onCompositionEnd={endComposition}
                  onInput={(e) => setNewExtId(e.currentTarget.value)}
                />
              </label>
              <label class="field">
                <span>{t("Display name")}</span>
                <input
                  type="text"
                  placeholder={t("Optional")}
                  value={newExtName}
                  onCompositionStart={startComposition} onCompositionEnd={endComposition}
                  onInput={(e) => setNewExtName(e.currentTarget.value)}
                />
              </label>
            </div>
            <label class="field">
              <span>{t("Description")}</span>
              <input
                type="text"
                placeholder={t("What does this extension do?")}
                value={newExtDesc}
                onCompositionStart={startComposition} onCompositionEnd={endComposition}
                onInput={(e) => setNewExtDesc(e.currentTarget.value)}
              />
            </label>
            {createErr && <div class="err-inline small">{createErr}</div>}
            <div class="row gap-1">
              <button
                type="submit"
                class="btn-primary btn-xs"
                disabled={busyId === "__create__" || !newExtId.trim()}
              >
                {busyId === "__create__" ? t("Creating…") : t("Create")}
              </button>
              <button type="button" class="btn-ghost btn-xs" onClick={() => setCreating(false)}>
                {t("Cancel")}
              </button>
            </div>
          </form>
        )}

        {extensions.length === 0 ? (
          <div class="muted small">{t("No extensions installed.")}</div>
        ) : (
          <div class="item-list">{extensions.map((ext) => renderRow(ext))}</div>
        )}
      </div>
    </div>
  );
}
