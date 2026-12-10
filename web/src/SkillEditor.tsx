import { useCallback, useEffect, useRef, useState } from "preact/hooks";
import { apiFetch, errorMessage } from "./api.ts";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type { SkillDetailResp, SkillFileDetail, SkillSummary, VfsReadResp } from "./types.ts";
import { ConfirmDialog, SkeletonLines, Spinner, useImeGuard } from "./ui.tsx";
import { MAX_INLINE_TEXT_BYTES, validateSingleSegmentName } from "./vfsUtils.ts";

// The skill detail response contains bounded, possibly lossy text previews.
function editableFile(file?: SkillFileDetail): boolean {
  return !file || Boolean(file.revision_id && !file.truncated && typeof file.content === "string" && !/[\0\uFFFD]/.test(file.content));
}

export function SkillEditor({ name, catalogHash, onDirtyChange, onOpenVfsPath, onDelete, onSaved, onToast }: {
  name: string;
  catalogHash?: string;
  onDirtyChange: (dirty: boolean) => void;
  onOpenVfsPath?: (path: string) => void;
  onDelete: () => void;
  onSaved: () => Promise<void>;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const ime = useImeGuard();
  const [base, setBase] = useState<SkillDetailResp | null>(null);
  const [draft, setDraft] = useState(new Map<string, string | null>());
  const [active, setActive] = useState("SKILL.md");
  const [adding, setAdding] = useState(false);
  const [newName, setNewName] = useState("");
  const [confirm, setConfirm] = useState<"reload" | "remove" | null>(null);
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [needsBase, setNeedsBase] = useState(false);
  const [error, setError] = useState("");
  const request = useRef<AbortController | null>(null);
  const savingRef = useRef(false);
  const mounted = useRef(true);
  const dirty = draft.size > 0;
  const current = useRef({ dirty, hash: base?.skill.content_hash });
  current.current = { dirty, hash: base?.skill.content_hash };

  const load = useCallback(async (discardDraft = false) => {
    request.current?.abort();
    const ctrl = new AbortController();
    request.current = ctrl;
    setLoading(true);
    setError("");
    try {
      const body = await apiFetch<SkillDetailResp>(`/skills/${encodeURIComponent(name)}`, { signal: ctrl.signal });
      if (ctrl.signal.aborted || (!discardDraft && current.current.dirty)) return;
      setBase(body);
      setDraft(new Map());
      setNeedsBase(false);
      setActive((old) => Object.hasOwn(body.files, old) ? old : "SKILL.md");
    } catch (err) {
      if (!ctrl.signal.aborted) setError(errorMessage(err));
    } finally {
      if (!ctrl.signal.aborted) setLoading(false);
    }
  }, [name]);

  useEffect(() => {
    mounted.current = true;
    return () => { mounted.current = false; request.current?.abort(); };
  }, []);
  useEffect(() => {
    if (!savingRef.current && !current.current.dirty && (!current.current.hash || current.current.hash !== catalogHash)) void load();
  }, [catalogHash, load, dirty]);
  useEffect(() => {
    onDirtyChange(dirty);
    return () => onDirtyChange(false);
  }, [dirty, onDirtyChange]);

  const fileNames = [...new Set([...Object.keys(base?.files || {}), ...draft.keys()])]
    .filter((key) => draft.get(key) !== null)
    .sort((a, b) => a === "SKILL.md" ? -1 : b === "SKILL.md" ? 1 : a.localeCompare(b));
  const file = base && Object.hasOwn(base.files, active) ? base.files[active] : undefined;
  const text = draft.get(active) ?? file?.content ?? "";
  const locked = !base || loading || saving || needsBase;
  const relativePath = base?.skill.path || `/skills/${name}`;
  const activePath = file?.path || `${relativePath}/${active}`;
  const stale = Boolean(dirty && base && base.skill.content_hash !== catalogHash);

  const change = (key: string, value: string | null) => {
    setDraft((old) => {
      const next = new Map(old);
      const original = base && Object.hasOwn(base.files, key) ? base.files[key] : undefined;
      if (original ? value === original.content : value === null) next.delete(key);
      else next.set(key, value);
      return next;
    });
  };

  const addFile = () => {
    const key = newName.trim();
    if (!key || key.split("/").some((part) => !part || validateSingleSegmentName(part))) {
      setError(zh ? "请输入有效的相对文件路径。" : "Enter a valid relative file path.");
      return;
    }
    if (!fileNames.includes(key)) {
      const existing = base && Object.hasOwn(base.files, key) ? base.files[key] : undefined;
      if (existing) setDraft((old) => { const next = new Map(old); next.delete(key); return next; });
      else change(key, "");
    }
    setError("");
    setActive(key);
    setAdding(false);
    setNewName("");
  };

  const loadFullText = async () => {
    if (!base || !file?.revision_id || file.byte_len > MAX_INLINE_TEXT_BYTES || savingRef.current) return;
    request.current?.abort();
    const ctrl = new AbortController();
    request.current = ctrl;
    setLoading(true);
    setError("");
    try {
      const params = new URLSearchParams({ path: file.path, max_bytes: String(file.byte_len) });
      const full = await apiFetch<VfsReadResp>(`/vfs/file?${params}`, { signal: ctrl.signal });
      if (ctrl.signal.aborted) return;
      if (full.entry.entry_id !== file.entry_id || full.entry.revision_id !== file.revision_id) {
        throw new Error(zh ? "文件已更新，请重新载入技能。" : "The file changed. Reload the skill to read its new revision.");
      }
      if (full.is_binary || full.truncated || typeof full.content !== "string") {
        throw new Error(zh ? "请在文件浏览器中查看此文件。" : "Open this file in Files to view its contents.");
      }
      const complete = { ...file, content: full.content, truncated: false };
      setBase({ ...base, files: { ...base.files, [active]: complete } });
    } catch (err) {
      if (!ctrl.signal.aborted) setError(errorMessage(err));
    } finally {
      if (!ctrl.signal.aborted) setLoading(false);
    }
  };

  const save = async () => {
    if (!base || locked || savingRef.current || !dirty) return;
    const deleting = [...draft.values()].includes(null);
    const revisions = new Map<string, string>();
    const files = new Map<string, string>();
    for (const [key, original] of Object.entries(base.files)) {
      if (!deleting && !draft.has(key)) continue;
      if (!original.revision_id || (deleting && !draft.has(key) && !editableFile(original))) {
        setError(zh ? "此技能含有冲突版本或未完整读取的文件。请先载入全文，或在文件浏览器中单独移除文件。" : "This skill contains a conflict or a partial file. Load the full text or remove the individual file in Files.");
        return;
      }
      revisions.set(key, original.revision_id);
      if (deleting && !draft.has(key)) files.set(key, original.content!);
    }
    for (const [key, value] of draft) if (value !== null) files.set(key, value);
    savingRef.current = true;
    setSaving(true);
    setError("");
    try {
      await apiFetch<SkillSummary>(`/skills/${encodeURIComponent(name)}/files`, {
        method: "PUT",
        body: { files: Object.fromEntries(files), base_revisions: Object.fromEntries(revisions), delete_missing: deleting },
      });
      if (!mounted.current) return;
      setNeedsBase(true);
      onToast(t("Skill saved & synced to VFS"), "ok");
      await Promise.all([load(true), onSaved()]);
    } catch (err) {
      if (mounted.current) setError(errorMessage(err));
    } finally {
      savingRef.current = false;
      if (mounted.current) setSaving(false);
    }
  };

  const reload = () => {
    if (dirty && !needsBase) setConfirm("reload");
    else void load(true);
  };
  return <>
    {error && <div class="err-inline small" role="alert">{error}</div>}
    {(stale || error || needsBase) && <div class="row gap-2 small" style="padding:6px 12px">
      {stale && !needsBase && <span>{zh ? "工作区版本已变更，草稿已保留。" : "The workspace revision changed. Your draft is preserved."}</span>}
      {needsBase && <span>{zh ? "已保存，正在核对当前版本。" : "Saved. Checking current file revisions."}</span>}
      <button type="button" class="btn-ghost btn-xs" disabled={saving || loading} onClick={reload}>{zh ? "重新载入" : "Reload"}</button>
    </div>}
    {!base && loading && <SkeletonLines rows={3} compact />}
    {base && <>
      <div class="wb-code-bar">
        <div class="ext-file-tabs no-scrollbar">
          {fileNames.map((key) => <button type="button" key={key} class={`ext-file-tab mono ${active === key ? "active" : ""}`} onClick={() => setActive(key)}>
            {key}{draft.has(key) && <span class="ext-dirty-dot" />}
          </button>)}
          {adding ? <div class="ext-new-file-inline">
            <input class="mono xs" autoFocus placeholder="helper.py" aria-label={t("Add companion script or template")} value={newName}
              onCompositionStart={ime.onCompositionStart} onCompositionEnd={ime.onCompositionEnd}
              onInput={(e) => setNewName(e.currentTarget.value)} onKeyDown={(e) => {
                if (ime.isImeEnter(e)) return;
                if (e.key === "Enter") { e.preventDefault(); addFile(); }
                else if (e.key === "Escape") { setAdding(false); setNewName(""); }
              }} />
            <button type="button" class="btn-ghost btn-xs" disabled={locked} onClick={addFile}>{t("Add")}</button>
          </div> : <button type="button" class="btn-ghost btn-xs" disabled={locked} title={t("Add companion script or template")} aria-label={t("Add companion script or template")} onClick={() => setAdding(true)}><Icon n="plus" s={12} /></button>}
        </div>
        <div class="row gap-1">
          {onOpenVfsPath && <button type="button" class="btn-ghost btn-xs" onClick={() => onOpenVfsPath(activePath)}><Icon n="folderOpen" s={12} />{t("Open in Files")}</button>}
          {active !== "SKILL.md" && <button type="button" class="btn-ghost btn-xs" disabled={locked} title={t("Remove file")} aria-label={t("Remove file")} onClick={() => setConfirm("remove")}><Icon n="trash" s={12} /></button>}
          <button type="button" class="btn-danger-muted btn-xs" disabled={saving} onClick={onDelete}>{t("Delete skill")}</button>
          <button type="button" class="btn-primary btn-xs" disabled={locked || !dirty} onClick={() => void save()}>{saving && <Spinner size={12} />}{saving ? t("Saving…") : t("Save")}</button>
        </div>
      </div>
      {!editableFile(file) && <div class="row gap-2 small" style="padding:6px 12px">
        <span>{file?.heads.length && file.heads.length > 1 ? (zh ? "文件有多个版本头，请在文件中查看。" : "This file has multiple revision heads. Open it in Files to review.") : (zh ? "只读预览" : "Read-only preview")}</span>
        {file?.truncated && file.revision_id && file.byte_len <= MAX_INLINE_TEXT_BYTES && <button type="button" class="btn-ghost btn-xs" disabled={locked} onClick={() => void loadFullText()}>{zh ? "载入全文" : "Load full text"}</button>}
      </div>}
      <textarea class="wb-code-textarea mono" spellcheck={false} aria-label={active} readOnly={locked || !editableFile(file)} value={text}
        onCompositionStart={ime.onCompositionStart} onCompositionEnd={ime.onCompositionEnd}
        onInput={(e) => change(active, e.currentTarget.value)} onKeyDown={(e) => {
          if (!ime.isImeEnter(e) && (e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "s") { e.preventDefault(); void save(); }
        }} />
      <div class="wb-code-foot xs muted"><span class="mono">{activePath}</span><span>{dirty && !needsBase ? t("Unsaved") : t("Saved")}</span></div>
    </>}
    <ConfirmDialog open={confirm !== null}
      title={confirm === "remove" ? `${t("Remove file")} ${active}?` : t("Discard unsaved changes?")}
      description={confirm === "remove" ? t("The file will be removed from this skill once saved.") : t("Your current edits have not been saved yet and will be lost.")}
      confirmLabel={confirm === "remove" ? t("Remove file") : t("Discard changes")} danger
      onCancel={() => setConfirm(null)} onConfirm={() => {
        if (confirm === "remove") { change(active, null); setActive("SKILL.md"); }
        else if (confirm === "reload") void load(true);
        setConfirm(null);
      }} />
  </>;
}
