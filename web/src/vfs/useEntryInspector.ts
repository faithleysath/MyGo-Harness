import type { TargetedKeyboardEvent } from "preact";
import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import { downloadAuthPath } from "../api/media.ts";
import { entryRawPath } from "../api/vfs.ts";
import { makeIdempotencyKey } from "../api/http.ts";
import { errorMessage } from "../shared/errors.ts";
import { formatBytesCompact } from "../shared/format.ts";
import { applyEditorInput } from "../documents/documentText.ts";
import { useI18n } from "../shared/i18n.ts";
import type { VfsEntryInfo } from "../shared/types.ts";
import { useImeGuard } from "../ui/ui.tsx";
import {
  arrayBufferToBase64,
  classifyVfsEntry,
  fetchEntryMedia,
  isTabularFile,
  MAX_INLINE_TEXT_BYTES,
  MAX_VFS_FILE_BYTES,
  parseCsv,
  tabularFormatMeta,
} from "./vfsUtils.ts";
import type { VfsPreviewPaneProps } from "./previewTypes.ts";
import { useSnapshots } from "./useSnapshots.ts";

import * as vfsApi from "../api/vfs.ts";

type PreviewMode = "preview" | "edit" | "web";
export function useEntryInspector({
  selectedEntries,
  activeEntry,
  initialEditMode = false,
  expanded,
  width,
  onOpenDoc,
  onSaved,
  onDirtyChange,
  onToast,
}: VfsPreviewPaneProps) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const ime = useImeGuard();

  const [loading, setLoading] = useState(false);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [tooLarge, setTooLarge] = useState(false);
  const [forceLoadLarge, setForceLoadLarge] = useState(false);

  const [isBinary, setIsBinary] = useState(false);
  const [content, setContent] = useState("");
  const [origContent, setOrigContent] = useState("");
  const [fileMeta, setFileMeta] = useState<VfsEntryInfo | null>(null);
  const [media, setMedia] = useState<{ url: string; mimeType: string; revision: string | null } | null>(null);
  const [truncated, setTruncated] = useState(false);
  const [imgSize, setImgSize] = useState<{ w: number; h: number } | null>(null);
  const [imgZoomFull, setImgZoomFull] = useState(false);

  const [mode, setMode] = useState<PreviewMode>("preview");
  const [wrapLines, setWrapLines] = useState(true);
  const [saving, setSaving] = useState(false);
  const [replacing, setReplacing] = useState(false);

  const replaceInputRef = useRef<HTMLInputElement>(null);
  const editorRef = useRef<HTMLTextAreaElement>(null);

  const isMulti = selectedEntries.length > 1;
  const singleEntry = !isMulti ? activeEntry || selectedEntries[0] || null : null;
  const isSingleFile = Boolean(singleEntry && singleEntry.entry_type === "file");
  const isSingleDir = Boolean(singleEntry && singleEntry.entry_type === "dir");

  const isDirty = content !== origContent;
  // Save receipts advance the revision, not the kind of an ongoing edit.
  const editing = isDirty || saving;
  const editKind = useRef(singleEntry);
  if (!editing) editKind.current = singleEntry;
  const kindEntry = editing ? editKind.current : singleEntry;
  const info = useMemo(
    () => (kindEntry ? classifyVfsEntry(kindEntry) : null),
    [kindEntry?.name, kindEntry?.entry_type, kindEntry?.mime_type]
  );

  const isDoc = info?.category === "markdown" && !!onOpenDoc;
  const blobUrl = media && media.revision === singleEntry?.revision_id ? media.url : null;
  const canTextEdit = isSingleFile && !isDoc && !truncated && !tooLarge && !isBinary && !!fileMeta?.revision_id && !loadError && !loading;
  const dirty = useRef(isDirty);
  dirty.current = editing;
  const life = useRef(new AbortController());
  const readSeq = useRef(0);
  const mutation = useRef(false);
  const retry = useRef<{ id: string; base: string; content: string } | null>(null);
  useEffect(() => () => { life.current.abort(); }, []);
  useLayoutEffect(() => {
    onDirtyChange(editing ? fileMeta : null);
    return () => onDirtyChange(null);
  }, [editing, fileMeta, onDirtyChange]);
  useEffect(() => {
    if (!singleEntry) return;
    setMode(!isDoc && (initialEditMode || !singleEntry.byte_len) && info?.isTextPreferred ? "edit" : "preview");
  }, [singleEntry?.entry_id, initialEditMode]);

  useEffect(() => {
    if (!singleEntry || !isSingleFile || !info || dirty.current) return;
    const ac = new AbortController();
    const sequence = ++readSeq.current;
    const current = () => !ac.signal.aborted && sequence === readSeq.current && !life.current.signal.aborted;
    let url: string | undefined;
    setFileMeta(null);
    setLoadError(null);
    setTruncated(false);
    setMedia(null);
    setContent("");
    setOrigContent("");
    setIsBinary(false);
    setTooLarge(false);
    setLoading(true);
    async function read(entry: VfsEntryInfo, kind: NonNullable<typeof info>) {
      if (!entry.heads.length) throw new Error(zh ? "文件修订尚未同步" : "File revision not yet available");
      if (!entry.revision_id) throw new Error(zh ? "请选择要查看的版本" : "Choose a revision to preview");
      if (kind.isMedia) {
        if (entry.byte_len > MAX_INLINE_TEXT_BYTES && !forceLoadLarge) { setTooLarge(true); return; }
        const blob = await fetchEntryMedia(entry, ac.signal);
        if (!current()) return;
        url = URL.createObjectURL(blob);
        setMedia({ url, mimeType: blob.type, revision: entry.revision_id });
        setIsBinary(true);
      } else if (kind.category === "binary" || kind.category === "archive") {
        setIsBinary(true);
      } else {
        const limit = forceLoadLarge && entry.byte_len <= 8 * 1024 * 1024 ? entry.byte_len : 64 * 1024;
        const result = await vfsApi.previewVfsFile(entry.path, limit, { signal: ac.signal });
        if (!current() || dirty.current) return;
        if (result.entry.entry_id !== entry.entry_id || result.entry.revision_id !== entry.revision_id) {
          throw new Error(zh ? "文件版本已变化，请刷新" : "File revision changed. Refresh to read it.");
        }
        setTruncated(result.truncated);
        setIsBinary(result.is_binary);
        setContent(result.content ?? "");
        setOrigContent(result.content ?? "");
        if (result.truncated) setMode("preview");
      }
      if (current()) setFileMeta(entry);
    }
    void read(singleEntry, info).catch(e => { if (current()) setLoadError(errorMessage(e)); })
      .finally(() => { if (current()) setLoading(false); });
    return () => { ac.abort(); if (url) URL.revokeObjectURL(url); };
  }, [singleEntry?.entry_id, singleEntry?.path, singleEntry?.revision_id, singleEntry?.heads.length, forceLoadLarge]);

  const { snapshots, snapBusy, snapsOpen, setSnapsOpen, snapError, changeSnapshot } =
    useSnapshots(singleEntry, zh, life, mutation, onSaved, onToast);

  const handleSave = async () => {
    if (!fileMeta?.entry_id || !fileMeta.revision_id || !isDirty || !canTextEdit || mutation.current) return;
    mutation.current = true;
    const base = fileMeta.revision_id;
    if (retry.current?.base !== base || retry.current?.content !== content) retry.current = { id: makeIdempotencyKey(), base, content };
    setSaving(true);
    try {
      const updated = await vfsApi.writeVfsFile({ command_id: retry.current.id, entry_id: fileMeta.entry_id, base_revision: base, mime_type: fileMeta.mime_type, content });
      if (life.current.signal.aborted) return;
      retry.current = null;
      setFileMeta(updated);
      setOrigContent(content);
      onSaved(updated);
      onToast(t("VFS file saved"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      mutation.current = false;
      if (!life.current.signal.aborted) setSaving(false);
    }
  };

  const handleReplaceFile = async (file: File) => {
    if (!singleEntry?.entry_id || !singleEntry.revision_id || mutation.current || isDirty) return;
    if (file.size > MAX_VFS_FILE_BYTES) {
      onToast(
        `${file.name}: ${zh ? "超过 50 MiB" : "exceeds 50 MiB"} (${formatBytesCompact(file.size)})`,
        "danger"
      );
      return;
    }
    mutation.current = true;
    setReplacing(true);
    try {
      const buf = await file.arrayBuffer();
      const b64 = arrayBufferToBase64(buf);
      const updated = await vfsApi.writeVfsFile({
          entry_id: singleEntry.entry_id,
          command_id: makeIdempotencyKey(),
          base_revision: singleEntry.revision_id,
          content_base64: b64,
          mime_type: file.type || undefined,
        });
      if (life.current.signal.aborted) return;
      setFileMeta(updated);
      onSaved(updated);
      onToast(t("File replaced"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      mutation.current = false;
      if (!life.current.signal.aborted) setReplacing(false);
    }
  };

  const handleDownload = async (entry: VfsEntryInfo) => {
    try {
      if (entry.entry_id && entry.revision_id) await downloadAuthPath(entryRawPath(entry.entry_id, entry.revision_id), entry.name);
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const onEditorKeyDown = (e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
    if (ime.isImeEnter(e)) return;
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "s") {
      e.preventDefault();
      if (isDirty) void handleSave();
      return;
    }
    if (e.key === "Tab" && !e.metaKey && !e.ctrlKey && !e.altKey) {
      e.preventDefault();
      const el = e.currentTarget;
      const start = el.selectionStart;
      const end = el.selectionEnd;
      const next = `${el.value.slice(0, start)}  ${el.value.slice(end)}`;
      setContent(applyEditorInput(content, next));
      requestAnimationFrame(() => {
        el.selectionStart = el.selectionEnd = start + 2;
      });
    }
  };

  function openEditor() {
    if (isDoc && singleEntry?.entry_id) { onOpenDoc!(singleEntry.entry_id); return; }
    if (canTextEdit) { setMode("edit"); requestAnimationFrame(() => editorRef.current?.focus()); }
  }

  const lineCount = useMemo(() => {
    let lines = content.length ? 1 : 0;
    for (let i = content.indexOf("\n"); i !== -1; i = content.indexOf("\n", i + 1)) lines++;
    return lines;
  }, [content]);

  const table = useMemo(() => mode === "preview" && singleEntry && isTabularFile(singleEntry.name, singleEntry.mime_type) && content.trim()
    ? parseCsv(content, tabularFormatMeta(singleEntry.name, singleEntry.mime_type).delimiter) : null,
    [mode, singleEntry?.name, singleEntry?.mime_type, content]);
  const paneStyle = expanded ? undefined : `width:${width}px`;

  return {
    locale, t, zh, ime, loading, loadError, tooLarge, setForceLoadLarge, isBinary, content, setContent,
    fileMeta, media, truncated, imgSize, setImgSize, imgZoomFull, setImgZoomFull, mode, setMode, wrapLines,
    setWrapLines, saving, replacing, snapshots, snapBusy, snapsOpen, setSnapsOpen, replaceInputRef,
    editorRef, isMulti, singleEntry, isSingleDir, info, isDoc, blobUrl, canTextEdit, isDirty,
    snapError, changeSnapshot, handleSave, handleReplaceFile, handleDownload, onEditorKeyDown, openEditor,
    lineCount, table, paneStyle
  };
}
export type EntryInspector = ReturnType<typeof useEntryInspector>;
