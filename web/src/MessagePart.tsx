import { useEffect, useRef, useState } from "preact/hooks";
import { acquireMessagePartUrl, acquireUploadUrl, apiFetch, downloadAuthPath, errorMessage } from "./api.ts";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type { ContentBlock } from "./types.ts";
import { useImeGuard } from "./ui.tsx";

export type ImagePreview = (image: { url: string; alt: string }) => void;

export function SavePart({ path, filename }: { path: string; filename: string }) {
  const { locale } = useI18n();
  const zh = locale === "zh";
  const [open, setOpen] = useState(false);
  const [dest, setDest] = useState("");
  const [status, setStatus] = useState("");
  const [busy, setBusy] = useState(false);
  const lock = useRef(false);
  const ime = useImeGuard();
  const save = async () => {
    if (!dest.trim() || lock.current) return;
    lock.current = true;
    setBusy(true);
    setStatus("");
    try {
      const saved = await apiFetch<{ path: string }>(path + "/save", { method: "POST", body: { path: dest } });
      setStatus((zh ? "已保存至 " : "Saved to ") + saved.path);
      setOpen(false);
    } catch (e) { setStatus(errorMessage(e)); }
    finally { lock.current = false; setBusy(false); }
  };
  return <span class="small">
    {open ? <span class="row gap-1">
      <input aria-label={zh ? "工作区文件路径" : "Workspace file path"} value={dest} disabled={busy}
        onInput={(e) => setDest(e.currentTarget.value)} onCompositionStart={ime.onCompositionStart} onCompositionEnd={ime.onCompositionEnd}
        onKeyDown={(e) => { if (ime.isImeEnter(e)) return; if (e.key === "Enter") { e.preventDefault(); void save(); } else if (e.key === "Escape") setOpen(false); }} />
      <button type="button" class="btn-ghost btn-xs" disabled={busy || !dest.trim()} onClick={save}>{zh ? "保存" : "Save"}</button>
      <button type="button" class="btn-ghost btn-xs" disabled={busy} onClick={() => setOpen(false)}>{zh ? "取消" : "Cancel"}</button>
    </span> : <button type="button" class="btn-ghost btn-xs" onClick={() => { setDest("/" + filename.replace(/[/\\]/g, "_")); setOpen(true); setStatus(""); }}>
      {zh ? "存入工作区" : "Save to workspace"}</button>}
    {status && <span role="status">{status}</span>}
  </span>;
}

export function MessagePart({ block, onPreview }: { block: ContentBlock; onPreview?: ImagePreview }) {
  const { locale, t } = useI18n();
  const zh = locale === "zh";
  const src = block.source;
  const mid = src?.owner_kind === "message_part" ? src.owner_id : "";
  const index = src && /^(0|[1-9]\d*)$/.test(src.slot) ? Number(src.slot) : -1;
  const upload = block.upload_id || (src?.owner_kind === "temp_upload" ? src.owner_id : "");
  const path = mid && Number.isSafeInteger(index) && index >= 0 ? `/messages/${encodeURIComponent(mid)}/parts/${index}`
    : upload ? `/uploads/${encodeURIComponent(upload)}` : "";
  const [media, setMedia] = useState<{ path: string; url: string; mimeType: string } | null>(null);
  const [error, setError] = useState("");
  const [retry, setRetry] = useState(0);
  const title = block.filename || (zh ? "附件" : "Attachment") + (index >= 0 ? ` ${index + 1}` : "");
  useEffect(() => {
    let alive = true;
    let release: (() => void) | undefined;
    setError("");
    setMedia(null);
    if (path && block.type !== "file") {
      const request = mid ? acquireMessagePartUrl(mid, index) : acquireUploadUrl(upload);
      request.then((handle) => {
        if (!alive) { handle.release(); return; }
        release = handle.release;
        setMedia({ path, url: handle.url, mimeType: handle.mimeType });
      }).catch((e) => { if (alive) setError(errorMessage(e)); });
    }
    return () => { alive = false; release?.(); };
  }, [path, block.type, retry]);
  if (!path) return <div class="md-embed-card"><Icon n="paperclip" s={14} />
    {title} · {src?.owner_kind === "inbox_part" ? (zh ? "投递后可下载" : "Available after delivery") : (zh ? "来源不可用" : "Source unavailable")}</div>;
  const ready = media?.path === path ? media : null;
  return <div class="blocks">
    {ready && block.type === "image" && ["image/png", "image/jpeg", "image/webp", "image/gif", "image/avif", "image/bmp"].includes(ready.mimeType) &&
      <button type="button" class="btn-ghost" title={t("Click to enlarge")} onClick={() => onPreview?.({ url: ready.url, alt: title })}>
        <img class="media-img" loading="lazy" src={ready.url} alt={title} /></button>}
    {ready && block.type === "audio" && ready.mimeType.startsWith("audio/") && <audio class="media-av" controls src={ready.url} />}
    {ready && block.type === "video" && ready.mimeType.startsWith("video/") && <video class="media-av" controls src={ready.url} />}
    <div class="md-embed-card"><Icon n="paperclip" s={14} />
      <div class="md-embed-meta"><span class="md-embed-title">{title}</span><span class="md-embed-sub mono">{ready?.mimeType || block.mime_type || block.type}</span></div>
      <button type="button" class="btn-ghost btn-xs" onClick={() => void downloadAuthPath(path + "/raw", block.filename || "").catch((e) => setError(errorMessage(e)))}>
        <Icon n="download" s={12} /> {zh ? "下载" : "Download"}</button>
      <SavePart path={path} filename={block.filename || `part-${index + 1}`} />
    </div>
    {error && <div class="media-err" role="status">{error} {block.type !== "file" && <button type="button" class="btn-ghost btn-xs" onClick={() => setRetry((n) => n + 1)}>{zh ? "重试" : "Retry"}</button>}</div>}
  </div>;
}
