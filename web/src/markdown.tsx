import { createContext, type ComponentChildren } from "preact";
import { useContext, useEffect, useMemo, useRef, useState } from "preact/hooks";
import {
  ApiError,
  acquireBlobUrl,
  acquireBlockFileUrl,
  acquireMediaUrl,
  acquireNodeFsUrl,
  acquireVfsUrl,
  apiFetch,
  copyText,
  downloadAuthPath,
  errorMessage,
  formatBytesCompact,
  importNodeFsToVfs,
  saveBlobToVfs,
  saveBlockToVfs,
} from "./api.ts";
import { showToast } from "./appStore.ts";
import { HighlightedCode } from "./highlight.tsx";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type { BlockDetailResp, PointerView } from "./types.ts";
import { isTabularFile, parseCsv, tabularFormatMeta } from "./vfsUtils.ts";

export interface MarkdownActions {
  onOpenBlock?: (blockId: string) => void;
  onOpenCanvas?: (canvasId: string) => void;
  onLightbox?: (src: string, alt?: string) => void;
}

export const MarkdownActionsContext = createContext<MarkdownActions>({});

const TABLE_SEP_RE = /^\s*\|?(\s*:?-{3,}:?\s*\|)+\s*:?-{3,}:?\s*\|?\s*$/;
const HR_RE = /^(\*\s*\*\s*\*|-{3,}|_{3,})\s*$/;
const FENCE_OPEN_RE = /^```(.*)$/;
const HEADING_RE = /^(#{1,6})(?:\s+(.*)|\s*)$/;
const UL_RE = /^\s*[-*+]\s+(.*)$/;
const OL_RE = /^\s*\d+\.\s+(.*)$/;
const TASK_RE = /^\[([ xX])\]\s+(.*)$/;
const STANDALONE_EMBED_RE = /^\s*!\[([^\]]*)\]\(([^)\s]+)\)\s*$/;

type HeadingTag = "h1" | "h2" | "h3" | "h4" | "h5" | "h6";

function isTableStart(line: string, nextLine: string | undefined): boolean {
  return Boolean(line && nextLine && line.includes("|") && TABLE_SEP_RE.test(nextLine));
}

function isBlockStart(line: string, nextLine: string | undefined): boolean {
  if (!line.trim()) return true;
  return (
    FENCE_OPEN_RE.test(line) ||
    HEADING_RE.test(line) ||
    HR_RE.test(line) ||
    STANDALONE_EMBED_RE.test(line) ||
    line.startsWith(">") ||
    UL_RE.test(line) ||
    OL_RE.test(line) ||
    isTableStart(line, nextLine)
  );
}

function safeUrl(raw: string): string | null {
  try {
    const u = new URL(raw, "https://invalid.local");
    if (["http:", "https:", "mailto:"].includes(u.protocol)) {
      return raw.startsWith("http://") || raw.startsWith("https://") || raw.startsWith("mailto:")
        ? raw
        : null;
    }
  } catch {}
  return null;
}

function parseEmbedUri(rawUri: string):
  | { kind: "block"; blockId: string }
  | { kind: "vfs"; path: string; fallbackBlobHash?: string }
  | { kind: "nodefs"; node: string; path: string }
  | { kind: "blob"; hash: string }
  | { kind: "attachment"; id: string }
  | { kind: "http"; url: string }
  | null {
  const uri = rawUri.trim();
  if (uri.startsWith("block://")) {
    const blockId = uri.slice("block://".length).split(/[?#]/)[0].trim();
    return blockId ? { kind: "block", blockId } : null;
  }
  if (uri.startsWith("vfs://")) {
    const afterScheme = uri.slice("vfs://".length);
    const hashIdx = afterScheme.indexOf("#");
    const frag = hashIdx >= 0 ? afterScheme.slice(hashIdx + 1) : "";
    const fbMatch = /(?:^|&)blob=([0-9a-f]{64})/i.exec(frag);
    let p = (hashIdx >= 0 ? afterScheme.slice(0, hashIdx) : afterScheme).split("?")[0].trim();
    if (!p.startsWith("/")) p = `/${p}`;
    return { kind: "vfs", path: p, fallbackBlobHash: fbMatch?.[1] };
  }
  if (uri.startsWith("nodefs://")) {
    const rest = uri.slice("nodefs://".length).split(/[?#]/)[0];
    const slash = rest.indexOf("/");
    if (slash > 0) {
      const node = decodeURIComponent(rest.slice(0, slash));
      const absPath = rest.slice(slash);
      if (node && absPath) return { kind: "nodefs", node, path: absPath };
    }
    return null;
  }
  if (uri.startsWith("blob://")) {
    const hash = uri.slice("blob://".length).split(/[?#]/)[0].replace(/^blake3_/, "").trim();
    return hash ? { kind: "blob", hash } : null;
  }
  if (uri.startsWith("attachment://")) {
    const id = uri.slice("attachment://".length).split(/[?#]/)[0].trim();
    return id ? { kind: "attachment", id } : null;
  }
  const http = safeUrl(uri);
  if (http && (http.startsWith("http://") || http.startsWith("https://"))) {
    return { kind: "http", url: http };
  }
  return null;
}

function inferKindFromNameOrMime(
  name: string,
  mime?: string
): "image" | "video" | "audio" | "pdf" | "csv" | "file" {
  const m = (mime || "").toLowerCase().split(";")[0].trim();
  const ext = name.includes(".") ? name.slice(name.lastIndexOf(".") + 1).toLowerCase() : "";
  if (m.startsWith("image/") || ["png", "jpg", "jpeg", "webp", "gif", "svg", "avif", "bmp"].includes(ext)) {
    return "image";
  }
  if (m.startsWith("video/") || ["mp4", "webm", "mov", "m4v", "ogv"].includes(ext)) {
    return "video";
  }
  if (m.startsWith("audio/") || ["mp3", "wav", "ogg", "m4a", "flac", "aac"].includes(ext)) {
    return "audio";
  }
  if (m === "application/pdf" || ext === "pdf") {
    return "pdf";
  }
  if (isTabularFile(name, m)) return "csv";
  return "file";
}

function CsvMiniTable({
  text,
  delimiter = ",",
  maxRows = 12,
}: {
  text: string;
  delimiter?: "," | "\t";
  maxRows?: number;
}) {
  const parsed = useMemo(() => parseCsv(text, delimiter), [text, delimiter]);
  const visible = parsed.rows.slice(0, maxRows);
  return (
    <div class="md-table-wrap md-csv-mini">
      <table>
        <thead>
          <tr>
            {parsed.headers.map((h, i) => (
              <th key={i}>{h}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {visible.map((r, ri) => (
            <tr key={ri}>
              {parsed.headers.map((_, ci) => (
                <td key={ci}>{r[ci] ?? ""}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
      {parsed.rows.length > maxRows && (
        <div class="muted text-xs" style={{ padding: "4px 8px" }}>
          +{parsed.rows.length - maxRows} more rows
        </div>
      )}
    </div>
  );
}

function describeResourceError(e: unknown, locale: string, isNodeFs = false): string {
  const zh = locale === "zh";
  if (e instanceof ApiError) {
    if (e.status === 503 || e.status === 502 || e.status === 504) {
      return zh
        ? "宿主机节点离线或暂不可达 (HTTP 503)"
        : "Host node offline or unreachable (HTTP 503)";
    }
    if (e.status === 404) {
      return isNodeFs
        ? zh
          ? "原宿主机文件不存在或已被删除 (HTTP 404)"
          : "Source host file not found or deleted (HTTP 404)"
        : zh
          ? "文件不存在或已被删除 (HTTP 404)"
          : "File not found or deleted (HTTP 404)";
    }
    if (e.status === 403) {
      return zh
        ? "访问被集群 ACL 或能力上限拒绝 (HTTP 403)"
        : "Access denied by cluster ACL / cap ceiling (HTTP 403)";
    }
    return e.message || `HTTP ${e.status}`;
  }
  return errorMessage(e);
}

function InlineAuthResource({
  source,
  fallbackSource,
  fallbackNotice,
  label,
  filePath,
  subtitle,
  downloadPath,
  extraAction,
  hideExtraOnError = false,
  isNodeFs = false,
}: {
  source: () => Promise<{ url: string; mimeType: string; release: () => void }>;
  fallbackSource?: () => Promise<{ url: string; mimeType: string; release: () => void }>;
  fallbackNotice?: string;
  label: string;
  filePath?: string;
  subtitle?: string;
  downloadPath?: string;
  extraAction?: ComponentChildren;
  hideExtraOnError?: boolean;
  isNodeFs?: boolean;
}) {
  const { locale } = useI18n();
  const actions = useContext(MarkdownActionsContext);
  const [url, setUrl] = useState<string | null>(null);
  const [mime, setMime] = useState<string>("");
  const [csvText, setCsvText] = useState<string | null>(null);
  const [err, setErr] = useState<string>("");
  const [usedFallback, setUsedFallback] = useState(false);
  const kindTarget = filePath || label;

  useEffect(() => {
    let alive = true;
    let releaseFn: (() => void) | null = null;
    setErr("");
    setCsvText(null);
    setUsedFallback(false);

    const handleLoaded = (res: { url: string; mimeType: string; release: () => void }, fb: boolean) => {
      if (!alive) {
        res.release();
        return;
      }
      releaseFn = res.release;
      setUrl(res.url);
      setMime(res.mimeType);
      setUsedFallback(fb);
      if (inferKindFromNameOrMime(kindTarget, res.mimeType) === "csv") {
        void fetch(res.url)
          .then((r) => r.text())
          .then((txt) => alive && setCsvText(txt))
          .catch(() => {});
      }
    };

    source()
      .then((res) => handleLoaded(res, false))
      .catch((e) => {
        if (!alive) return;
        if (fallbackSource) {
          fallbackSource()
            .then((fbRes) => handleLoaded(fbRes, true))
            .catch(() => {
              if (alive) setErr(describeResourceError(e, locale, isNodeFs));
            });
        } else {
          setErr(describeResourceError(e, locale, isNodeFs));
        }
      });
    return () => {
      alive = false;
      releaseFn?.();
    };
  }, [source, fallbackSource, kindTarget, locale, isNodeFs]);

  const effectiveSubtitle = usedFallback && fallbackNotice
    ? `${fallbackNotice}${subtitle ? ` · ${subtitle}` : ""}`
    : subtitle;

  const kind = inferKindFromNameOrMime(kindTarget, mime);
  const onDownload = () => {
    if (downloadPath && !usedFallback) {
      void downloadAuthPath(downloadPath, label).catch((e) => showToast(errorMessage(e), "danger"));
    } else if (url) {
      const a = document.createElement("a");
      a.href = url;
      a.download = label || "download";
      document.body.appendChild(a);
      a.click();
      a.remove();
    }
  };

  if (err) {
    return (
      <div class="md-embed-card md-embed-err">
        <Icon n="alert" s={14} />
        <div class="md-embed-meta">
          <div class="md-embed-title">{label}</div>
          <div class="md-embed-sub mono">{subtitle ? `${subtitle} · ` : ""}{err}</div>
        </div>
        {!hideExtraOnError && extraAction}
      </div>
    );
  }

  if (kind === "image") {
    return (
      <figure class="md-embed-figure">
        {url ? (
          <img
            src={url}
            alt={label}
            class="md-embed-img"
            loading="lazy"
            onClick={() => actions.onLightbox?.(url, label)}
          />
        ) : (
          <div class="md-embed-loading">{locale === "zh" ? "加载图片中…" : "Loading image…"}</div>
        )}
        <figcaption class="md-embed-caption">
          <span class="truncate">{label}</span>
          {effectiveSubtitle && <span class="mono muted truncate">{effectiveSubtitle}</span>}
          <span class="row gap-1">
            {extraAction}
            {url && (
              <button type="button" class="btn-icon btn-xs" title={locale === "zh" ? "下载" : "Download"} onClick={onDownload}>
                <Icon n="download" s={12} />
              </button>
            )}
          </span>
        </figcaption>
      </figure>
    );
  }

  if (kind === "video") {
    return (
      <figure class="md-embed-figure">
        {url ? (
          <video class="md-embed-video" controls playsInline preload="metadata" src={url} />
        ) : (
          <div class="md-embed-loading">{locale === "zh" ? "加载视频中…" : "Loading video…"}</div>
        )}
        <figcaption class="md-embed-caption">
          <span class="truncate">{label}</span>
          {effectiveSubtitle && <span class="mono muted truncate">{effectiveSubtitle}</span>}
          <span class="row gap-1">
            {extraAction}
            {url && (
              <button type="button" class="btn-icon btn-xs" title={locale === "zh" ? "下载" : "Download"} onClick={onDownload}>
                <Icon n="download" s={12} />
              </button>
            )}
          </span>
        </figcaption>
      </figure>
    );
  }

  if (kind === "audio") {
    return (
      <div class="md-embed-card">
        <Icon n="music" s={16} />
        <div class="md-embed-meta" style={{ flex: 1 }}>
          <div class="md-embed-title">{label}</div>
          {effectiveSubtitle && <div class="md-embed-sub mono">{effectiveSubtitle}</div>}
          {url && <audio class="md-embed-audio" controls preload="metadata" src={url} />}
        </div>
        <div class="row gap-1">
          {extraAction}
          {url && (
            <button type="button" class="btn-icon btn-xs" title={locale === "zh" ? "下载" : "Download"} onClick={onDownload}>
              <Icon n="download" s={13} />
            </button>
          )}
        </div>
      </div>
    );
  }

  if (kind === "pdf") {
    return (
      <div class="md-embed-block-card">
        <div class="md-embed-block-head">
          <span class="row gap-1 truncate">
            <Icon n="fileText" s={13} />
            <strong class="truncate">{label}</strong>
            <span class="pill xs">PDF</span>
          </span>
          <span class="row gap-1">
            {extraAction}
            {url && (
              <button type="button" class="btn-ghost btn-xs" onClick={onDownload}>
                <Icon n="download" s={12} /> {locale === "zh" ? "下载" : "Download"}
              </button>
            )}
          </span>
        </div>
        {url ? (
          <iframe src={url} title={label} class="md-embed-pdf" />
        ) : (
          <div class="md-embed-loading">{locale === "zh" ? "加载 PDF 中…" : "Loading PDF…"}</div>
        )}
      </div>
    );
  }

  if (kind === "csv" && csvText !== null) {
    const fmt = tabularFormatMeta(kindTarget, mime);
    return (
      <div class="md-embed-block-card">
        <div class="md-embed-block-head">
          <span class="row gap-1">
            <Icon n="table" s={13} />
            <strong>{label}</strong>
            <span class="pill xs">{fmt.label}</span>
          </span>
          <span class="row gap-1">
            {extraAction}
            <button type="button" class="btn-ghost btn-xs" onClick={onDownload}>
              <Icon n="download" s={12} /> {locale === "zh" ? "下载" : "Download"}
            </button>
          </span>
        </div>
        <CsvMiniTable text={csvText} delimiter={fmt.delimiter} />
      </div>
    );
  }

  return (
    <div class="md-embed-card">
      <Icon n="paperclip" s={15} />
      <div class="md-embed-meta">
        <div class="md-embed-title">{label}</div>
        <div class="md-embed-sub mono">
          {mime || "application/octet-stream"}
          {effectiveSubtitle ? ` · ${effectiveSubtitle}` : ""}
        </div>
      </div>
      <div class="row gap-1">
        {extraAction}
        <button type="button" class="btn-ghost btn-xs" onClick={onDownload}>
          <Icon n="download" s={12} /> {locale === "zh" ? "下载" : "Download"}
        </button>
      </div>
    </div>
  );
}

function InlineVfsEmbed({
  path,
  alt,
  fallbackBlobHash,
}: {
  path: string;
  alt: string;
  fallbackBlobHash?: string;
}) {
  const { locale } = useI18n();
  const name = alt || path.split("/").filter(Boolean).pop() || path;
  const loader = useMemo(() => () => acquireVfsUrl(path), [path]);
  const fbLoader = useMemo(
    () => (fallbackBlobHash ? () => acquireBlobUrl(fallbackBlobHash) : undefined),
    [fallbackBlobHash]
  );
  return (
    <InlineAuthResource
      source={loader}
      fallbackSource={fbLoader}
      fallbackNotice={locale === "zh" ? "原 VFS 已删 · 底片保底" : "VFS deleted · blob fallback"}
      label={name}
      filePath={path}
      subtitle={path}
    />
  );
}

function InlineBlobEmbed({ hash, alt }: { hash: string; alt: string }) {
  const { locale } = useI18n();
  const [saving, setSaving] = useState(false);
  const [savedPath, setSavedPath] = useState<string | null>(null);
  const label = alt || `blob_${hash.slice(0, 8)}`;
  const loader = useMemo(() => () => acquireBlobUrl(hash), [hash]);

  const onSave = async () => {
    setSaving(true);
    try {
      const dest = await saveBlobToVfs(hash, label);
      setSavedPath(dest);
      showToast(locale === "zh" ? `已保存到 VFS：${dest}` : `Saved to VFS: ${dest}`, "ok");
    } catch (e) {
      showToast(errorMessage(e), "danger");
    } finally {
      setSaving(false);
    }
  };

  return (
    <InlineAuthResource
      source={loader}
      label={label}
      subtitle={savedPath || `blob://${hash.slice(0, 12)}`}
      downloadPath={`/blobs/${encodeURIComponent(hash)}`}
      extraAction={
        <button
          type="button"
          class="btn-ghost btn-xs"
          disabled={saving || Boolean(savedPath)}
          onClick={onSave}
          title={locale === "zh" ? "将内嵌底片另存到分布式 VFS /files/" : "Save embedded blob to VFS /files/"}
        >
          <Icon n={savedPath ? "check" : "upload"} s={11} />{" "}
          {savedPath
            ? locale === "zh"
              ? "已存 VFS"
              : "In VFS"
            : saving
              ? "…"
              : locale === "zh"
                ? "存到 VFS"
                : "Save to VFS"}
        </button>
      }
    />
  );
}

function InlineNodeFsEmbed({ node, path, alt }: { node: string; path: string; alt: string }) {
  const { locale } = useI18n();
  const [saving, setSaving] = useState(false);
  const [savedPath, setSavedPath] = useState<string | null>(null);
  const name = alt || path.split("/").filter(Boolean).pop() || path;
  const loader = useMemo(() => () => acquireNodeFsUrl(node, path), [node, path]);

  const onSaveToVfs = async () => {
    setSaving(true);
    try {
      const entry = await importNodeFsToVfs(node, path);
      setSavedPath(entry.path);
      showToast(
        locale === "zh" ? `已保存到 VFS：${entry.path}` : `Saved to VFS: ${entry.path}`,
        "ok"
      );
    } catch (e) {
      showToast(errorMessage(e), "danger");
    } finally {
      setSaving(false);
    }
  };

  return (
    <InlineAuthResource
      source={loader}
      label={name}
      filePath={path}
      subtitle={`nodefs://${node}${path}`}
      hideExtraOnError
      isNodeFs
      extraAction={
        <button
          type="button"
          class="btn-ghost btn-xs"
          disabled={saving}
          onClick={onSaveToVfs}
          title={
            locale === "zh"
              ? "此预览仅缓存在浏览器，点击可导入到分布式 VFS 持久化同步"
              : "Live browser-only preview; click to save into distributed VFS"
          }
        >
          <Icon n={savedPath ? "check" : "upload"} s={11} />{" "}
          {savedPath
            ? locale === "zh"
              ? "已存 VFS"
              : "In VFS"
            : saving
              ? "…"
              : locale === "zh"
                ? "存到 VFS"
                : "Save to VFS"}
        </button>
      }
    />
  );
}

function InlineAttachmentEmbed({ id, alt }: { id: string; alt: string }) {
  const loader = useMemo(() => () => acquireMediaUrl(id), [id]);
  return (
    <InlineAuthResource
      source={loader}
      label={alt || id}
      downloadPath={`/attachments/${encodeURIComponent(id)}`}
    />
  );
}

function InlineBlockFileResource({
  blockId,
  contentHash,
  label,
  filePath,
  subtitle,
  extraAction,
}: {
  blockId: string;
  contentHash: string;
  label: string;
  filePath?: string;
  subtitle?: string;
  extraAction?: ComponentChildren;
}) {
  const loader = useMemo(() => () => acquireBlockFileUrl(blockId, contentHash), [blockId, contentHash]);
  return (
    <InlineAuthResource
      source={loader}
      label={label}
      filePath={filePath}
      subtitle={subtitle}
      downloadPath={`/blocks/${encodeURIComponent(blockId)}/file`}
      extraAction={extraAction}
    />
  );
}

function InlineBlockEmbed({ blockId, alt }: { blockId: string; alt: string }) {
  const { locale } = useI18n();
  const zh = locale === "zh";
  const actions = useContext(MarkdownActionsContext);
  const [detail, setDetail] = useState<BlockDetailResp | null>(null);
  const [frozenPtr, setFrozenPtr] = useState<PointerView | null>(null);
  const [err, setErr] = useState<string>("");
  const [expanded, setExpanded] = useState(false);
  const [savingVfs, setSavingVfs] = useState(false);
  const [savedVfsPath, setSavedVfsPath] = useState<string | null>(null);

  useEffect(() => {
    let alive = true;
    setErr("");
    setFrozenPtr(null);
    apiFetch<BlockDetailResp>(`/blocks/${encodeURIComponent(blockId)}`)
      .then((res) => {
        if (alive) setDetail(res);
      })
      .catch((e) => {
        if (!alive) return;
        // If live block was deleted, gracefully fall back to its frozen one-shot pointer snapshot!
        apiFetch<PointerView>(`/pointers/by-block/${encodeURIComponent(blockId)}`)
          .then((ptr) => {
            if (alive) setFrozenPtr(ptr);
          })
          .catch(() => {
            if (alive) setErr(errorMessage(e));
          });
      });
    return () => {
      alive = false;
    };
  }, [blockId]);

  if (frozenPtr) {
    const snapContent = Array.isArray((frozenPtr.snapshot_payload as Record<string, unknown> | undefined)?.content)
      ? ((frozenPtr.snapshot_payload as { content: Array<{ type?: string; text?: string }> }).content)
          .filter((p) => p.type === "text" && p.text)
          .map((p) => p.text || "")
          .join("\n\n")
          .replace(/^<block_pointer[^>]*>\s*/i, "")
          .replace(/\s*<\/block_pointer>$/i, "")
      : "";
    return (
      <div class="md-embed-block-card is-frozen-snap">
        <div class="md-embed-block-head">
          <span class="row gap-1 truncate">
            <Icon n="layers" s={13} />
            <strong class="truncate">{frozenPtr.target_title || alt || blockId}</strong>
            <span class="pill xs">{zh ? "已冻结快照" : "Frozen Snapshot"}</span>
          </span>
          {snapContent && (
            <button type="button" class="btn-ghost btn-xs" onClick={() => setExpanded((v) => !v)}>
              {expanded ? (zh ? "收起" : "Collapse") : (zh ? "展开快照" : "Expand")}
            </button>
          )}
        </div>
        {snapContent && (
          <div class={`md-embed-block-body ${expanded ? "expanded" : "clamped"}`}>
            <Markdown text={snapContent} />
          </div>
        )}
      </div>
    );
  }

  if (err) {
    return (
      <div class="md-embed-card md-embed-err">
        <Icon n="alert" s={14} />
        <div class="md-embed-meta">
          <div class="md-embed-title">{alt || blockId}</div>
          <div class="md-embed-sub mono">block://{blockId} · {err}</div>
        </div>
      </div>
    );
  }

  if (!detail) {
    return (
      <div class="md-embed-card">
        <Icon n="layers" s={14} />
        <div class="md-embed-meta">
          <div class="md-embed-title">{alt || blockId}</div>
          <div class="md-embed-sub mono">{locale === "zh" ? "加载块中…" : "Loading block…"}</div>
        </div>
      </div>
    );
  }

  const blk = detail.block;
  const title = blk.title || alt || blk.id;
  const kindLabel =
    blk.kind === "doc"
      ? "DOC"
      : blk.kind === "artifact"
        ? "ARTIFACT"
        : blk.kind === "file"
          ? "FILE"
          : blk.kind === "canvas"
            ? "CANVAS"
            : blk.kind.toUpperCase();

  const handleOpen = () => {
    if (blk.kind === "canvas") {
      actions.onOpenCanvas?.(blk.id);
    } else {
      actions.onOpenBlock?.(blk.id);
    }
  };

  const fileMime = typeof blk.props.mime_type === "string" ? blk.props.mime_type : "";
  const fileName = typeof blk.props.filename === "string" ? blk.props.filename : title;
  const fileBytes = typeof blk.props.byte_len === "number" ? blk.props.byte_len : null;
  const docMd = detail.markdown || (typeof blk.props.markdown === "string" ? blk.props.markdown : "");

  return (
    <div class={`md-embed-block-card kind-${blk.kind.split(":")[0]}`}>
      <div class="md-embed-block-head" onClick={handleOpen} style={{ cursor: "pointer" }}>
        <div class="row gap-2" style={{ minWidth: 0 }}>
          <span class="pill xs mono">{kindLabel}</span>
          <strong class="truncate">{title}</strong>
          {blk.open_comment_count > 0 && (
            <span class="pill pill-paused xs" title={locale === "zh" ? "未解决批注" : "Open comments"}>
              <Icon n="message" s={10} /> {blk.open_comment_count}
            </span>
          )}
        </div>
        <div class="row gap-1">
          {blk.kind === "doc" && docMd && (
            <button
              type="button"
              class="btn-ghost btn-xs"
              onClick={(e) => {
                e.stopPropagation();
                setExpanded((v) => !v);
              }}
            >
              {expanded ? (locale === "zh" ? "收起" : "Collapse") : (locale === "zh" ? "展开" : "Expand")}
            </button>
          )}
          <button
            type="button"
            class="btn-ghost btn-xs"
            onClick={(e) => {
              e.stopPropagation();
              handleOpen();
            }}
          >
            <Icon n={blk.kind === "canvas" ? "arrowRight" : "external"} s={11} />{" "}
            {blk.kind === "canvas"
              ? locale === "zh"
                ? "进入画布"
                : "Enter"
              : blk.kind === "artifact"
                ? locale === "zh"
                  ? "打开工作台"
                  : "Workbench"
                : locale === "zh"
                  ? "打开"
                  : "Open"}
          </button>
        </div>
      </div>

      {blk.kind === "doc" && docMd && (
        <div class={`md-embed-block-body ${expanded ? "expanded" : "clamped"}`}>
          <Markdown text={docMd} />
        </div>
      )}

      {blk.kind === "file" && (
        <div class="md-embed-block-body">
          <InlineBlockFileResource
            blockId={blk.id}
            contentHash={blk.content_hash}
            label={fileName}
            filePath={blk.vfs_path || fileName}
            subtitle={[
              fileMime || null,
              fileBytes !== null ? formatBytesCompact(fileBytes) : null,
              savedVfsPath || blk.vfs_path || null,
            ]
              .filter(Boolean)
              .join(" · ")}
            extraAction={
              !blk.vfs_path && !savedVfsPath && blk.blob_hash ? (
                <button
                  type="button"
                  class="btn-ghost btn-xs"
                  disabled={savingVfs}
                  onClick={async () => {
                    setSavingVfs(true);
                    try {
                      const dest = await saveBlockToVfs(blk.id, fileName);
                      setSavedVfsPath(dest);
                      showToast(zh ? `已保存到 VFS：${dest}` : `Saved to VFS: ${dest}`, "ok");
                    } catch (e) {
                      showToast(errorMessage(e), "danger");
                    } finally {
                      setSavingVfs(false);
                    }
                  }}
                >
                  <Icon n="upload" s={11} /> {savingVfs ? "…" : zh ? "存到 VFS" : "Save to VFS"}
                </button>
              ) : null
            }
          />
        </div>
      )}

      {blk.kind === "artifact" && (
        <div class="md-embed-block-sub mono muted">
          {typeof blk.props.artifact_type === "string" ? blk.props.artifact_type.toUpperCase() : "ARTIFACT"}
          {blk.vfs_path ? ` · ${blk.vfs_path}` : ""}
          {detail.files.length > 0 ? ` · ${detail.files.length} files` : ""}
          {detail.snapshots.length > 0 ? ` · ${detail.snapshots.length} snapshots` : ""}
        </div>
      )}
    </div>
  );
}

function renderEmbed(alt: string, rawUri: string, key: string, inline = false): ComponentChildren {
  const parsed = parseEmbedUri(rawUri);
  if (!parsed) return `![${alt}](${rawUri})`;
  if (parsed.kind === "block") {
    return <InlineBlockEmbed key={key} blockId={parsed.blockId} alt={alt} />;
  }
  if (parsed.kind === "vfs") {
    return (
      <InlineVfsEmbed
        key={key}
        path={parsed.path}
        alt={alt}
        fallbackBlobHash={parsed.fallbackBlobHash}
      />
    );
  }
  if (parsed.kind === "nodefs") {
    return <InlineNodeFsEmbed key={key} node={parsed.node} path={parsed.path} alt={alt} />;
  }
  if (parsed.kind === "blob") {
    return <InlineBlobEmbed key={key} hash={parsed.hash} alt={alt} />;
  }
  if (parsed.kind === "attachment") {
    return <InlineAttachmentEmbed key={key} id={parsed.id} alt={alt} />;
  }
  return (
    <img
      key={key}
      src={parsed.url}
      alt={alt}
      class={inline ? "md-inline-img" : "md-embed-img"}
      loading="lazy"
    />
  );
}

function isSpace(ch: string): boolean {
  return ch === " " || (ch >= "\t" && ch <= "\r") || (ch > "\x7f" && /\s/.test(ch));
}

function buildCloseParenMap(text: string): Map<number, number> {
  const map = new Map<number, number>();
  const stack: number[] = [];
  for (let i = 0; i < text.length; i += 1) {
    const ch = text[i];
    if (ch === "(") {
      stack.push(i);
    } else if (ch === ")") {
      const open = stack.pop();
      if (open !== undefined && i > open + 1) map.set(open, i);
    } else if (isSpace(ch)) {
      stack.length = 0;
    }
  }
  return map;
}

function BlockRefLink({ blockId, label }: { blockId: string; label: string }) {
  const actions = useContext(MarkdownActionsContext);
  return (
    <button
      type="button"
      class="md-block-chip"
      onClick={() => actions.onOpenBlock?.(blockId)}
      title={`block://${blockId}`}
    >
      <Icon n="layers" s={11} />
      <span>{label || blockId}</span>
    </button>
  );
}

function VfsOrNodeFsChip({
  uri,
  label,
  kind,
}: {
  uri: string;
  label: string;
  kind: "vfs" | "nodefs";
}) {
  const { locale } = useI18n();
  const onClick = () => {
    const parsed = parseEmbedUri(uri);
    if (!parsed) return;
    if (parsed.kind === "vfs") {
      const encoded = parsed.path
        .split("/")
        .filter(Boolean)
        .map(encodeURIComponent)
        .join("/");
      const fname = parsed.path.split("/").filter(Boolean).pop() || label || "file";
      void downloadAuthPath(`/vfs/raw/${encoded}`, fname).catch((e) =>
        showToast(describeResourceError(e, locale, false), "danger")
      );
    } else if (parsed.kind === "nodefs") {
      const q = new URLSearchParams({ path: parsed.path }).toString();
      const fname = parsed.path.split("/").filter(Boolean).pop() || label || "file";
      void downloadAuthPath(`/nodes/${encodeURIComponent(parsed.node)}/fs/raw?${q}`, fname).catch(
        (e) => showToast(describeResourceError(e, locale, true), "danger")
      );
    }
  };
  return (
    <button type="button" class="md-block-chip" onClick={onClick} title={uri}>
      <Icon n={kind === "vfs" ? "folder" : "hardDrive"} s={11} />
      <span>{label || uri}</span>
    </button>
  );
}

function renderInline(text: string, keyPrefix: string): ComponentChildren[] {
  const nodes: ComponentChildren[] = [];
  const pattern =
    /(`[^`\n]+`)|(\*\*[^*\n]+?\*\*)|(__[^_\n]+?__)|(~~[^~\n]+?~~)|(\*[^*\n]+?\*)|((?<![A-Za-z0-9_])_[^\s_](?:[^_\n]*[^\s_])?_(?![A-Za-z0-9_]))|(!\[[^\[\]\n]*\]\()|(\[[^\[\]\n]+\]\()/g;
  let last = 0;
  let idx = 0;
  let closeParens: Map<number, number> | null = null;
  let m: RegExpExecArray | null;
  while ((m = pattern.exec(text)) !== null) {
    if (m.index > last) nodes.push(text.slice(last, m.index));
    const tok = m[0];
    const k = `${keyPrefix}-${idx++}`;
    if (m[1]) {
      nodes.push(<code key={k} class="md-inline-code">{tok.slice(1, -1)}</code>);
    } else if (m[2] || m[3]) {
      nodes.push(<strong key={k}>{renderInline(tok.slice(2, -2), k)}</strong>);
    } else if (m[4]) {
      nodes.push(<del key={k}>{renderInline(tok.slice(2, -2), k)}</del>);
    } else if (m[5] || m[6]) {
      nodes.push(<em key={k}>{renderInline(tok.slice(1, -1), k)}</em>);
    } else if (m[7]) {
      // Embed: ![alt](uri)
      const alt = tok.slice(2, -2);
      closeParens ??= buildCloseParenMap(text);
      const end = closeParens.get(pattern.lastIndex - 1) ?? -1;
      if (end === -1) {
        nodes.push("![", alt, "](");
      } else {
        const uri = text.slice(pattern.lastIndex, end);
        pattern.lastIndex = end + 1;
        nodes.push(renderEmbed(alt, uri, k, true));
      }
    } else if (m[8]) {
      const label = tok.slice(1, -2);
      closeParens ??= buildCloseParenMap(text);
      const end = closeParens.get(pattern.lastIndex - 1) ?? -1;
      if (end === -1) {
        nodes.push("[", ...renderInline(label, k), "](");
      } else {
        const rawHref = text.slice(pattern.lastIndex, end).trim();
        pattern.lastIndex = end + 1;
        if (rawHref.startsWith("block://")) {
          const bid = rawHref.slice("block://".length).split(/[?#]/)[0].trim();
          nodes.push(<BlockRefLink key={k} blockId={bid} label={label} />);
        } else if (rawHref.startsWith("vfs://")) {
          nodes.push(<VfsOrNodeFsChip key={k} uri={rawHref} label={label} kind="vfs" />);
        } else if (rawHref.startsWith("nodefs://")) {
          nodes.push(<VfsOrNodeFsChip key={k} uri={rawHref} label={label} kind="nodefs" />);
        } else {
          const href = safeUrl(rawHref);
          if (href) {
            nodes.push(
              <a key={k} href={href} target="_blank" rel="noopener noreferrer">
                {renderInline(label, k)}
              </a>
            );
          } else {
            nodes.push(text.slice(m.index, end + 1));
          }
        }
      }
    }
    last = pattern.lastIndex;
  }
  if (last < text.length) nodes.push(text.slice(last));
  return nodes;
}

function CodeBlock({ lang, code }: { lang: string; code: string }) {
  const { t } = useI18n();
  const [copied, setCopied] = useState(false);
  const [wrap, setWrap] = useState(false);
  const timerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  useEffect(() => {
    return () => {
      if (timerRef.current !== null) clearTimeout(timerRef.current);
    };
  }, []);

  const copy = async () => {
    if (await copyText(code)) {
      if (timerRef.current !== null) clearTimeout(timerRef.current);
      setCopied(true);
      timerRef.current = setTimeout(() => {
        setCopied(false);
        timerRef.current = null;
      }, 1400);
    }
  };

  return (
    <div class="md-code-wrap">
      <div class="md-code-head">
        <span class="md-code-lang mono">{lang || t("Code")}</span>
        <div class="row gap-1">
          <button
            type="button"
            class={`copy-btn ${wrap ? "active" : ""}`}
            title={t("Toggle line wrap")}
            aria-label={t("Toggle line wrap")}
            aria-pressed={wrap}
            onClick={() => setWrap((w) => !w)}
          >
            <Icon n="wrap" s={13} />
          </button>
          <button
            type="button"
            class={`copy-btn ${copied ? "active" : ""}`}
            title={copied ? t("Copied") : t("Copy")}
            aria-label={copied ? t("Copied") : t("Copy")}
            onClick={copy}
          >
            <Icon n={copied ? "check" : "copy"} s={13} />
          </button>
        </div>
      </div>
      <pre class={`md-pre ${wrap ? "wrap" : ""}`}>
        <code><HighlightedCode code={code} lang={lang} /></code>
      </pre>
    </div>
  );
}

function parseMarkdownBlocks(text: string, keyPrefix = "b"): ComponentChildren[] {
  const lines = String(text).replace(/\r\n?/g, "\n").split("\n");
  const blocks: ComponentChildren[] = [];
  let i = 0;

  while (i < lines.length) {
    const start = i;
    const key = `${keyPrefix}${start}`;
    const line = lines[i];
    if (!line.trim()) {
      i += 1;
      continue;
    }

    const fence = line.match(FENCE_OPEN_RE);
    if (fence) {
      const lang = fence[1].trim().split(/\s+/)[0] || "";
      const buf: string[] = [];
      i += 1;
      while (i < lines.length && !lines[i].match(/^```\s*$/)) {
        buf.push(lines[i]);
        i += 1;
      }
      if (i < lines.length) i += 1;
      blocks.push(<CodeBlock key={key} lang={lang} code={buf.join("\n")} />);
      continue;
    }

    const standaloneEmbed = line.match(STANDALONE_EMBED_RE);
    if (standaloneEmbed) {
      blocks.push(
        <div key={key} class="md-embed-slot">
          {renderEmbed(standaloneEmbed[1], standaloneEmbed[2], `emb-${key}`, false)}
        </div>
      );
      i += 1;
      continue;
    }

    const heading = line.match(HEADING_RE);
    if (heading) {
      const Tag = `h${heading[1].length}` as HeadingTag;
      blocks.push(<Tag key={key}>{renderInline(heading[2] || "", `h${key}`)}</Tag>);
      i += 1;
      continue;
    }

    if (HR_RE.test(line)) {
      blocks.push(<hr key={key} />);
      i += 1;
      continue;
    }

    if (line.startsWith(">")) {
      const q: string[] = [];
      while (i < lines.length && lines[i].startsWith(">")) {
        q.push(lines[i].replace(/^>\s?/, ""));
        i += 1;
      }
      const CALLOUT_PREFIXES = ["💡", "📌", "⚠️", "ℹ️", "✅", "🔥", "📝"];
      const firstLine = q[0] || "";
      const matchedCallout = CALLOUT_PREFIXES.find((ic) => firstLine.startsWith(`${ic} `));
      if (matchedCallout) {
        const restLines = [firstLine.slice(matchedCallout.length + 1), ...q.slice(1)];
        blocks.push(
          <div key={key} class="md-callout">
            <span class="md-callout-icon" aria-hidden="true">
              {matchedCallout}
            </span>
            <div class="md-callout-body">
              <Markdown text={restLines.join("\n")} />
            </div>
          </div>
        );
      } else {
        blocks.push(
          <blockquote key={key}>
            <Markdown text={q.join("\n")} />
          </blockquote>
        );
      }
      continue;
    }

    if (isTableStart(line, lines[i + 1])) {
      const parseRow = (r: string): string[] =>
        r
          .trim()
          .replace(/^\|/, "")
          .replace(/\|$/, "")
          .split("|")
          .map((c) => c.trim());
      const head = parseRow(line);
      i += 2;
      const rows: string[][] = [];
      while (i < lines.length && lines[i].includes("|") && lines[i].trim()) {
        rows.push(parseRow(lines[i]));
        i += 1;
      }
      blocks.push(
        <div key={key} class="md-table-wrap">
          <table>
            <thead>
              <tr>
                {head.map((c, j) => (
                  <th key={j}>{renderInline(c, `th${key}-${j}`)}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {rows.map((r, ri) => (
                <tr key={ri}>
                  {head.map((_, ci) => (
                    <td key={ci}>{renderInline(r[ci] || "", `td${key}-${ri}-${ci}`)}</td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      );
      continue;
    }

    const ulMatch = line.match(UL_RE);
    const olMatch = line.match(OL_RE);
    if (ulMatch || olMatch) {
      const ordered = Boolean(olMatch);
      const Tag = ordered ? "ol" : "ul";
      const items: string[] = [];
      while (i < lines.length) {
        const m = ordered ? lines[i].match(OL_RE) : lines[i].match(UL_RE);
        if (!m) break;
        items.push(m[1]);
        i += 1;
      }
      const hasTask = !ordered && items.some((it) => TASK_RE.test(it));
      blocks.push(
        <Tag key={key} class={hasTask ? "md-task-list" : undefined}>
          {items.map((item, j) => {
            const tm = !ordered ? item.match(TASK_RE) : null;
            if (tm) {
              const checked = tm[1].toLowerCase() === "x";
              return (
                <li key={j} class="md-task-item">
                  <span class={`md-checkbox ${checked ? "checked" : ""}`} aria-hidden="true">
                    {checked && <Icon n="check" s={11} />}
                  </span>
                  <span>{renderInline(tm[2], `li${key}-${j}`)}</span>
                </li>
              );
            }
            return <li key={j}>{renderInline(item, `li${key}-${j}`)}</li>;
          })}
        </Tag>
      );
      continue;
    }

    const para: string[] = [];
    do {
      para.push(lines[i]);
      i += 1;
    } while (i < lines.length && !isBlockStart(lines[i], lines[i + 1]));

    blocks.push(
      <p key={key}>
        {para.map((p, pi) => (
          <span key={pi}>
            {pi > 0 && <br />}
            {renderInline(p, `p${key}-${pi}`)}
          </span>
        ))}
      </p>
    );
  }

  return blocks;
}

function splitStableMarkdown(text: string): [string, string] {
  let inFence = false;
  let lastSplit = 0;
  let pos = 0;
  while (pos < text.length) {
    const nl = text.indexOf("\n", pos);
    const end = nl === -1 ? text.length : nl;
    const rawLine = end > pos && text.charCodeAt(end - 1) === 13 ? text.slice(pos, end - 1) : text.slice(pos, end);
    if (!inFence) {
      if (FENCE_OPEN_RE.test(rawLine)) inFence = true;
      else if (!rawLine.trim()) lastSplit = nl === -1 ? text.length : nl + 1;
    } else if (/^```\s*$/.test(rawLine)) {
      inFence = false;
    }
    if (nl === -1) break;
    pos = nl + 1;
  }
  return lastSplit > 0 ? [text.slice(0, lastSplit), text.slice(lastSplit)] : ["", text];
}

export function Markdown({ text, streaming = false }: { text: string; streaming?: boolean }) {
  const [stable, tail] = useMemo(
    () => (streaming && text ? splitStableMarkdown(text) : ["", text]),
    [text, streaming]
  );
  const stableBlocks = useMemo(() => (stable ? parseMarkdownBlocks(stable, "s") : null), [stable]);
  const tailBlocks = useMemo(() => (tail ? parseMarkdownBlocks(tail, "t") : null), [tail]);
  if (!stableBlocks && !tailBlocks) return null;
  return (
    <div class="md">
      {stableBlocks}
      {tailBlocks}
    </div>
  );
}
