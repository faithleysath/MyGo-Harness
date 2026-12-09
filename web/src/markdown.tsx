import { createContext, type ComponentChildren } from "preact";
import { useContext, useEffect, useMemo, useRef, useState } from "preact/hooks";
import {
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
} from "./api.ts";
import { showToast } from "./appStore.ts";
import { HighlightedCode } from "./highlight.tsx";
import { useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type { BlockDetailResp } from "./types.ts";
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
  | { kind: "vfs"; path: string }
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
    let p = uri.slice("vfs://".length).split(/[?#]/)[0].trim();
    if (!p.startsWith("/")) p = `/${p}`;
    return { kind: "vfs", path: p };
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

function inferKindFromNameOrMime(name: string, mime?: string): "image" | "video" | "audio" | "csv" | "file" {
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

function InlineAuthResource({
  source,
  label,
  subtitle,
  downloadPath,
  extraAction,
}: {
  source: () => Promise<{ url: string; mimeType: string; release: () => void }>;
  label: string;
  subtitle?: string;
  downloadPath?: string;
  extraAction?: ComponentChildren;
}) {
  const { locale } = useI18n();
  const actions = useContext(MarkdownActionsContext);
  const [url, setUrl] = useState<string | null>(null);
  const [mime, setMime] = useState<string>("");
  const [csvText, setCsvText] = useState<string | null>(null);
  const [err, setErr] = useState<string>("");

  useEffect(() => {
    let alive = true;
    let releaseFn: (() => void) | null = null;
    setErr("");
    setCsvText(null);
    source()
      .then((res) => {
        if (!alive) {
          res.release();
          return;
        }
        releaseFn = res.release;
        setUrl(res.url);
        setMime(res.mimeType);
        if (inferKindFromNameOrMime(label, res.mimeType) === "csv") {
          void fetch(res.url)
            .then((r) => r.text())
            .then((txt) => alive && setCsvText(txt))
            .catch(() => {});
        }
      })
      .catch((e) => {
        if (alive) setErr(errorMessage(e));
      });
    return () => {
      alive = false;
      releaseFn?.();
    };
  }, [source, label]);

  const kind = inferKindFromNameOrMime(label, mime);
  const onDownload = () => {
    if (downloadPath) {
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
        {extraAction}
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
          {subtitle && <span class="mono muted truncate">{subtitle}</span>}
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
          {subtitle && <span class="mono muted truncate">{subtitle}</span>}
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
          {subtitle && <div class="md-embed-sub mono">{subtitle}</div>}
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

  if (kind === "csv" && csvText !== null) {
    const fmt = tabularFormatMeta(label, mime);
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
          {subtitle ? ` · ${subtitle}` : ""}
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

function InlineVfsEmbed({ path, alt }: { path: string; alt: string }) {
  const name = alt || path.split("/").filter(Boolean).pop() || path;
  const loader = useMemo(() => () => acquireVfsUrl(path), [path]);
  return <InlineAuthResource source={loader} label={name} subtitle={path} />;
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
      subtitle={`nodefs://${node}${path}`}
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

function InlineBlockEmbed({ blockId, alt }: { blockId: string; alt: string }) {
  const { locale } = useI18n();
  const actions = useContext(MarkdownActionsContext);
  const [detail, setDetail] = useState<BlockDetailResp | null>(null);
  const [err, setErr] = useState<string>("");
  const [expanded, setExpanded] = useState(false);

  useEffect(() => {
    let alive = true;
    apiFetch<BlockDetailResp>(`/blocks/${encodeURIComponent(blockId)}`)
      .then((res) => {
        if (alive) setDetail(res);
      })
      .catch((e) => {
        if (alive) setErr(errorMessage(e));
      });
    return () => {
      alive = false;
    };
  }, [blockId]);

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
          <InlineAuthResource
            source={() => acquireBlockFileUrl(blk.id, blk.content_hash)}
            label={fileName}
            subtitle={[
              fileMime || null,
              fileBytes !== null ? formatBytesCompact(fileBytes) : null,
              blk.vfs_path || null,
            ]
              .filter(Boolean)
              .join(" · ")}
            downloadPath={`/blocks/${encodeURIComponent(blk.id)}/file`}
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
    return <InlineVfsEmbed key={key} path={parsed.path} alt={alt} />;
  }
  if (parsed.kind === "nodefs") {
    return <InlineNodeFsEmbed key={key} node={parsed.node} path={parsed.path} alt={alt} />;
  }
  if (parsed.kind === "blob") {
    return (
      <InlineAuthResource
        key={key}
        source={() => acquireBlobUrl(parsed.hash)}
        label={alt || `blob_${parsed.hash.slice(0, 8)}`}
        subtitle={`blob://${parsed.hash.slice(0, 12)}`}
        downloadPath={`/blobs/${encodeURIComponent(parsed.hash)}`}
      />
    );
  }
  if (parsed.kind === "attachment") {
    return (
      <InlineAuthResource
        key={key}
        source={() => acquireMediaUrl(parsed.id)}
        label={alt || parsed.id}
        downloadPath={`/attachments/${encodeURIComponent(parsed.id)}`}
      />
    );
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
