import { createContext, type ComponentChildren } from "preact";
import { useContext, useEffect, useMemo, useRef, useState } from "preact/hooks";
import { copyText } from "../shared/clipboard.ts";
import { errorMessage } from "../shared/errors.ts";
import { importNodeFsToVfs } from "../api/vfs.ts";
import { acquireMarkdownResource, downloadMarkdownResource, parseMarkdownResource } from "./markdownResource.ts";
import { SafePdfPreview } from "./SafePdfPreview.tsx";
import { showToast } from "../app/appStore.ts";
import { HighlightedCode } from "./highlight.tsx";
import { useI18n } from "../shared/i18n.ts";
import { Icon } from "../ui/Icons.tsx";
import { isTabularFile, parseCsv, tabularFormatMeta } from "../vfs/vfsUtils.ts";

export interface MarkdownActions {
  onOpenEntry?: (entryId: string) => void;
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

type Resource = NonNullable<ReturnType<typeof parseMarkdownResource>>;
const EmbedDepth = createContext(0);
const TEXT_PREVIEW_BYTES = 64 * 1024;

function previewKind(name: string, mime: string) {
  if (mime === "application/pdf") return "pdf";
  if (mime === "text/html" || mime === "text/xml" || mime === "application/xml" || mime.endsWith("+xml")) return "source";
  if (mime.startsWith("image/")) return "image";
  if (mime.startsWith("video/")) return "video";
  if (mime.startsWith("audio/")) return "audio";
  if (isTabularFile(name, mime)) return "table";
  if (mime === "text/markdown" || (mime.startsWith("text/") && /\.md(?:own|arkdown)?$/i.test(name))) return "markdown";
  if (mime.startsWith("text/") || mime === "application/json" || mime.endsWith("+json")) return "source";
  return "file";
}

function CsvMiniTable({ text, delimiter }: { text: string; delimiter: "," | "\t" }) {
  const { locale } = useI18n();
  const { headers, rows, truncated } = useMemo(() => parseCsv(text, delimiter, 12), [text, delimiter]);
  return <div class="md-table-wrap md-csv-mini"><table>
    <thead><tr>{headers.map((h, i) => <th key={i}>{h}</th>)}</tr></thead>
    <tbody>{rows.map((row, i) => <tr key={i}>{headers.map((_, j) => <td key={j}>{row[j] ?? ""}</td>)}</tr>)}</tbody>
  </table>{truncated && <small>{locale === "zh" ? "仅显示部分表格" : "Showing part of the table"}</small>}</div>;
}

function resourceName(resource: Resource, label: string) {
  const name = "path" in resource ? resource.path.split("/").filter(Boolean).pop() : resource.id;
  return label || name || "file";
}

function ResourceLink({ resource, uri, label }: { resource: Resource; uri: string; label: string }) {
  const actions = useContext(MarkdownActionsContext);
  function open() {
    if (resource.kind === "entry" && !resource.raw && !resource.revision && actions.onOpenEntry) {
      actions.onOpenEntry(resource.id);
    } else {
      void downloadMarkdownResource(resource, resourceName(resource, label)).catch(err => showToast(errorMessage(err), "danger"));
    }
  }
  return <button type="button" class="md-block-chip" title={uri} onClick={open}>
    <Icon n={resource.kind === "nodefs" ? "hardDrive" : resource.kind === "entry" ? "layers" : "fileText"} s={11} />
    <span>{label || uri}</span>
  </button>;
}

interface LoadedResource { url: string; mime: string; text?: string; truncated?: boolean }

function ResourceEmbed({ uri, resource, alt }: { uri: string; resource: Resource; alt: string }) {
  const { locale, t } = useI18n();
  const actions = useContext(MarkdownActionsContext);
  const depth = useContext(EmbedDepth);
  const name = resourceName(resource, alt);
  const filename = "path" in resource ? resource.path : name;
  const [loaded, setLoaded] = useState<LoadedResource | null>(null);
  const [err, setErr] = useState("");
  const [saving, setSaving] = useState(false);
  const [saved, setSaved] = useState("");

  useEffect(() => {
    const controller = new AbortController();
    let release: (() => void) | undefined;
    void (async () => {
      const media = await acquireMarkdownResource(resource);
      if (controller.signal.aborted) { media.release(); return; }
      release = media.release;
      const mime = media.mimeType.toLowerCase().trim();
      const result: LoadedResource = { url: media.url, mime };
      const kind = previewKind(filename, mime);
      if (kind === "table" || kind === "source" || kind === "markdown") {
        const response = await fetch(media.url, { signal: controller.signal });
        const blob = await response.blob();
        result.text = await blob.slice(0, TEXT_PREVIEW_BYTES).text();
        result.truncated = blob.size > TEXT_PREVIEW_BYTES;
      }
      if (!controller.signal.aborted) setLoaded(result);
    })().catch(e => { if (!controller.signal.aborted) setErr(errorMessage(e)); });
    return () => { controller.abort(); release?.(); };
  }, [uri, filename]);

  async function saveNodeFile() {
    if (resource.kind !== "nodefs" || saving || saved) return;
    setSaving(true);
    try { setSaved((await importNodeFsToVfs(resource.node, resource.path)).path); }
    catch (e) { showToast(errorMessage(e), "danger"); }
    finally { setSaving(false); }
  }

  const kind = loaded && previewKind(filename, loaded.mime);
  return <div class="md-embed-block-card">
    <div class="md-embed-block-head">
      <span class="truncate" title={uri}>{name}</span>
      <span class="row gap-1">
        {resource.kind === "entry" && !resource.raw && !resource.revision && actions.onOpenEntry &&
          <button type="button" class="btn-ghost btn-xs" onClick={() => actions.onOpenEntry?.(resource.id)}>{t("Open")}</button>}
        {resource.kind === "nodefs" && loaded && <button type="button" class="btn-ghost btn-xs" disabled={saving || !!saved} title={saved} onClick={() => void saveNodeFile()}>
          {saved || (locale === "zh" ? "存到 VFS" : "Save to VFS")}
        </button>}
        <button type="button" class="btn-icon btn-xs" title={t("Download")} aria-label={t("Download")} onClick={() => {
          void downloadMarkdownResource(resource, name).catch(e => showToast(errorMessage(e), "danger"));
        }}><Icon n="download" s={13} /></button>
      </span>
    </div>
    {err ? <div class="err-inline small" role="status">{err}</div> : !loaded ? <div class="md-embed-loading">{t("Loading preview…")}</div> : <>
      {kind === "image" && <img src={loaded.url} alt={name} class="md-embed-img" loading="lazy" onClick={() => actions.onLightbox?.(loaded.url, name)} />}
      {kind === "video" && <video class="md-embed-video" controls playsInline preload="metadata" src={loaded.url} />}
      {kind === "audio" && <audio class="md-embed-audio" controls preload="metadata" src={loaded.url} />}
      {kind === "pdf" && <SafePdfPreview url={loaded.url} mimeType={loaded.mime} title={name} className="md-embed-pdf" />}
      {kind === "table" && <CsvMiniTable text={loaded.text || ""} delimiter={tabularFormatMeta(filename, loaded.mime).delimiter} />}
      {kind === "markdown" && depth < 2 && <EmbedDepth.Provider value={depth + 1}><Markdown text={loaded.text || ""} /></EmbedDepth.Provider>}
      {(kind === "source" || (kind === "markdown" && depth >= 2)) && <pre class="md-pre">{loaded.text}</pre>}
      {kind === "file" && <div class="md-embed-sub mono">{loaded.mime}</div>}
      {loaded.truncated && <small>{locale === "zh" ? "仅显示文件开头" : "Showing the beginning of the file"}</small>}
    </>}
  </div>;
}

function renderEmbed(alt: string, uri: string, key: string, inline = false): ComponentChildren {
  const resource = parseMarkdownResource(uri);
  if (resource) return <ResourceEmbed key={key + uri} uri={uri} resource={resource} alt={alt} />;
  const url = safeUrl(uri);
  if (url && /^https?:\/\//i.test(url)) return <img key={key} src={url} alt={alt} class={inline ? "md-inline-img" : "md-embed-img"} loading="lazy" referrerPolicy="no-referrer" />;
  return "![" + alt + "](" + uri + ")";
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
        const resource = parseMarkdownResource(rawHref);
        if (resource) {
          nodes.push(<ResourceLink key={k} resource={resource} uri={rawHref} label={label} />);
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
