import { useEffect, useMemo, useState } from "preact/hooks";
import { errorMessage } from "../shared/errors.ts";
import { useI18n } from "../shared/i18n.ts";
import * as vfsApi from "../api/vfs.ts";

export interface ArtifactPreviewProps {
  vfsDir: string;
  artifactType: "html" | "slides";
  entryFile?: string;
  revKey?: string | number;
}

interface SlideItem {
  title?: string;
  subtitle?: string;
  eyebrow?: string;
  bullets?: string[];
  body?: string;
  code?: string;
}

interface SlideDeck {
  title?: string;
  slides: SlideItem[];
}

function normalizeRel(p: string): string {
  return p.replace(/^\.?\//, "").replace(/\/+/g, "/");
}

function bundleHtmlDocument(
  files: Record<string, string>,
  entryFile: string
): string {
  const normFiles: Record<string, string> = Object.create(null);
  for (const [k, v] of Object.entries(files)) {
    normFiles[normalizeRel(k)] = v;
  }
  const entryKey = normalizeRel(entryFile || "index.html");
  let html =
    normFiles[entryKey] ??
    normFiles["index.html"] ??
    Object.entries(normFiles).find(([k]) => k.endsWith(".html"))?.[1] ??
    "";

  if (!html) {
    return "<!doctype html><html><body style='font-family:system-ui;padding:24px;color:#64748b'>Empty HTML artifact</body></html>";
  }

  // Inline local relative <link rel="stylesheet" href="...">
  function inlineStyle(match: string, href: string) {
    if (/^(https?:|data:|\/\/)/i.test(href)) return match;
    const rel = normalizeRel(href.split("?")[0]);
    return rel in normFiles ? `<style data-vfs="${rel}">\n${normFiles[rel]}\n</style>` : match;
  }
  html = html.replace(
    /<link\b[^>]*rel=["']stylesheet["'][^>]*href=["']([^"']+)["'][^>]*\/?>/gi,
    inlineStyle
  );
  html = html.replace(
    /<link\b[^>]*href=["']([^"']+)["'][^>]*rel=["']stylesheet["'][^>]*\/?>/gi,
    inlineStyle
  );

  // Inline local relative SVG images in <img src="*.svg">
  html = html.replace(
    /(<img\b[^>]*\bsrc=["'])([^"']+)(["'])/gi,
    (match, pre: string, src: string, post: string) => {
      if (/^(https?:|data:|blob:|\/\/)/i.test(src)) return match;
      const rel = normalizeRel(src.split("?")[0]);
      if (rel in normFiles && rel.endsWith(".svg")) {
        return `${pre}data:image/svg+xml;charset=utf-8,${encodeURIComponent(normFiles[rel])}${post}`;
      }
      return match;
    }
  );

  if (!/<html[\s>]/i.test(html)) {
    html = `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"></head><body>${html}</body></html>`;
  }

  return html;
}

function parseSlideDeck(files: Record<string, string>, entryFile?: string): SlideDeck {
  const norm: Record<string, string> = Object.create(null);
  for (const [k, v] of Object.entries(files)) norm[normalizeRel(k)] = v;

  const jsonKey =
    (entryFile && entryFile.endsWith(".json") && normalizeRel(entryFile) in norm ? normalizeRel(entryFile) : null) ||
    ("deck.json" in norm ? "deck.json" : Object.keys(norm).find((k) => k.endsWith(".json")) || null);
  if (jsonKey) {
    try {
      const parsed = JSON.parse(norm[jsonKey]);
      if (Array.isArray(parsed)) {
        return { slides: parsed as SlideItem[] };
      }
      if (parsed && Array.isArray(parsed.slides)) {
        return { title: parsed.title, slides: parsed.slides as SlideItem[] };
      }
    } catch {}
  }

  const mdKey =
    (entryFile && normalizeRel(entryFile) in norm ? normalizeRel(entryFile) : null) ||
    Object.keys(norm).find((k) => k.endsWith(".md")) ||
    Object.keys(norm)[0];
  const rawMd = mdKey ? norm[mdKey] : "";
  if (!rawMd.trim()) return { slides: [] };
  const chunks = rawMd.split(/\n---+\n/g).map((s) => s.trim()).filter(Boolean);
  const slides: SlideItem[] = chunks.map((chunk) => {
    const lines = chunk.split("\n");
    let title = "";
    let subtitle = "";
    const bullets: string[] = [];
    const bodyLines: string[] = [];
    for (const ln of lines) {
      const tr = ln.trim();
      if (!title && tr.startsWith("# ")) title = tr.slice(2).trim();
      else if (!subtitle && tr.startsWith("## ")) subtitle = tr.slice(3).trim();
      else if (/^[-*+]\s+/.test(tr)) bullets.push(tr.replace(/^[-*+]\s+/, ""));
      else if (tr) bodyLines.push(tr);
    }
    return { title, subtitle, bullets, body: bodyLines.join("\n") };
  });
  return { slides };
}

export function ArtifactPreview({
  vfsDir,
  artifactType,
  entryFile,
  revKey,
}: ArtifactPreviewProps) {
  const { t, locale } = useI18n();
  const [showSource, setShowSource] = useState(false);
  const [selectedFile, setSelectedFile] = useState("");
  const [loadedFiles, setLoadedFiles] = useState<Record<string, string> | null>(null);
  const [loading, setLoading] = useState(false);
  const [loadError, setLoadError] = useState("");
  const [slideIdx, setSlideIdx] = useState(0);

  useEffect(() => {
    setLoadError("");
    setLoadedFiles(null);
    if (!vfsDir) {
      setLoadedFiles({});
      setLoading(false);
      return;
    }
    const ctrl = new AbortController();
    setLoading(true);
    (async () => {
      try {
        const listRes = await vfsApi.listVfsEntries({ path: vfsDir, recursive: true }, { signal: ctrl.signal });
        const prefix = `${vfsDir.replace(/\/+$/, "")}/`;
        const fileEntries = (listRes.entries || [])
          .filter((e) => e.entry_type === "file" && e.revision_id && /\.(?:html?|css|js|mjs|svg|md|markdown|json|txt)$/i.test(e.name))
          .sort((a, b) => Number(b.path === prefix + entryFile) - Number(a.path === prefix + entryFile))
          .slice(0, 32);
        const out: Record<string, string> = Object.create(null);
        await Promise.all(
          fileEntries.map(async (e) => {
            const r = await vfsApi.previewVfsFile(e.path, 262144, { signal: ctrl.signal });
            if (r.entry.entry_id !== e.entry_id || r.entry.revision_id !== e.revision_id) throw new Error("Artifact revision changed");
            if (r.truncated) throw new Error(`File exceeds the preview limit: ${e.name}`);
            if (!r.is_binary && typeof r.content === "string") {
              out[e.path.slice(prefix.length)] = r.content;
            }
          })
        );
        if (!ctrl.signal.aborted) {
          setLoadedFiles(out);
          setLoading(false);
        }
      } catch (e) {
        if (!ctrl.signal.aborted) {
          setLoadError(errorMessage(e));
          setLoadedFiles({});
          setLoading(false);
        }
      }
    })();
    return () => ctrl.abort();
  }, [vfsDir, revKey, entryFile]);

  const effectiveFiles = loadedFiles ?? {};
  const kind = artifactType;
  const isIframeKind = kind === "html";

  const srcDoc = useMemo(() => {
    if (!isIframeKind) return "";
    return bundleHtmlDocument(effectiveFiles, entryFile || "index.html");
  }, [isIframeKind, effectiveFiles, entryFile]);

  // Slides deck parsing
  const deck = useMemo(
    () => (kind === "slides" ? parseSlideDeck(effectiveFiles, entryFile) : { slides: [] }),
    [kind, effectiveFiles, entryFile]
  );
  const clampedSlide = Math.max(0, Math.min(slideIdx, Math.max(0, deck.slides.length - 1)));

  if (loadError) return <div class="err-inline small" role="status">{loadError}</div>;
  if (loading && Object.keys(effectiveFiles).length === 0) {
    return <div class="art-preview-empty muted small">{t("Loading preview…")}</div>;
  }

  if (isIframeKind) {
    const names = Object.keys(effectiveFiles);
    const fallback = /\.html?$/i;
    const entry = names.find(name => name === entryFile) || names.find(name => fallback.test(name));
    const sourceFile = names.includes(selectedFile) ? selectedFile : entry || names[0];
    const source = showSource || !entry || !fallback.test(entry);
    return <div style={{ display: "flex", flexDirection: "column", flex: 1, minHeight: 0 }}>
      {names.length > 0 && <div class="row gap-1">
        {entry && fallback.test(entry) && <button type="button" class="btn-ghost btn-xs" aria-pressed={source}
          onClick={() => setShowSource(value => !value)}>{source ? t("Preview") : locale === "zh" ? "查看源码" : "View source"}</button>}
        {source && names.length > 1 && <select class="mono xs" value={sourceFile} aria-label={locale === "zh" ? "源文件" : "Source file"}
          onChange={e => setSelectedFile(e.currentTarget.value)}>{names.map(name => <option key={name} value={name}>{name}</option>)}</select>}
      </div>}
      {source ? <pre class="md-pre" style={{ overflow: "auto" }}>{sourceFile ? effectiveFiles[sourceFile] : t("(empty)")}</pre> :
        <div class="art-iframe-stage">
          <iframe class="art-iframe" title="Artifact preview" sandbox="" referrerPolicy="no-referrer" srcDoc={srcDoc} />
        </div>}
    </div>;
  }

  if (kind === "slides") {
    const slide = deck.slides[clampedSlide];
    return (
      <div class="art-slides-stage">
        <div class="art-slide-frame">
          {slide ? (
            <div class="art-slide-content">
              {slide.eyebrow && <div class="art-slide-eyebrow">{slide.eyebrow}</div>}
              {slide.title && <h2 class="art-slide-title">{slide.title}</h2>}
              {slide.subtitle && <p class="art-slide-subtitle">{slide.subtitle}</p>}
              {slide.bullets && slide.bullets.length > 0 && (
                <ul class="art-slide-bullets">
                  {slide.bullets.map((b, i) => (
                    <li key={i}>{b}</li>
                  ))}
                </ul>
              )}
              {slide.body && <p class="art-slide-body">{slide.body}</p>}
              {slide.code && <pre class="art-slide-code mono">{slide.code}</pre>}
            </div>
          ) : (
            <div class="art-preview-empty muted small">{t("No slides yet")}</div>
          )}
        </div>
        {deck.slides.length > 1 && (
          <div class="art-slides-nav">
            <button
              type="button"
              class="btn-icon btn-xs"
              disabled={clampedSlide <= 0}
              onClick={(e) => {
                e.stopPropagation();
                setSlideIdx((i) => Math.max(0, i - 1));
              }}
            >
              ‹
            </button>
            <span class="mono xs muted">
              {clampedSlide + 1} / {deck.slides.length}
            </span>
            <button
              type="button"
              class="btn-icon btn-xs"
              disabled={clampedSlide >= deck.slides.length - 1}
              onClick={(e) => {
                e.stopPropagation();
                setSlideIdx((i) => Math.min(deck.slides.length - 1, i + 1));
              }}
            >
              ›
            </button>
          </div>
        )}
      </div>
    );
  }
  return null;
}
