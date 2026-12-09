import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { apiFetch } from "./api.ts";
import { useI18n } from "./i18n.ts";
import { Markdown } from "./markdown.tsx";
import type { BlockCommentAnchor, BlockCommentView, VfsEntryInfo, VfsReadResp } from "./types.ts";

export interface ArtifactPreviewProps {
  vfsDir: string;
  artifactType: string;
  entryFile?: string;
  revKey?: string | number;
  /** Optional preloaded map of relative path -> text content (used in Workbench & historical Snapshot preview). */
  filesMap?: Record<string, string> | null;
  /** Compact mode for inline Canvas cards (non-interactive thumbnail preview). */
  compact?: boolean;
  /** Enables Pin Comment overlay & clicking inside HTML/SVG/Slides/Markdown. */
  pinMode?: boolean;
  comments?: BlockCommentView[];
  activeCommentId?: string | null;
  onPickAnchor?: (anchor: BlockCommentAnchor) => void;
  onClickPin?: (commentId: string) => void;
  theme?: "light" | "dark";
}

interface SlideItem {
  title?: string;
  subtitle?: string;
  eyebrow?: string;
  bullets?: string[];
  body?: string;
  code?: string;
  layout?: string;
  accent?: string;
}

interface SlideDeck {
  title?: string;
  slides: SlideItem[];
}

function escapeScriptClose(s: string): string {
  return s.replace(/<\/script/gi, "<\\/script");
}

function normalizeRel(p: string): string {
  return p.replace(/^\.?\//, "").replace(/\/+/g, "/");
}

function buildCommentBridgeScript(): string {
  return `<script data-mygo-bridge="1">(function(){
var pinMode=false;
var pins=[];
var activeId=null;
var style=document.createElement('style');
style.textContent=[
  '.__mygo_hover{outline:2px solid #6366f1 !important;outline-offset:2px !important;cursor:crosshair !important;}',
  '.__mygo_tip{position:fixed;z-index:2147483646;pointer-events:none;background:#18181b;color:#fff;font:600 11px/1.3 ui-monospace,SFMono-Regular,Menlo,monospace;padding:3px 7px;border-radius:6px;box-shadow:0 4px 12px rgba(0,0,0,.28);max-width:260px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;display:none;}',
  '.__mygo_pin{all:unset;position:absolute !important;z-index:2147483645 !important;box-sizing:border-box !important;width:24px !important;height:24px !important;min-width:24px !important;padding:0 !important;margin:0 !important;border-radius:999px !important;background:#4d6bfe !important;color:#fff !important;border:2px solid #fff !important;box-shadow:0 3px 10px rgba(0,0,0,.28) !important;font:600 12px/1 -apple-system,BlinkMacSystemFont,sans-serif !important;display:inline-flex !important;align-items:center !important;justify-content:center !important;cursor:pointer !important;transform:translate(-50%,-50%) !important;transition:transform .14s ease,background .14s ease !important;}',
  '.__mygo_pin:hover,.__mygo_pin.is-active{transform:translate(-50%,-50%) scale(1.16) !important;background:#3d5af1 !important;box-shadow:0 0 0 4px rgba(77,107,254,.3),0 4px 12px rgba(0,0,0,.32) !important;}',
  '.__mygo_pin_layer{position:absolute;top:0;left:0;width:100%;height:100%;pointer-events:none;z-index:2147483644;}',
  '.__mygo_pin_layer .__mygo_pin{pointer-events:auto;}'
].join('');
document.head && document.head.appendChild(style);
var tip=document.createElement('div');tip.className='__mygo_tip';
var layer=document.createElement('div');layer.className='__mygo_pin_layer';
function mount(){
  if(!document.body)return;
  if(!tip.parentNode)document.body.appendChild(tip);
  if(!layer.parentNode){
    if(getComputedStyle(document.body).position==='static'){document.body.style.position='relative';}
    document.body.appendChild(layer);
  }
}
function cssSelector(el){
  if(!el||el.nodeType!==1)return '';
  if(el.id)return '#'+el.id.replace(/[^a-zA-Z0-9_-]/g,'\\\\$&');
  var parts=[];var cur=el;var depth=0;
  while(cur&&cur.nodeType===1&&cur!==document.body&&cur!==document.documentElement&&depth<4){
    var tag=cur.tagName.toLowerCase();
    var cls='';
    if(typeof cur.className==='string'){
      var cs=cur.className.trim().split(/\\s+/).filter(function(c){return c && c.indexOf('__mygo_')!==0;}).slice(0,2);
      if(cs.length)cls='.'+cs.join('.');
    }
    var seg=tag+cls;
    var parent=cur.parentElement;
    if(parent){
      var sibs=Array.prototype.filter.call(parent.children,function(c){return c.tagName===cur.tagName;});
      if(sibs.length>1){seg+=':nth-of-type('+(sibs.indexOf(cur)+1)+')';}
    }
    parts.unshift(seg);
    cur=parent;depth++;
  }
  return parts.join(' > ')||'body';
}
var hovered=null;
function clearHover(){
  if(hovered){hovered.classList.remove('__mygo_hover');hovered=null;}
  tip.style.display='none';
}
function renderPins(){
  mount();
  layer.innerHTML='';
  var docW=Math.max(document.documentElement.scrollWidth,window.innerWidth||1);
  var docH=Math.max(document.documentElement.scrollHeight,window.innerHeight||1);
  pins.forEach(function(p,idx){
    var x=null,y=null;
    if(p.anchor&&p.anchor.selector){
      try{
        var el=document.querySelector(p.anchor.selector);
        if(el){
          var r=el.getBoundingClientRect();
          if(r.width>0||r.height>0){
            x=r.right+window.scrollX-8;
            y=r.top+window.scrollY+8;
          }
        }
      }catch(e){}
    }
    if(x===null&&p.anchor&&typeof p.anchor.xPct==='number'&&typeof p.anchor.yPct==='number'){
      x=(p.anchor.xPct/100)*docW;
      y=(p.anchor.yPct/100)*docH;
    }
    if(x===null)return;
    var b=document.createElement('button');
    b.type='button';
    b.className='__mygo_pin'+(p.id===activeId?' is-active':'');
    b.textContent=String(idx+1);
    b.title=p.body||'';
    b.style.left=Math.max(14,Math.min(docW-14,x))+'px';
    b.style.top=Math.max(14,Math.min(docH-14,y))+'px';
    b.addEventListener('click',function(ev){
      ev.preventDefault();ev.stopPropagation();
      window.parent.postMessage({type:'mygo:artifact-pin-click',commentId:p.id},'*');
    });
    layer.appendChild(b);
  });
}
document.addEventListener('mousemove',function(e){
  if(!pinMode){clearHover();return;}
  mount();
  var t=e.target;
  if(!t||t===tip||t.closest&&t.closest('.__mygo_pin_layer')){clearHover();return;}
  if(hovered!==t){
    if(hovered)hovered.classList.remove('__mygo_hover');
    hovered=t;
    hovered.classList.add('__mygo_hover');
  }
  tip.textContent=cssSelector(t);
  tip.style.left=Math.min((window.innerWidth||400)-160,e.clientX+12)+'px';
  tip.style.top=Math.max(8,e.clientY-28)+'px';
  tip.style.display='block';
},true);
document.addEventListener('mouseleave',clearHover,true);
document.addEventListener('click',function(e){
  if(!pinMode)return;
  var t=e.target;
  if(t&&t.closest&&t.closest('.__mygo_pin_layer'))return;
  e.preventDefault();e.stopPropagation();
  var sel=window.getSelection?String(window.getSelection()).trim():'';
  var quote=(sel||(t&&t.innerText?t.innerText.trim():'')).replace(/\\s+/g,' ').slice(0,120);
  var docW=Math.max(document.documentElement.scrollWidth,window.innerWidth||1);
  var docH=Math.max(document.documentElement.scrollHeight,window.innerHeight||1);
  var anchor={
    type:sel?'text':'element',
    selector:cssSelector(t),
    quote:quote,
    xPct:Math.round(((e.pageX)/docW)*1000)/10,
    yPct:Math.round(((e.pageY)/docH)*1000)/10
  };
  window.parent.postMessage({type:'mygo:artifact-pick',anchor:anchor},'*');
},true);
window.addEventListener('message',function(ev){
  var m=ev.data;if(!m||typeof m!=='object')return;
  if(m.type==='mygo:artifact-pin-mode'){
    pinMode=Boolean(m.enabled);
    if(!pinMode)clearHover();
  }else if(m.type==='mygo:artifact-pins'){
    pins=Array.isArray(m.pins)?m.pins:[];
    activeId=m.activeCommentId||null;
    renderPins();
  }
});
window.addEventListener('resize',renderPins);
if(document.readyState==='loading'){document.addEventListener('DOMContentLoaded',function(){mount();renderPins();window.parent.postMessage({type:'mygo:artifact-ready'},'*');});}
else{mount();renderPins();window.parent.postMessage({type:'mygo:artifact-ready'},'*');}
})();<\/script>`;
}

function bundleHtmlDocument(
  files: Record<string, string>,
  entryFile: string,
  injectBridge: boolean
): string {
  const normFiles: Record<string, string> = {};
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
  html = html.replace(
    /<link\b[^>]*rel=["']stylesheet["'][^>]*href=["']([^"']+)["'][^>]*\/?>/gi,
    (match, href: string) => {
      if (/^(https?:|data:|\/\/)/i.test(href)) return match;
      const rel = normalizeRel(href.split("?")[0]);
      if (rel in normFiles) {
        return `<style data-vfs="${rel}">\n${normFiles[rel]}\n</style>`;
      }
      return match;
    }
  );
  html = html.replace(
    /<link\b[^>]*href=["']([^"']+)["'][^>]*rel=["']stylesheet["'][^>]*\/?>/gi,
    (match, href: string) => {
      if (/^(https?:|data:|\/\/)/i.test(href)) return match;
      const rel = normalizeRel(href.split("?")[0]);
      if (rel in normFiles) {
        return `<style data-vfs="${rel}">\n${normFiles[rel]}\n</style>`;
      }
      return match;
    }
  );

  // Inline local relative <script src="..."></script>
  html = html.replace(
    /<script\b([^>]*)src=["']([^"']+)["']([^>]*)><\/script>/gi,
    (match, pre: string, src: string, post: string) => {
      if (/^(https?:|data:|\/\/)/i.test(src)) return match;
      const rel = normalizeRel(src.split("?")[0]);
      if (rel in normFiles) {
        return `<script${pre}${post} data-vfs="${rel}">\n${escapeScriptClose(normFiles[rel])}\n</script>`;
      }
      return match;
    }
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

  if (injectBridge) {
    const bridge = buildCommentBridgeScript();
    if (/<\/body>/i.test(html)) {
      html = html.replace(/<\/body>/i, `${bridge}</body>`);
    } else {
      html += bridge;
    }
  }
  return html;
}

function wrapSvgDocument(svgText: string, injectBridge: boolean, theme: "light" | "dark"): string {
  const bg = theme === "dark" ? "#0f1117" : "#f8fafc";
  const bridge = injectBridge ? buildCommentBridgeScript() : "";
  return `<!doctype html><html><head><meta charset="utf-8"><style>
html,body{margin:0;padding:0;width:100%;height:100%;background:${bg};display:flex;align-items:center;justify-content:center;overflow:hidden;}
svg{max-width:94%;max-height:94%;height:auto;width:auto;display:block;}
</style></head><body>${svgText || "<div style='color:#64748b;font:14px system-ui'>Empty SVG</div>"}${bridge}</body></html>`;
}

function parseSlideDeck(files: Record<string, string>, entryFile?: string): SlideDeck {
  const norm: Record<string, string> = {};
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
  filesMap,
  compact = false,
  pinMode = false,
  comments = [],
  activeCommentId = null,
  onPickAnchor,
  onClickPin,
  theme = "light",
}: ArtifactPreviewProps) {
  const { t } = useI18n();
  const iframeRef = useRef<HTMLIFrameElement>(null);
  const [loadedFiles, setLoadedFiles] = useState<Record<string, string> | null>(null);
  const [loading, setLoading] = useState(false);
  const [slideIdx, setSlideIdx] = useState(0);

  const liveCallbacksRef = useRef({ onPickAnchor, onClickPin, pinMode, comments, activeCommentId });
  liveCallbacksRef.current = { onPickAnchor, onClickPin, pinMode, comments, activeCommentId };

  // Load files from VFS only when filesMap is not supplied directly
  useEffect(() => {
    if (filesMap != null) {
      setLoadedFiles(filesMap);
      setLoading(false);
      return;
    }
    if (!vfsDir) {
      setLoadedFiles({});
      return;
    }
    const ctrl = new AbortController();
    setLoading(true);
    (async () => {
      try {
        const listRes = await apiFetch<{ entries: VfsEntryInfo[] }>(
          `/vfs?path=${encodeURIComponent(vfsDir)}&recursive=true`,
          { signal: ctrl.signal }
        );
        const prefix = `${vfsDir.replace(/\/+$/, "")}/`;
        const fileEntries = (listRes.entries || [])
          .filter((e) => e.entry_type === "file")
          .slice(0, compact ? 8 : 32);
        const out: Record<string, string> = {};
        await Promise.all(
          fileEntries.map(async (e) => {
            try {
              const r = await apiFetch<VfsReadResp>(`/vfs/file?path=${encodeURIComponent(e.path)}`, {
                signal: ctrl.signal,
              });
              const rel = e.path.startsWith(prefix) ? e.path.slice(prefix.length) : e.name;
              if (!r.is_binary && typeof r.content === "string") {
                out[rel] = r.content;
              }
            } catch {}
          })
        );
        if (!ctrl.signal.aborted) {
          setLoadedFiles(out);
          setLoading(false);
        }
      } catch {
        if (!ctrl.signal.aborted) {
          setLoadedFiles({});
          setLoading(false);
        }
      }
    })();
    return () => ctrl.abort();
  }, [vfsDir, revKey, filesMap, compact]);

  const effectiveFiles = filesMap ?? loadedFiles ?? {};
  const kind = (artifactType || "html").toLowerCase();
  const isIframeKind = kind === "html" || kind === "svg";

  const srcDoc = useMemo(() => {
    if (!isIframeKind) return "";
    if (kind === "svg") {
      const svgKey =
        (entryFile && normalizeRel(entryFile) in effectiveFiles ? normalizeRel(entryFile) : null) ||
        Object.keys(effectiveFiles).find((k) => k.endsWith(".svg")) ||
        Object.keys(effectiveFiles)[0];
      return wrapSvgDocument(svgKey ? effectiveFiles[svgKey] : "", !compact, theme);
    }
    return bundleHtmlDocument(effectiveFiles, entryFile || "index.html", !compact);
  }, [isIframeKind, kind, effectiveFiles, entryFile, compact, theme]);

  const openComments = useMemo(
    () => comments.filter((c) => c.status === "open"),
    [comments]
  );

  // Sync pinMode & comment pins into sandboxed iframe
  useEffect(() => {
    if (!isIframeKind || compact) return;
    const win = iframeRef.current?.contentWindow;
    if (!win) return;
    win.postMessage({ type: "mygo:artifact-pin-mode", enabled: pinMode }, "*");
  }, [isIframeKind, compact, pinMode]);

  useEffect(() => {
    if (!isIframeKind || compact) return;
    const win = iframeRef.current?.contentWindow;
    if (!win) return;
    win.postMessage(
      {
        type: "mygo:artifact-pins",
        pins: openComments.map((c) => ({ id: c.id, anchor: c.anchor, body: c.body })),
        activeCommentId,
      },
      "*"
    );
  }, [isIframeKind, compact, openComments, activeCommentId]);

  // Listen for bridge messages from sandboxed preview iframe
  useEffect(() => {
    if (!isIframeKind || compact) return;
    const onMsg = (ev: MessageEvent) => {
      const win = iframeRef.current?.contentWindow;
      if (!win || ev.source !== win) return;
      const m = ev.data;
      if (!m || typeof m !== "object") return;
      const cur = liveCallbacksRef.current;
      if (m.type === "mygo:artifact-ready") {
        win.postMessage({ type: "mygo:artifact-pin-mode", enabled: cur.pinMode }, "*");
        win.postMessage(
          {
            type: "mygo:artifact-pins",
            pins: cur.comments
              .filter((c) => c.status === "open")
              .map((c) => ({ id: c.id, anchor: c.anchor, body: c.body })),
            activeCommentId: cur.activeCommentId,
          },
          "*"
        );
      } else if (m.type === "mygo:artifact-pick" && m.anchor && typeof m.anchor === "object") {
        cur.onPickAnchor?.(m.anchor as BlockCommentAnchor);
      } else if (m.type === "mygo:artifact-pin-click" && typeof m.commentId === "string") {
        cur.onClickPin?.(m.commentId);
      }
    };
    window.addEventListener("message", onMsg);
    return () => window.removeEventListener("message", onMsg);
  }, [isIframeKind, compact]);

  // Slides deck parsing
  const deck = useMemo(
    () => (kind === "slides" ? parseSlideDeck(effectiveFiles, entryFile) : { slides: [] }),
    [kind, effectiveFiles, entryFile]
  );
  const clampedSlide = Math.max(0, Math.min(slideIdx, Math.max(0, deck.slides.length - 1)));

  if (loading && Object.keys(effectiveFiles).length === 0) {
    return <div class="art-preview-empty muted small">{t("Loading preview…")}</div>;
  }

  if (isIframeKind) {
    return (
      <div class={`art-iframe-stage ${compact ? "is-compact" : ""} ${pinMode ? "is-pin-mode" : ""}`}>
        <iframe
          ref={iframeRef}
          class="art-iframe"
          title="Artifact preview"
          sandbox="allow-scripts allow-forms allow-downloads"
          srcDoc={srcDoc}
        />
        {compact && <div class="art-compact-shield" />}
      </div>
    );
  }

  if (kind === "slides") {
    const slide = deck.slides[clampedSlide];
    const slideComments = openComments.filter((c) => c.anchor?.slide === clampedSlide + 1);
    return (
      <div class={`art-slides-stage ${compact ? "is-compact" : ""}`}>
        <div
          class={`art-slide-frame ${pinMode ? "is-pin-mode" : ""}`}
          onClick={() => {
            if (!compact && pinMode) {
              onPickAnchor?.({
                type: "slide",
                slide: clampedSlide + 1,
                quote: slide?.title || `Slide ${clampedSlide + 1}`,
              });
            }
          }}
        >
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
          {!compact && slideComments.length > 0 && (
            <div class="art-slide-pins">
              {slideComments.map((c) => {
                const num = openComments.findIndex((x) => x.id === c.id) + 1;
                return (
                  <button
                    key={c.id}
                    type="button"
                    class={`art-floating-pin ${c.id === activeCommentId ? "is-active" : ""}`}
                    title={c.body}
                    onClick={(e) => {
                      e.stopPropagation();
                      onClickPin?.(c.id);
                    }}
                  >
                    {num}
                  </button>
                );
              })}
            </div>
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

  // Markdown / Text document preview
  const mdKey =
    (entryFile && normalizeRel(entryFile) in effectiveFiles ? normalizeRel(entryFile) : null) ||
    Object.keys(effectiveFiles).find((k) => k.endsWith(".md")) ||
    Object.keys(effectiveFiles)[0];
  const mdText = mdKey ? effectiveFiles[mdKey] : "";
  const paragraphs = useMemo(
    () => (mdText ? mdText.split(/\n{2,}/).filter((p) => p.trim()) : []),
    [mdText]
  );

  if (compact) {
    return (
      <div class="art-md-stage is-compact">
        <Markdown text={mdText.slice(0, 1200) || `_${t("(empty)")}_`} />
      </div>
    );
  }

  return (
    <div class={`art-md-stage ${pinMode ? "is-pin-mode" : ""}`}>
      {paragraphs.length === 0 ? (
        <div class="art-preview-empty muted small">{t("(empty)")}</div>
      ) : (
        paragraphs.map((para, idx) => {
          const lineNum = idx + 1;
          const paraComments = openComments.filter((c) => c.anchor?.line === lineNum);
          return (
            <div
              key={idx}
              class={`art-md-block ${pinMode ? "is-pickable" : ""} ${paraComments.some((c) => c.id === activeCommentId) ? "is-active" : ""}`}
              onClick={() => {
                if (!pinMode) return;
                onPickAnchor?.({
                  type: "line",
                  line: lineNum,
                  quote: para.replace(/[#*_`]/g, "").trim().slice(0, 100),
                });
              }}
            >
              <Markdown text={para} />
              {paraComments.length > 0 && (
                <div class="art-md-pins">
                  {paraComments.map((c) => {
                    const num = openComments.findIndex((x) => x.id === c.id) + 1;
                    return (
                      <button
                        key={c.id}
                        type="button"
                        class={`art-floating-pin ${c.id === activeCommentId ? "is-active" : ""}`}
                        title={c.body}
                        onClick={(e) => {
                          e.stopPropagation();
                          onClickPin?.(c.id);
                        }}
                      >
                        {num}
                      </button>
                    );
                  })}
                </div>
              )}
            </div>
          );
        })
      )}
    </div>
  );
}
