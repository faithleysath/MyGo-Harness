import { useEffect, useState, useRef } from "preact/hooks";
import { api, query, headers, type Pane } from "./api";

function ArtifactFrame({ html }: { html: string }) {
  const [scripts, enable] = useState(false);
  const nonce = document.querySelector("script")?.nonce;
  const policy =
    "default-src 'none'; base-uri 'none'; form-action 'none'; style-src 'unsafe-inline'; img-src data:; media-src data:; font-src data:; script-src " +
    (scripts ? "'unsafe-inline'" : "'none'");
  const source = scripts
    ? html.replace(/<script(?=[\s>])/gi, '<script nonce="' + nonce + '"')
    : html;
  return (
    <>
      <label>
        <input
          type="checkbox"
          checked={scripts}
          onChange={(e) => enable(e.currentTarget.checked)}
        />
        运行页内脚本
      </label>
      <iframe
        key={String(scripts)}
        title="ArtifactFrame"
        sandbox={scripts ? "allow-scripts" : ""}
        referrerPolicy="no-referrer"
        srcDoc={
          '<!doctype html><meta http-equiv="Content-Security-Policy" content="' +
          policy +
          '">' +
          source
        }
      />
    </>
  );
}
type FileData = { mime: string; revision: string; text?: string; hash: string };
function ImageView({
  doc,
  focus,
  run,
}: { doc: FileData } & Pick<Pane, "focus" | "run">) {
  const [src, set] = useState(""),
    start = useRef([0, 0]);
  useEffect(() => {
    let url = "",
      live = true;
    run(async () => {
      const r = await fetch(
        "/v1/blobs/" +
          doc.hash +
          "?owner_kind=revision&owner_id=" +
          doc.revision +
          "&slot=0",
        { headers: headers() },
      );
      if (!r.ok) throw Error("图片读取失败");
      const blob = await r.blob();
      if (live) {
        url = URL.createObjectURL(blob.slice(0, blob.size, doc.mime));
        set(url);
      }
    });
    return () => {
      live = false;
      if (url) URL.revokeObjectURL(url);
    };
  }, [doc.revision]);
  function point(el: HTMLImageElement, x: number, y: number) {
    const box = el.getBoundingClientRect();
    return [(x - box.left) / box.width, (y - box.top) / box.height].map((n) =>
      Math.max(0, Math.min(1, n)),
    );
  }
  return (
    <>
      <small>点击标记一点，或拖动框选区域</small>
      {src && (
        <img
          src={src}
          alt="图片原件"
          draggable={false}
          onPointerDown={(e) => {
            start.current = point(e.currentTarget, e.clientX, e.clientY);
            e.currentTarget.setPointerCapture(e.pointerId);
          }}
          onPointerUp={(e) => {
            const [x, y] = start.current,
              [a, b] = point(e.currentTarget, e.clientX, e.clientY),
              area = x !== a && y !== b;
            focus({
              label: area ? "图片区域" : "图片标记",
              targetRevision: doc.revision,
              anchor: {
                kind: "region",
                x: Math.min(a, x),
                y: Math.min(y, b),
                w: area ? Math.abs(a - x) : 0,
                h: area ? Math.abs(b - y) : 0,
              },
            });
          }}
        />
      )}
    </>
  );
}
// Textarea offsets count UTF-16 units after newline normalization. Map back before encoding.
function original(raw: string, index: number) {
  let p = raw.startsWith("\uFEFF") ? 1 : 0;
  for (let i = 0; i < index; i++, p++)
    if (raw[p] === "\r" && raw[p + 1] === "\n") p++;
  if (p > 0 && /[\uD800-\uDBFF]/.test(raw[p - 1]))
    throw Error("请选择完整字符");
  return p;
}
export function Editor({ entry, run, focus }: Pane) {
  const [doc, set] = useState<FileData>(),
    [draft, edit] = useState<string>(),
    [view, preview] = useState(false),
    ref = useRef<HTMLTextAreaElement>(null);
  const uri = "mygo://" + entry.entryId;
  useEffect(() => run(async () => set(await api("fs" + query(uri)))), [uri]);
  if (!doc) return <small>读取中…</small>;
  if (doc.mime.startsWith("image/"))
    return <ImageView {...{ doc, focus, run }} />;
  if (typeof doc.text !== "string")
    return <small>二进制或大文件 · {doc.mime}</small>;
  const raw = doc.text;
  const html = !entry.extType && entry.name.toLowerCase().endsWith(".html");
  return (
    <>
      <div class="row">
        {html && (
          <button disabled={draft !== undefined} onClick={() => preview(!view)}>
            {view ? "关闭预览" : "预览作品"}
          </button>
        )}
        {!view && (
          <>
            <button
              disabled={draft !== undefined}
              onClick={() =>
                run(async () => {
                  const el = ref.current!;
                  const a = original(raw, el.selectionStart),
                    b = original(raw, el.selectionEnd);
                  if (a === b) throw Error("请先选择正文");
                  const bytes = (p: number) =>
                    new TextEncoder().encode(raw.slice(0, p)).length;
                  const quote = raw.slice(a, b);
                  focus({
                    targetRevision: doc.revision,
                    anchor: {
                      kind: "text_range",
                      start: bytes(a),
                      end: bytes(b),
                      quote,
                    },
                    label: quote.slice(0, 42),
                  });
                })
              }
            >
              划词批注
            </button>
            <button
              class="primary"
              disabled={draft === undefined}
              onClick={() =>
                run(async () => {
                  if (draft === undefined) return;
                  const text =
                    (raw.startsWith("\uFEFF") ? "\uFEFF" : "") +
                    (raw.includes("\r\n")
                      ? draft.replaceAll("\n", "\r\n")
                      : draft);
                  const r = await api(
                    "fs",
                    { uri, text, mime: doc.mime, baseRevision: doc.revision },
                    "PUT",
                  );
                  set({ ...doc, ...r, text });
                  edit((current) => (current === draft ? undefined : current));
                  focus();
                })
              }
            >
              保存文档
            </button>
          </>
        )}
      </div>
      {view ? (
        <ArtifactFrame html={raw} />
      ) : (
        <textarea
          ref={ref}
          aria-label="Markdown 正文"
          spellcheck={false}
          value={draft ?? raw.replace(/^\uFEFF/, "").replace(/\r\n?/g, "\n")}
          onInput={(e) => {
            edit(e.currentTarget.value);
            focus();
          }}
        />
      )}
    </>
  );
}
