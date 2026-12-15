import { useEffect, useState } from "preact/hooks";
import { errorMessage } from "../shared/errors.ts";
import { useI18n } from "../shared/i18n.ts";

export async function verifiedPdfBlob(blob: Blob, contentType: string): Promise<Blob> {
  if (contentType.trim().toLowerCase() !== "application/pdf" || await blob.slice(0, 5).text() !== "%PDF-") {
    throw new Error("Expected a PDF response");
  }
  return new Blob([blob], { type: "application/pdf" });
}

/** `url` belongs to an authenticated raw response. Only a freshly typed PDF enters the iframe. */
export function SafePdfPreview({ url, mimeType, title, className }: {
  url: string; mimeType: string; title: string; className?: string;
}) {
  const { t, locale } = useI18n();
  const [result, setResult] = useState<{ source: string; mime: string; url?: string; error?: string } | null>(null);
  useEffect(() => {
    const controller = new AbortController();
    let preview: string | undefined;
    void (async () => {
      if (mimeType.trim().toLowerCase() !== "application/pdf" || !url.startsWith("blob:")) throw new Error("Expected a PDF response");
      const response = await fetch(url, { signal: controller.signal });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      const pdf = await verifiedPdfBlob(await response.blob(), response.headers.get("Content-Type") || "");
      if (controller.signal.aborted) return;
      preview = URL.createObjectURL(pdf);
      setResult({ source: url, mime: mimeType, url: preview });
    })().catch(e => {
      if (!controller.signal.aborted) setResult({ source: url, mime: mimeType, error: errorMessage(e) });
    });
    return () => { controller.abort(); if (preview) URL.revokeObjectURL(preview); };
  }, [url, mimeType]);
  if (result?.source !== url || result.mime !== mimeType) return <div class="md-embed-loading">{t("Loading preview…")}</div>;
  if (result.error) return <div class="err-inline small" role="status">{result.error}</div>;
  const fallback = locale === "zh" ? "此浏览器需下载 PDF 查看。" : "Download this PDF to view it in your browser or PDF reader.";
  const viewer = `<!doctype html><meta charset="utf-8"><style>html,body,object{width:100%;height:100%;margin:0}body{font:14px system-ui;color:#475569}p{padding:12px}</style><object data="${result.url}" type="application/pdf"><p>${fallback}</p></object>`;
  return <div style={{ display: "flex", flexDirection: "column", flex: 1, minHeight: 0 }}>
    <iframe sandbox="" referrerPolicy="no-referrer" srcDoc={viewer} class={className || "vfs-pdf-frame"} title={title} />
    <a class="btn-ghost btn-xs" style={{ alignSelf: "flex-start" }} href={result.url} download={title.toLowerCase().endsWith(".pdf") ? title : `${title}.pdf`}>
      {locale === "zh" ? "下载 PDF" : "Download PDF"}
    </a>
  </div>;
}
