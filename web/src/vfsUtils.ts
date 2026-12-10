import { ApiError, entryRawPath, getToken, resolveApiPath } from "./api.ts";
import type { Locale } from "./i18n.ts";
import type { IconName } from "./Icons.tsx";
import type { VfsEntryInfo } from "./types.ts";

export const MAX_VFS_FILE_BYTES = 50 * 1024 * 1024;
export const MAX_INLINE_TEXT_BYTES = 2 * 1024 * 1024;
export const MAX_THUMB_BYTES = 6 * 1024 * 1024;

export type FileCategory =
  | "dir"
  | "image"
  | "video"
  | "audio"
  | "pdf"
  | "markdown"
  | "html"
  | "code"
  | "json"
  | "text"
  | "archive"
  | "binary";

export interface FileClassification {
  category: FileCategory;
  icon: IconName;
  lang: string;
  labelEn: string;
  labelZh: string;
  isMedia: boolean;
  isImage: boolean;
  isTextPreferred: boolean;
}

const CODE_EXTS: Record<string, { lang: string; label: string }> = {
  ts: { lang: "ts", label: "TypeScript" },
  tsx: { lang: "tsx", label: "TypeScript JSX" },
  js: { lang: "js", label: "JavaScript" },
  jsx: { lang: "jsx", label: "JavaScript JSX" },
  mjs: { lang: "js", label: "JavaScript" },
  cjs: { lang: "js", label: "JavaScript" },
  rs: { lang: "rust", label: "Rust" },
  py: { lang: "python", label: "Python" },
  go: { lang: "go", label: "Go" },
  sh: { lang: "sh", label: "Shell" },
  bash: { lang: "sh", label: "Shell" },
  zsh: { lang: "sh", label: "Shell" },
  css: { lang: "css", label: "CSS" },
  scss: { lang: "css", label: "SCSS" },
  sql: { lang: "sql", label: "SQL" },
  xml: { lang: "xml", label: "XML" },
  diff: { lang: "diff", label: "Diff" },
  patch: { lang: "diff", label: "Patch" },
  c: { lang: "c", label: "C" },
  h: { lang: "c", label: "C Header" },
  cpp: { lang: "cpp", label: "C++" },
  java: { lang: "java", label: "Java" },
  swift: { lang: "swift", label: "Swift" },
  kt: { lang: "kt", label: "Kotlin" },
};

const DATA_EXTS: Record<string, { lang: string; label: string }> = {
  json: { lang: "json", label: "JSON" },
  jsonc: { lang: "json", label: "JSON" },
  yaml: { lang: "yaml", label: "YAML" },
  yml: { lang: "yaml", label: "YAML" },
  toml: { lang: "toml", label: "TOML" },
  csv: { lang: "text", label: "CSV" },
  tsv: { lang: "text", label: "TSV" },
  env: { lang: "sh", label: "Env" },
  ini: { lang: "toml", label: "INI" },
};

const IMAGE_EXTS = new Set(["png", "jpg", "jpeg", "webp", "gif", "ico", "bmp", "avif"]);
const VIDEO_EXTS = new Set(["mp4", "webm", "mov", "m4v", "ogv"]);
const AUDIO_EXTS = new Set(["mp3", "wav", "ogg", "m4a", "flac", "aac"]);
const ARCHIVE_EXTS = new Set(["zip", "tar", "gz", "tgz", "bz2", "xz", "7z", "rar"]);
const TEXT_EXTS = new Set(["txt", "log", "rtf", "conf", "cfg", "gitignore", "dockerignore", "lock"]);

export function getExtension(name: string): string {
  const dot = name.lastIndexOf(".");
  if (dot <= 0 || dot === name.length - 1) return "";
  return name.slice(dot + 1).toLowerCase();
}

export function classifyVfsEntry(entry: Pick<VfsEntryInfo, "name" | "entry_type" | "mime_type">): FileClassification {
  if (entry.entry_type === "dir") {
    return {
      category: "dir",
      icon: "folder",
      lang: "",
      labelEn: "Folder",
      labelZh: "文件夹",
      isMedia: false,
      isImage: false,
      isTextPreferred: false,
    };
  }

  const ext = getExtension(entry.name);
  const mime = (entry.mime_type || "").toLowerCase().split(";")[0].trim();

  if (ext === "md" || ext === "markdown" || mime === "text/markdown") {
    return {
      category: "markdown",
      icon: "bookOpen",
      lang: "markdown",
      labelEn: "Markdown",
      labelZh: "Markdown",
      isMedia: false,
      isImage: false,
      isTextPreferred: true,
    };
  }

  if (ext === "svg" || ext === "xml" || ["image/svg+xml", "application/xml", "text/xml", "application/xhtml+xml"].includes(mime)) {
    return { category: "code", icon: "fileCode", lang: "xml", labelEn: "XML source", labelZh: "XML 源码", isMedia: false, isImage: false, isTextPreferred: true };
  }

  if (ext === "html" || ext === "htm" || mime === "text/html") {
    return {
      category: "html",
      icon: "globe",
      lang: "html",
      labelEn: "HTML",
      labelZh: "HTML 文档",
      isMedia: false,
      isImage: false,
      isTextPreferred: true,
    };
  }

  if (IMAGE_EXTS.has(ext) || mime.startsWith("image/")) {
    const upper = ext ? ext.toUpperCase() : "Image";
    return {
      category: "image",
      icon: "image",
      lang: ext === "svg" ? "xml" : "",
      labelEn: `${upper} Image`,
      labelZh: `${upper} 图像`,
      isMedia: true,
      isImage: true,
      isTextPreferred: false,
    };
  }

  if (VIDEO_EXTS.has(ext) || mime.startsWith("video/")) {
    const upper = ext ? ext.toUpperCase() : "Video";
    return {
      category: "video",
      icon: "film",
      lang: "",
      labelEn: `${upper} Video`,
      labelZh: `${upper} 视频`,
      isMedia: true,
      isImage: false,
      isTextPreferred: false,
    };
  }

  if (AUDIO_EXTS.has(ext) || mime.startsWith("audio/")) {
    const upper = ext ? ext.toUpperCase() : "Audio";
    return {
      category: "audio",
      icon: "music",
      lang: "",
      labelEn: `${upper} Audio`,
      labelZh: `${upper} 音频`,
      isMedia: true,
      isImage: false,
      isTextPreferred: false,
    };
  }

  if (mime === "application/pdf") {
    return {
      category: "pdf",
      icon: "fileText",
      lang: "",
      labelEn: "PDF Document",
      labelZh: "PDF 文档",
      isMedia: true,
      isImage: false,
      isTextPreferred: false,
    };
  }

  if (ext in DATA_EXTS) {
    const info = DATA_EXTS[ext];
    return {
      category: "json",
      icon: "code",
      lang: info.lang,
      labelEn: info.label,
      labelZh: info.label,
      isMedia: false,
      isImage: false,
      isTextPreferred: true,
    };
  }

  if (ext in CODE_EXTS) {
    const info = CODE_EXTS[ext];
    return {
      category: "code",
      icon: "fileCode",
      lang: info.lang,
      labelEn: info.label,
      labelZh: info.label,
      isMedia: false,
      isImage: false,
      isTextPreferred: true,
    };
  }

  if (ARCHIVE_EXTS.has(ext)) {
    const upper = ext.toUpperCase();
    return {
      category: "archive",
      icon: "archive",
      lang: "",
      labelEn: `${upper} Archive`,
      labelZh: `${upper} 压缩包`,
      isMedia: false,
      isImage: false,
      isTextPreferred: false,
    };
  }

  if (
    TEXT_EXTS.has(ext) ||
    mime.startsWith("text/") ||
    mime === "application/json" ||
    mime === "application/javascript" ||
    mime === "application/xml" ||
    !ext
  ) {
    return {
      category: "text",
      icon: "fileText",
      lang: "",
      labelEn: ext ? `${ext.toUpperCase()} Text` : "Plain Text",
      labelZh: ext ? `${ext.toUpperCase()} 文本` : "纯文本",
      isMedia: false,
      isImage: false,
      isTextPreferred: true,
    };
  }

  return {
    category: "binary",
    icon: "box",
    lang: "",
    labelEn: ext ? `${ext.toUpperCase()} File` : "Binary File",
    labelZh: ext ? `${ext.toUpperCase()} 文件` : "二进制文件",
    isMedia: false,
    isImage: false,
    isTextPreferred: false,
  };
}

export function normalizeVfsPath(raw: string): string {
  const trimmed = raw.trim().replace(/\\/g, "/");
  if (!trimmed || trimmed === "/") return "/";
  const parts = trimmed.split("/").filter((s) => s && s !== ".");
  return parts.length ? `/${parts.join("/")}` : "/";
}

export function parentVfsDir(path: string): string {
  const norm = normalizeVfsPath(path);
  if (norm === "/") return "/";
  const idx = norm.lastIndexOf("/");
  return idx <= 0 ? "/" : norm.slice(0, idx);
}

export function baseVfsName(path: string): string {
  const norm = normalizeVfsPath(path);
  if (norm === "/") return "/";
  const idx = norm.lastIndexOf("/");
  return norm.slice(idx + 1);
}

export function joinVfsPath(dir: string, name: string): string {
  const cleanDir = normalizeVfsPath(dir);
  const cleanName = name.trim().replace(/^\/+/, "").replace(/\/+$/, "");
  if (!cleanName) return cleanDir;
  return cleanDir === "/" ? `/${cleanName}` : `${cleanDir}/${cleanName}`;
}

export function isDescendantOrSame(ancestor: string, target: string): boolean {
  const a = normalizeVfsPath(ancestor);
  const b = normalizeVfsPath(target);
  if (a === b) return true;
  if (a === "/") return true;
  return b.startsWith(`${a}/`);
}

export function splitStemAndExt(name: string, isDir: boolean): [string, string] {
  if (isDir) return [name, ""];
  const dot = name.lastIndexOf(".");
  if (dot <= 0 || dot === name.length - 1) return [name, ""];
  return [name.slice(0, dot), name.slice(dot)];
}

export function uniqueVfsName(
  desiredName: string,
  existingNames: Set<string>,
  isDir: boolean,
  suffixWord = "copy"
): string {
  if (!existingNames.has(desiredName)) return desiredName;
  const [stem, ext] = splitStemAndExt(desiredName, isDir);
  const first = `${stem} ${suffixWord}${ext}`;
  if (!existingNames.has(first)) return first;
  for (let i = 2; i < 1000; i++) {
    const candidate = `${stem} ${suffixWord} ${i}${ext}`;
    if (!existingNames.has(candidate)) return candidate;
  }
  return `${stem}-${Date.now()}${ext}`;
}

export function validateSingleSegmentName(raw: string): string | null {
  const trimmed = raw.trim();
  if (!trimmed) return "empty";
  if (trimmed === "." || trimmed === "..") return "invalid";
  if (trimmed.includes("/") || trimmed.includes("\\") || trimmed.includes("\0")) return "invalid";
  if (trimmed.length > 255) return "too_long";
  return null;
}

export function formatVfsTime(ms: number | null | undefined, locale: Locale): string {
  if (!ms || !Number.isFinite(ms)) return "—";
  const now = Date.now();
  const diffSec = Math.floor((now - ms) / 1000);
  const zh = locale === "zh";
  if (diffSec < 45 && diffSec >= -30) return zh ? "刚刚" : "Just now";
  if (diffSec >= 0 && diffSec < 3600) {
    const m = Math.max(1, Math.floor(diffSec / 60));
    return zh ? `${m} 分钟前` : `${m}m ago`;
  }
  const d = new Date(ms);
  const today = new Date(now);
  const sameDay =
    d.getFullYear() === today.getFullYear() &&
    d.getMonth() === today.getMonth() &&
    d.getDate() === today.getDate();
  const hh = String(d.getHours()).padStart(2, "0");
  const mm = String(d.getMinutes()).padStart(2, "0");
  if (sameDay) return `${hh}:${mm}`;
  const yesterday = new Date(now - 86_400_000);
  const isYesterday =
    d.getFullYear() === yesterday.getFullYear() &&
    d.getMonth() === yesterday.getMonth() &&
    d.getDate() === yesterday.getDate();
  if (isYesterday) return zh ? `昨天 ${hh}:${mm}` : `Yesterday ${hh}:${mm}`;
  const mo = String(d.getMonth() + 1).padStart(2, "0");
  const da = String(d.getDate()).padStart(2, "0");
  if (d.getFullYear() === today.getFullYear()) return `${mo}-${da} ${hh}:${mm}`;
  return `${d.getFullYear()}-${mo}-${da}`;
}

export function arrayBufferToBase64(buf: ArrayBuffer): string {
  const bytes = new Uint8Array(buf);
  const chunkSize = 0x8000;
  const parts: string[] = [];
  for (let i = 0; i < bytes.length; i += chunkSize) {
    const slice = bytes.subarray(i, i + chunkSize);
    parts.push(String.fromCharCode(...slice));
  }
  return btoa(parts.join(""));
}

// =============================================================================
// Drag-and-Drop Recursive OS Directory & File Extraction
// =============================================================================

interface WebkitEntry {
  isFile: boolean;
  isDirectory: boolean;
  name: string;
  file?: (ok: (f: File) => void, err?: (e: unknown) => void) => void;
  createReader?: () => {
    readEntries: (ok: (entries: WebkitEntry[]) => void, err?: (e: unknown) => void) => void;
  };
}

export interface DroppedFileItem {
  relPath: string;
  file: File;
}

export interface DroppedPayload {
  files: DroppedFileItem[];
  emptyDirs: string[];
}

function readAllDirectoryEntries(reader: {
  readEntries: (ok: (entries: WebkitEntry[]) => void, err?: (e: unknown) => void) => void;
}): Promise<WebkitEntry[]> {
  return new Promise((resolve) => {
    const acc: WebkitEntry[] = [];
    const pump = () => {
      reader.readEntries(
        (batch) => {
          if (!batch.length) resolve(acc);
          else {
            acc.push(...batch);
            pump();
          }
        },
        () => resolve(acc)
      );
    };
    pump();
  });
}

async function traverseWebkitEntry(
  entry: WebkitEntry,
  prefix: string,
  out: DroppedPayload
): Promise<void> {
  if (entry.name === ".DS_Store") return;
  const rel = prefix ? `${prefix}/${entry.name}` : entry.name;
  if (entry.isFile && entry.file) {
    const file = await new Promise<File | null>((resolve) => {
      entry.file!(
        (f) => resolve(f),
        () => resolve(null)
      );
    });
    if (file) out.files.push({ relPath: rel, file });
  } else if (entry.isDirectory && entry.createReader) {
    const children = await readAllDirectoryEntries(entry.createReader());
    if (children.length === 0) {
      out.emptyDirs.push(rel);
    } else {
      for (const child of children) {
        await traverseWebkitEntry(child, rel, out);
      }
    }
  }
}

export async function extractDroppedPayload(dt: DataTransfer): Promise<DroppedPayload> {
  const out: DroppedPayload = { files: [], emptyDirs: [] };
  const items = dt.items ? Array.from(dt.items) : [];
  const entries: WebkitEntry[] = [];
  for (const item of items) {
    if (item.kind !== "file") continue;
    const raw = (item as DataTransferItem & { webkitGetAsEntry?: () => WebkitEntry | null })
      .webkitGetAsEntry?.();
    if (raw) entries.push(raw);
  }
  if (entries.length > 0) {
    for (const entry of entries) {
      await traverseWebkitEntry(entry, "", out);
    }
    return out;
  }
  const files = dt.files ? Array.from(dt.files) : [];
  for (const file of files) {
    if (file.name === ".DS_Store") continue;
    const rel = (file as File & { webkitRelativePath?: string }).webkitRelativePath || file.name;
    out.files.push({ relPath: rel, file });
  }
  return out;
}

export async function fetchEntryMedia(entry: VfsEntryInfo, signal: AbortSignal): Promise<Blob> {
  if (!entry.entry_id || !entry.revision_id) throw new Error("Select a single revision");
  const token = getToken();
  const response = await fetch(resolveApiPath(entryRawPath(entry.entry_id, entry.revision_id)), {
    signal,
    headers: token ? { Authorization: `Bearer ${token}` } : {},
  });
  if (!response.ok) throw new ApiError(`HTTP ${response.status}`, response.status);
  const mime = (response.headers.get("Content-Type") || "").trim().toLowerCase();
  const media = classifyVfsEntry(entry).category;
  if (media === "pdf") {
    if (mime !== "application/pdf") throw new Error("The server did not return application/pdf");
    return response.blob(); // SafePdfPreview verifies the signature and creates an isolated PDF.
  }
  if (!["image", "video", "audio"].includes(media) || !mime.startsWith(media + "/") || mime.includes("xml")) {
    throw new Error("This media type cannot be previewed");
  }
  return response.blob();
}

export function isTsvFile(name?: string | null, mime?: string | null): boolean {
  const m = (mime || "").toLowerCase().split(";")[0].trim();
  if (m === "text/tab-separated-values" || m === "text/tsv" || m === "application/tsv") return true;
  return getExtension(name || "") === "tsv";
}

export function isCsvFile(name?: string | null, mime?: string | null): boolean {
  const m = (mime || "").toLowerCase().split(";")[0].trim();
  if (m === "text/csv" || m === "application/csv") return true;
  return getExtension(name || "") === "csv";
}

export function isTabularFile(name?: string | null, mime?: string | null): boolean {
  return isCsvFile(name, mime) || isTsvFile(name, mime);
}

export function detectTableDelimiter(name?: string | null, mime?: string | null): "," | "\t" {
  return isTsvFile(name, mime) ? "\t" : ",";
}

export function tabularFormatMeta(
  name?: string | null,
  mime?: string | null
): { label: "CSV" | "TSV"; delimiter: "," | "\t"; mimeType: string } {
  if (isTsvFile(name, mime)) {
    return { label: "TSV", delimiter: "\t", mimeType: "text/tab-separated-values" };
  }
  return { label: "CSV", delimiter: ",", mimeType: "text/csv" };
}

export interface ParsedCsv {
  headers: string[];
  rows: string[][];
  truncated: boolean;
}

// Both table previews and their intermediate arrays stay bounded, including very wide records.
export function parseCsv(text: string, delimiter: "," | "\t" = ",", maxRows = 200): ParsedCsv {
  const maxColumns = 64;
  const maxCells = 2048;
  const records: string[][] = [];
  const maxChars = 128 * 1024;
  const src = text.slice(0, maxChars).replace(/^\uFEFF/, "");
  let row: string[] = [];
  let width = 0;
  let truncated = text.length > maxChars;
  const addCell = (value: string) => {
    if (row.length < maxColumns) row.push(value);
    else truncated = true;
  };
  const finishRow = () => {
    records.push(row);
    width = Math.max(width, row.length);
    row = [];
  };
  const atLimit = () => records.length >= Math.min(maxRows + 1, Math.floor(maxCells / Math.max(1, width)));
  let i = 0;
  if (delimiter === "\t") {
    // TSV has literal quotes. A quoted model number is ordinary field data.
    let start = 0;
    for (; i < src.length; i++) {
      const ch = src[i];
      if (ch !== "\t" && ch !== "\r" && ch !== "\n") continue;
      addCell(src.slice(start, i));
      if (ch !== "\t") {
        if (ch === "\r" && src[i + 1] === "\n") i++;
        finishRow();
        if (atLimit()) { i++; break; }
      }
      start = i + 1;
    }
    if (!atLimit() && (start < src.length || row.length)) {
      addCell(src.slice(start));
      finishRow();
    }
  } else {
    let cell = "";
    let quoted = false;
    for (; i < src.length; i++) {
      const ch = src[i];
      if (quoted) {
        if (ch !== '"') cell += ch;
        else if (src[i + 1] === '"') { cell += '"'; i++; }
        else quoted = false;
      } else if (ch === '"' && !cell.length) quoted = true;
      else if (ch === "," || ch === "\n" || ch === "\r") {
        addCell(cell);
        cell = "";
        if (ch !== ",") {
          if (ch === "\r" && src[i + 1] === "\n") i++;
          finishRow();
          if (atLimit()) { i++; break; }
        }
      } else cell += ch;
    }
    if (cell.length || row.length) { addCell(cell); finishRow(); }
  }
  if (i < src.length) truncated = true;
  while (records.length > 1 && records[records.length - 1].length === 1 && !records[records.length - 1][0]) records.pop();
  const headers = records.shift() || ["Column 1"];
  while (headers.length < width) headers.push("Column " + (headers.length + 1));
  const count = Math.max(0, Math.min(records.length, maxRows, Math.floor(maxCells / headers.length) - 1));
  return { headers, rows: records.slice(0, count), truncated: truncated || count < records.length };
}
