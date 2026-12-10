// A textarea exposes LF offsets in UTF-16. The stored source can include a BOM,
// CRLF and lone CR, and comment coordinates in the API are UTF-8 byte offsets.
const encoder = new TextEncoder();
const bomLength = (source: string) => source.charCodeAt(0) === 0xfeff ? 1 : 0;

export function editorText(source: string): string {
  return source.slice(bomLength(source)).replace(/\r\n?/g, "\n");
}

function sourceOffset(source: string, offset: number): number {
  let at = bomLength(source);
  let limit = at + offset;
  while ((at = source.indexOf("\r\n", at)) >= 0 && at < limit) {
    limit++;
    at += 2;
  }
  return Math.min(limit, source.length);
}

export function applyEditorInput(source: string, next: string, caret?: number): string {
  if (!source.includes("\r")) return source.slice(0, bomLength(source)) + next;
  const prev = editorText(source);
  if (prev === next) return source;
  let start = 0;
  let oldEnd = prev.length;
  let newEnd = next.length;
  // Identical adjacent blank lines can have different physical endings. The caret
  // identifies which copy the browser inserted or deleted.
  if (caret !== undefined && caret >= 0 && caret <= next.length && prev.endsWith(next.slice(caret))) {
    oldEnd -= next.length - caret;
    newEnd = caret;
  }
  while (start < oldEnd && start < newEnd && prev[start] === next[start]) start++;
  while (oldEnd > start && newEnd > start && prev[oldEnd - 1] === next[newEnd - 1]) {
    oldEnd--;
    newEnd--;
  }
  const from = sourceOffset(source, start);
  const to = sourceOffset(source, oldEnd);
  const newline = /\r\n|\r|\n/g;
  newline.lastIndex = from;
  const ending = newline.exec(source)?.[0] ?? source.match(/(?:\r\n|[\r\n])(?=[^\r\n]*$)/)?.[0] ?? "\n";
  return source.slice(0, from) + next.slice(start, newEnd).replace(/\n/g, ending) + source.slice(to);
}

export interface TextAnchor {
  byte_start: number;
  byte_end: number;
  quote: string;
  prefix: string;
  suffix: string;
}

function insideSurrogate(source: string, offset: number): boolean {
  const code = source.charCodeAt(offset);
  return code >= 0xdc00 && code <= 0xdfff;
}

export function anchorSelection(source: string, start: number, end: number): TextAnchor | null {
  const from = sourceOffset(source, start);
  const to = sourceOffset(source, end);
  if (from >= to || insideSurrogate(source, from) || insideSurrogate(source, to)) return null;
  const quote = source.slice(from, to);
  if (quote.length > 4096) return null;
  const size = encoder.encode(quote).length;
  if (size > 4096) return null;
  let before = Math.max(0, from - 64);
  let after = Math.min(source.length, to + 64);
  if (insideSurrogate(source, before)) before++;
  if (insideSurrogate(source, after)) after--;
  const byteStart = encoder.encode(source.slice(0, from)).length;
  return { byte_start: byteStart, byte_end: byteStart + size, quote,
    prefix: source.slice(before, from), suffix: source.slice(to, after) };
}

// Sparse checkpoints keep a drawer of anchors near the end of a large document
// from decoding the entire prefix for each comment.
export function indexUtf8(source: string) {
  const points = [{ byte: 0, offset: 0, editor: 0 }];
  function width(at: number): number {
    const code = source.codePointAt(at)!;
    return code < 0x80 ? 1 : code < 0x800 ? 2 : code < 0x10000 ? 3 : 4;
  }
  const hidden = (i: number) => (i === 0 && source.charCodeAt(i) === 0xfeff) ||
    (source.charCodeAt(i) === 10 && source.charCodeAt(i - 1) === 13);
  let total = 0, editor = 0;
  for (let i = 0; i < source.length;) {
    const n = width(i);
    const units = n === 4 ? 2 : 1;
    total += n;
    if (!hidden(i)) editor += units;
    i += units;
    if (i - points[points.length - 1].offset >= 2048) points.push({ byte: total, offset: i, editor });
  }
  function checkpoint(key: "offset" | "byte", target: number) {
    let lo = 0, hi = points.length;
    while (lo + 1 < hi) {
      const mid = (lo + hi) >>> 1;
      if (points[mid][key] <= target) lo = mid;
      else hi = mid;
    }
    return points[lo];
  }
  return {
    sourceAt(byte: number): number {
      if (!Number.isSafeInteger(byte) || byte < 0 || byte > total) return -1;
      let { byte: pos, offset } = checkpoint("byte", byte);
      while (pos < byte) {
        const n = width(offset);
        pos += n;
        offset += n === 4 ? 2 : 1;
      }
      return pos === byte ? offset : -1;
    },
    editorAt(target: number): number {
      let { offset, editor } = checkpoint("offset", target);
      for (; offset < target; offset++) if (!hidden(offset)) editor++;
      return editor;
    },
  };
}

export function locateAnchor(source: string, anchor: TextAnchor, offsets: ReturnType<typeof indexUtf8>, original: boolean): [number, number] | null {
  const { quote, prefix = "", suffix = "" } = anchor;
  let at: number;
  if (original) {
    at = offsets.sourceAt(anchor.byte_start);
    const end = offsets.sourceAt(anchor.byte_end);
    if (at < 0 || end !== at + quote.length || !source.startsWith(quote, at)) return null;
  } else {
    const unique = (needle: string) => {
      if (!needle) return -1;
      const first = source.indexOf(needle);
      return first >= 0 && source.indexOf(needle, first + 1) < 0 ? first : -1;
    };
    const both = unique(prefix + quote + suffix);
    if (both >= 0) at = both + prefix.length;
    else {
      if (!quote) return null;
      const before = prefix ? unique(prefix + quote) : -1;
      const after = suffix ? unique(quote + suffix) : -1;
      if (before >= 0 && after >= 0 && before + prefix.length !== after) return null;
      at = before >= 0 ? before + prefix.length : after >= 0 ? after : unique(quote);
      if (at < 0) return null;
    }
  }
  return [offsets.editorAt(at), offsets.editorAt(at + quote.length)];
}

export interface LineEdit { start: number; end: number; lines: string[] }
function linesOf(source: string): string[] | null {
  if (source.length > 2 * 1024 * 1024) return null;
  const lines: string[] = [];
  const endings = /\r\n|\r|\n/g;
  let start = 0;
  for (let end = endings.exec(source); end; end = endings.exec(source)) {
    if (lines.length >= 65535) return null;
    lines.push(source.slice(start, endings.lastIndex));
    start = endings.lastIndex;
  }
  if (start < source.length) lines.push(source.slice(start));
  return lines;
}

export function lineChanges(original: string, changed: string) {
  const baseLines = linesOf(original);
  const base = baseLines ?? [original];
  const other = baseLines && linesOf(changed);
  if (!other) {
    const edits = original === changed ? [] : [{ start: 0, end: base.length, lines: [changed] }];
    return { base, edits, coarse: true };
  }
  let start = 0, aEnd = base.length, bEnd = other.length;
  while (start < aEnd && start < bEnd && base[start] === other[start]) start++;
  while (aEnd > start && bEnd > start && base[aEnd - 1] === other[bEnd - 1]) { aEnd--; bEnd--; }
  const edits: LineEdit[] = [];
  const stride = bEnd - start + 1;
  const cells = (aEnd - start + 1) * stride;
  if (aEnd === start || bEnd === start || cells > 1_000_000) {
    // For large dissimilar regions show a single exact replacement. Avoid a quadratic allocation.
    if (aEnd !== start || bEnd !== start) edits.push({ start, end: aEnd, lines: other.slice(start, bEnd) });
  } else {
    const lcs = new Uint32Array(cells);
    for (let i = aEnd - 1; i >= start; i--) {
      for (let j = bEnd - 1; j >= start; j--) {
        const k = (i - start) * stride + j - start;
        lcs[k] = base[i] === other[j] ? 1 + lcs[k + stride + 1] : Math.max(lcs[k + 1], lcs[k + stride]);
      }
    }
    let i = start, j = start;
    while (i < aEnd || j < bEnd) {
      if (i < aEnd && j < bEnd && base[i] === other[j]) { i++; j++; continue; }
      const from = i, insert = j;
      while ((i < aEnd || j < bEnd) && !(i < aEnd && j < bEnd && base[i] === other[j])) {
        const k = (i - start) * stride + j - start;
        if (j < bEnd && (i === aEnd || lcs[k + 1] > lcs[k + stride])) j++;
        else i++;
      }
      edits.push({ start: from, end: i, lines: other.slice(insert, j) });
    }
  }
  return { base, edits, coarse: cells > 1_000_000 };
}

export function mergeLineChanges(base: string[], left: LineEdit[], right: LineEdit[]): string | null {
  const chunks: string[] = [];
  let pos = 0, i = 0, j = 0;
  while (i < left.length || j < right.length) {
    const a = left[i], b = right[j];
    let edit: LineEdit;
    if (a && b && (a.start === b.start || (a.start < b.end && b.start < a.end))) {
      if (a.start !== b.start || a.end !== b.end || a.lines.length !== b.lines.length || a.lines.some((line, k) => line !== b.lines[k])) return null;
      edit = a; i++; j++;
    } else if (a && (!b || a.start < b.start)) { edit = a; i++; }
    else { edit = b; j++; }
    chunks.push(base.slice(pos, edit.start).join(""), edit.lines.join(""));
    pos = edit.end;
  }
  chunks.push(base.slice(pos).join(""));
  return chunks.join("");
}
