import type { Mark, Node as PMNode } from "prosemirror-model";
import type { BlockView } from "../types.ts";
import { notionSchema as S } from "./schema.ts";

export interface SubBlockPayload {
  id?: string | null;
  kind: string;
  title: string;
  props: Record<string, unknown>;
  blob_hash?: string | null;
  vfs_path?: string | null;
}

const CALLOUT_ICONS = ["💡", "📌", "⚠️", "ℹ️", "✅", "🔥", "📝"];

/** Parse inline Markdown (`**bold**`, `*italic*`, `` `code` ``, `~~strike~~`, `[label](href)`, soft `\n`) into ProseMirror inline nodes. */
export function parseInlineMarkdown(raw: string): PMNode[] {
  if (!raw) return [];
  const out: PMNode[] = [];
  const pushText = (txt: string, activeMarks: readonly Mark[] = []) => {
    if (!txt) return;
    const lines = txt.split("\n");
    for (let i = 0; i < lines.length; i++) {
      if (lines[i]) out.push(S.text(lines[i], activeMarks));
      if (i < lines.length - 1) out.push(S.nodes.hard_break.create());
    }
  };

  // Tokenize inline markdown left-to-right safely
  const re =
    /(`[^`\n]+`)|(\*\*[^*\n]+?\*\*)|(__[^_\n]+?__)|(~~[^~\n]+?~~)|(\*[^*\n]+?\*)|(_[^_\n]+?_)|(\[([^\]\n]+)\]\(([^)\s]+)\))/g;
  let last = 0;
  let m: RegExpExecArray | null;
  while ((m = re.exec(raw)) !== null) {
    if (m.index > last) {
      pushText(raw.slice(last, m.index));
    }
    if (m[1]) {
      pushText(m[1].slice(1, -1), [S.marks.code.create()]);
    } else if (m[2] || m[3]) {
      const inner = (m[2] || m[3]).slice(2, -2);
      pushText(inner, [S.marks.strong.create()]);
    } else if (m[4]) {
      pushText(m[4].slice(2, -2), [S.marks.strike.create()]);
    } else if (m[5] || m[6]) {
      const inner = (m[5] || m[6]).slice(1, -1);
      pushText(inner, [S.marks.em.create()]);
    } else if (m[7]) {
      const label = m[8] || "";
      const href = m[9] || "";
      if (/^(https?:|mailto:|\/|#|block:\/\/|vfs:\/\/|nodefs:\/\/)/i.test(href)) {
        pushText(label, [S.marks.link.create({ href })]);
      } else {
        pushText(m[7]);
      }
    }
    last = m.index + m[0].length;
  }
  if (last < raw.length) {
    pushText(raw.slice(last));
  }
  return out;
}

/** Serialize ProseMirror inline children back into clean Markdown text. */
export function serializeInlineMarkdown(parent: PMNode): string {
  let out = "";
  parent.forEach((child) => {
    if (child.type === S.nodes.hard_break) {
      out += "\n";
      return;
    }
    if (!child.isText) return;
    let chunk = child.text || "";
    const hasCode = child.marks.some((mk) => mk.type === S.marks.code);
    const hasStrong = child.marks.some((mk) => mk.type === S.marks.strong);
    const hasEm = child.marks.some((mk) => mk.type === S.marks.em);
    const hasStrike = child.marks.some((mk) => mk.type === S.marks.strike);
    const linkMark = child.marks.find((mk) => mk.type === S.marks.link);

    if (hasCode) {
      chunk = `\`${chunk}\``;
    } else {
      if (hasStrong) chunk = `**${chunk}**`;
      if (hasEm) chunk = `*${chunk}*`;
      if (hasStrike) chunk = `~~${chunk}~~`;
    }
    if (linkMark && linkMark.attrs.href) {
      chunk = `[${chunk}](${linkMark.attrs.href})`;
    }
    out += chunk;
  });
  return out;
}

function makeParagraph(text: string, blockId?: string | null): PMNode {
  const inline = parseInlineMarkdown(text);
  return S.nodes.paragraph.create(blockId ? { blockId } : null, inline);
}

/** Hydrate a ProseMirror `doc` directly from SQLite `blocks` children rows. */
export function childrenToPmDoc(children: BlockView[], fallbackMd?: string | null): PMNode {
  if (!children || children.length === 0) {
    return markdownToPmDoc(fallbackMd || "");
  }
  const blocks: PMNode[] = [];
  let i = 0;

  while (i < children.length) {
    const b = children[i];
    const p = b.props || {};
    const text = typeof p.text === "string" ? p.text : "";

    if (b.kind === "heading") {
      const rawLvl = typeof p.level === "number" ? p.level : 2;
      const level = Math.min(3, Math.max(1, rawLvl));
      blocks.push(S.nodes.heading.create({ level, blockId: b.id }, parseInlineMarkdown(text)));
      i += 1;
      continue;
    }

    if (b.kind === "todo") {
      const items: PMNode[] = [];
      while (i < children.length && children[i].kind === "todo") {
        const tb = children[i];
        const tp = tb.props || {};
        const tText = typeof tp.text === "string" ? tp.text : "";
        items.push(
          S.nodes.task_item.create({ checked: Boolean(tp.checked), blockId: tb.id }, [makeParagraph(tText)])
        );
        i += 1;
      }
      blocks.push(S.nodes.task_list.create(null, items));
      continue;
    }

    if (b.kind === "list_item") {
      const style = p.style === "numbered" ? "numbered" : "bullet";
      const items: PMNode[] = [];
      while (
        i < children.length &&
        children[i].kind === "list_item" &&
        (children[i].props?.style === "numbered" ? "numbered" : "bullet") === style
      ) {
        const lb = children[i];
        const lp = lb.props || {};
        const lText = typeof lp.text === "string" ? lp.text : "";
        items.push(S.nodes.list_item.create({ blockId: lb.id }, [makeParagraph(lText)]));
        i += 1;
      }
      blocks.push(
        style === "numbered"
          ? S.nodes.ordered_list.create({ order: 1 }, items)
          : S.nodes.bullet_list.create(null, items)
      );
      continue;
    }

    if (b.kind === "quote") {
      const paras = text.split("\n\n").map((seg) => makeParagraph(seg));
      blocks.push(
        S.nodes.blockquote.create({ blockId: b.id }, paras.length ? paras : [makeParagraph("")])
      );
      i += 1;
      continue;
    }

    if (b.kind === "callout") {
      const icon = typeof p.icon === "string" && p.icon ? p.icon : "💡";
      const paras = text.split("\n\n").map((seg) => makeParagraph(seg));
      blocks.push(
        S.nodes.callout.create({ icon, blockId: b.id }, paras.length ? paras : [makeParagraph("")])
      );
      i += 1;
      continue;
    }

    if (b.kind === "code") {
      const language = typeof p.language === "string" ? p.language : "";
      blocks.push(
        S.nodes.code_block.create({ language, blockId: b.id }, text ? [S.text(text)] : [])
      );
      i += 1;
      continue;
    }

    if (b.kind === "divider") {
      blocks.push(S.nodes.horizontal_rule.create({ blockId: b.id }));
      i += 1;
      continue;
    }

    if (b.kind === "embed" || b.kind === "file") {
      let uri = typeof p.uri === "string" ? p.uri : "";
      const caption =
        typeof p.caption === "string"
          ? p.caption
          : typeof p.filename === "string"
            ? p.filename
            : b.title || "";
      if (!uri) {
        uri = b.vfs_path
          ? `vfs://${b.vfs_path}`
          : b.blob_hash
            ? `blob://${b.blob_hash}`
            : `block://${b.id}`;
      }
      blocks.push(
        S.nodes.embed.create({
          uri,
          caption,
          vfsPath: b.vfs_path ?? null,
          blobHash: b.blob_hash ?? null,
          blockId: b.id,
        })
      );
      i += 1;
      continue;
    }

    blocks.push(makeParagraph(text, b.id));
    i += 1;
  }

  return S.nodes.doc.create(null, blocks.length > 0 ? blocks : [S.nodes.paragraph.create()]);
}

/** Parse Markdown string into a ProseMirror `doc`. */
export function markdownToPmDoc(md: string): PMNode {
  const src = (md || "").replace(/\r\n/g, "\n");
  if (!src.trim()) return S.nodes.doc.create(null, [S.nodes.paragraph.create()]);
  const lines = src.split("\n");
  const blocks: PMNode[] = [];
  let i = 0;

  while (i < lines.length) {
    const line = lines[i];
    const trimmed = line.trim();
    if (!trimmed) {
      i += 1;
      continue;
    }

    // Fenced code block
    if (trimmed.startsWith("```")) {
      const language = trimmed.slice(3).trim();
      const body: string[] = [];
      i += 1;
      while (i < lines.length && !lines[i].trim().startsWith("```")) {
        body.push(lines[i]);
        i += 1;
      }
      if (i < lines.length) i += 1;
      const codeTxt = body.join("\n");
      blocks.push(S.nodes.code_block.create({ language }, codeTxt ? [S.text(codeTxt)] : []));
      continue;
    }

    // Horizontal rule
    if (trimmed === "---" || trimmed === "***" || trimmed === "___") {
      blocks.push(S.nodes.horizontal_rule.create());
      i += 1;
      continue;
    }

    // Heading
    const hm = /^(#{1,6})\s+(.*)$/.exec(trimmed);
    if (hm) {
      const level = Math.min(3, Math.max(1, hm[1].length));
      blocks.push(S.nodes.heading.create({ level }, parseInlineMarkdown(hm[2].trim())));
      i += 1;
      continue;
    }

    // Standalone embed: ![caption](uri)
    const em = /^!\[([^\]]*)\]\(([^)\s]+)\)$/.exec(trimmed);
    if (em) {
      const caption = em[1];
      const uri = em[2].trim();
      const vfsPath = uri.startsWith("vfs://") ? uri.slice("vfs://".length).split(/[?#]/)[0] : null;
      const blobHash = uri.startsWith("blob://")
        ? uri.slice("blob://".length).split(/[?#]/)[0].replace(/^blake3_/, "")
        : null;
      blocks.push(S.nodes.embed.create({ uri, caption, vfsPath, blobHash }));
      i += 1;
      continue;
    }

    // Task list
    if (/^[-*]\s+\[[ xX]\]\s*/.test(trimmed)) {
      const items: PMNode[] = [];
      while (i < lines.length) {
        const tm = /^[-*]\s+\[([ xX])\]\s*(.*)$/.exec(lines[i].trim());
        if (!tm) break;
        items.push(
          S.nodes.task_item.create({ checked: tm[1].toLowerCase() === "x" }, [makeParagraph(tm[2])])
        );
        i += 1;
      }
      blocks.push(S.nodes.task_list.create(null, items));
      continue;
    }

    // Bullet list
    if (/^[-*]\s+/.test(trimmed)) {
      const items: PMNode[] = [];
      while (i < lines.length) {
        const lm = /^[-*]\s+(.*)$/.exec(lines[i].trim());
        if (!lm || /^\[[ xX]\]/.test(lm[1])) break;
        items.push(S.nodes.list_item.create(null, [makeParagraph(lm[1])]));
        i += 1;
      }
      blocks.push(S.nodes.bullet_list.create(null, items));
      continue;
    }

    // Ordered list
    if (/^\d+\.\s+/.test(trimmed)) {
      const items: PMNode[] = [];
      while (i < lines.length) {
        const om = /^\d+\.\s+(.*)$/.exec(lines[i].trim());
        if (!om) break;
        items.push(S.nodes.list_item.create(null, [makeParagraph(om[1])]));
        i += 1;
      }
      blocks.push(S.nodes.ordered_list.create({ order: 1 }, items));
      continue;
    }

    // Blockquote / Callout
    if (trimmed.startsWith("> ") || trimmed === ">") {
      const qLines: string[] = [trimmed.startsWith("> ") ? trimmed.slice(2) : ""];
      i += 1;
      while (i < lines.length && (lines[i].trim().startsWith("> ") || lines[i].trim() === ">")) {
        const t = lines[i].trim();
        qLines.push(t.startsWith("> ") ? t.slice(2) : "");
        i += 1;
      }
      const first = qLines[0] || "";
      const matchedIcon = CALLOUT_ICONS.find((ic) => first.startsWith(`${ic} `));
      if (matchedIcon) {
        qLines[0] = first.slice(matchedIcon.length + 1);
        blocks.push(S.nodes.callout.create({ icon: matchedIcon }, [makeParagraph(qLines.join("\n"))]));
      } else {
        blocks.push(S.nodes.blockquote.create(null, [makeParagraph(qLines.join("\n"))]));
      }
      continue;
    }

    // Paragraph (consecutive plain lines)
    const para: string[] = [line];
    i += 1;
    while (i < lines.length) {
      const nxt = lines[i].trim();
      if (
        !nxt ||
        nxt.startsWith("```") ||
        nxt === "---" ||
        nxt === "***" ||
        nxt === "___" ||
        /^#{1,6}\s+/.test(nxt) ||
        /^!\[[^\]]*\]\([^)\s]+\)$/.test(nxt) ||
        /^[-*]\s+/.test(nxt) ||
        /^\d+\.\s+/.test(nxt) ||
        nxt.startsWith("> ")
      ) {
        break;
      }
      para.push(lines[i]);
      i += 1;
    }
    blocks.push(makeParagraph(para.join("\n")));
  }

  return S.nodes.doc.create(null, blocks.length > 0 ? blocks : [S.nodes.paragraph.create()]);
}

function flattenBlockText(container: PMNode): string {
  const chunks: string[] = [];
  container.forEach((child) => {
    if (child.type === S.nodes.paragraph || child.type === S.nodes.heading) {
      chunks.push(serializeInlineMarkdown(child));
    } else if (child.type === S.nodes.code_block) {
      chunks.push(child.textContent);
    } else if (child.childCount > 0) {
      chunks.push(flattenBlockText(child));
    }
  });
  return chunks.join("\n");
}

/** Serialize ProseMirror `doc` back to backend `SubBlockSpec[]` for lossless `PATCH /blocks/{id}`. */
export function pmDocToSubBlocks(doc: PMNode): SubBlockPayload[] {
  const out: SubBlockPayload[] = [];
  const usedIds = new Set<string>();
  const claimId = (raw: unknown): string | undefined => {
    if (typeof raw !== "string" || !raw.startsWith("blk_")) return undefined;
    if (usedIds.has(raw)) return undefined;
    usedIds.add(raw);
    return raw;
  };
  const pushListItems = (listNode: PMNode, style: "bullet" | "numbered", depth = 0) => {
    const indent = "  ".repeat(depth);
    listNode.forEach((item) => {
      let mainText = "";
      const nestedLists: Array<{ node: PMNode; style: "bullet" | "numbered" | "todo" }> = [];
      item.forEach((child) => {
        if (child.type === S.nodes.paragraph) {
          mainText = mainText ? `${mainText}\n${serializeInlineMarkdown(child)}` : serializeInlineMarkdown(child);
        } else if (child.type === S.nodes.bullet_list) {
          nestedLists.push({ node: child, style: "bullet" });
        } else if (child.type === S.nodes.ordered_list) {
          nestedLists.push({ node: child, style: "numbered" });
        } else if (child.type === S.nodes.task_list) {
          nestedLists.push({ node: child, style: "todo" });
        } else {
          const extra = flattenBlockText(child);
          if (extra) mainText = mainText ? `${mainText}\n${extra}` : extra;
        }
      });
      const id = claimId(item.attrs.blockId);
      out.push({
        ...(id ? { id } : {}),
        kind: "list_item",
        title: "",
        props: { style, text: `${indent}${mainText}` },
      });
      for (const nl of nestedLists) {
        if (nl.style === "todo") pushTaskItems(nl.node, depth + 1);
        else pushListItems(nl.node, nl.style, depth + 1);
      }
    });
  };

  const pushTaskItems = (listNode: PMNode, depth = 0) => {
    const indent = "  ".repeat(depth);
    listNode.forEach((item) => {
      let mainText = "";
      const nested: PMNode[] = [];
      item.forEach((child) => {
        if (child.type === S.nodes.paragraph) {
          mainText = mainText ? `${mainText}\n${serializeInlineMarkdown(child)}` : serializeInlineMarkdown(child);
        } else if (child.type === S.nodes.task_list) {
          nested.push(child);
        }
      });
      const id = claimId(item.attrs.blockId);
      out.push({
        ...(id ? { id } : {}),
        kind: "todo",
        title: "",
        props: { checked: Boolean(item.attrs.checked), text: `${indent}${mainText}` },
      });
      for (const n of nested) pushTaskItems(n, depth + 1);
    });
  };

  doc.forEach((node) => {
    const id = claimId(node.attrs?.blockId);
    switch (node.type) {
      case S.nodes.heading:
        out.push({
          ...(id ? { id } : {}),
          kind: "heading",
          title: "",
          props: { level: node.attrs.level || 2, text: serializeInlineMarkdown(node) },
        });
        break;
      case S.nodes.bullet_list:
        pushListItems(node, "bullet");
        break;
      case S.nodes.ordered_list:
        pushListItems(node, "numbered");
        break;
      case S.nodes.task_list:
        pushTaskItems(node);
        break;
      case S.nodes.blockquote:
        out.push({
          ...(id ? { id } : {}),
          kind: "quote",
          title: "",
          props: { text: flattenBlockText(node) },
        });
        break;
      case S.nodes.callout:
        out.push({
          ...(id ? { id } : {}),
          kind: "callout",
          title: "",
          props: { icon: node.attrs.icon || "💡", text: flattenBlockText(node) },
        });
        break;
      case S.nodes.code_block:
        out.push({
          ...(id ? { id } : {}),
          kind: "code",
          title: "",
          props: { language: node.attrs.language || "", text: node.textContent },
        });
        break;
      case S.nodes.horizontal_rule:
        out.push({ ...(id ? { id } : {}), kind: "divider", title: "", props: {} });
        break;
      case S.nodes.embed: {
        const uri = String(node.attrs.uri || "").trim();
        if (!uri) break;
        const caption = String(node.attrs.caption || "").trim();
        const vfsPath =
          node.attrs.vfsPath ??
          (uri.startsWith("vfs://") ? uri.slice("vfs://".length).split(/[?#]/)[0] : null);
        const blobHash =
          node.attrs.blobHash ??
          (uri.startsWith("blob://")
            ? uri.slice("blob://".length).split(/[?#]/)[0].replace(/^blake3_/, "")
            : null);
        out.push({
          ...(id ? { id } : {}),
          kind: "embed",
          title: caption,
          props: { caption, uri },
          vfs_path: vfsPath,
          blob_hash: blobHash,
        });
        break;
      }
      case S.nodes.paragraph: {
        const text = serializeInlineMarkdown(node);
        // Preserve empty paragraphs inside multi-block docs so intentional blank lines survive save/reload
        if (text.length > 0 || doc.childCount > 1) {
          out.push({ ...(id ? { id } : {}), kind: "paragraph", title: "", props: { text } });
        }
        break;
      }
    }
  });
  return out;
}

/** Serialize ProseMirror `doc` back to clean Markdown. */
export function pmDocToMarkdown(doc: PMNode): string {
  const parts: string[] = [];

  const serializeList = (listNode: PMNode, ordered: boolean, depth = 0): string => {
    const lines: string[] = [];
    const pad = "  ".repeat(depth);
    let idx = Number(listNode.attrs.order) || 1;
    listNode.forEach((item) => {
      const marker = ordered ? `${idx}. ` : "- ";
      idx += 1;
      let firstLine = true;
      item.forEach((child) => {
        if (child.type === S.nodes.paragraph) {
          const t = serializeInlineMarkdown(child);
          lines.push(firstLine ? `${pad}${marker}${t}` : `${pad}  ${t}`);
          firstLine = false;
        } else if (child.type === S.nodes.bullet_list) {
          lines.push(serializeList(child, false, depth + 1));
        } else if (child.type === S.nodes.ordered_list) {
          lines.push(serializeList(child, true, depth + 1));
        } else if (child.type === S.nodes.task_list) {
          lines.push(serializeTaskList(child, depth + 1));
        }
      });
    });
    return lines.join("\n");
  };

  const serializeTaskList = (listNode: PMNode, depth = 0): string => {
    const lines: string[] = [];
    const pad = "  ".repeat(depth);
    listNode.forEach((item) => {
      const box = item.attrs.checked ? "[x]" : "[ ]";
      let firstLine = true;
      item.forEach((child) => {
        if (child.type === S.nodes.paragraph) {
          const t = serializeInlineMarkdown(child);
          lines.push(firstLine ? `${pad}- ${box} ${t}` : `${pad}  ${t}`);
          firstLine = false;
        } else if (child.type === S.nodes.task_list) {
          lines.push(serializeTaskList(child, depth + 1));
        }
      });
    });
    return lines.join("\n");
  };

  doc.forEach((node) => {
    switch (node.type) {
      case S.nodes.heading:
        parts.push(`${"#".repeat(node.attrs.level || 2)} ${serializeInlineMarkdown(node)}`);
        break;
      case S.nodes.bullet_list:
        parts.push(serializeList(node, false));
        break;
      case S.nodes.ordered_list:
        parts.push(serializeList(node, true));
        break;
      case S.nodes.task_list:
        parts.push(serializeTaskList(node));
        break;
      case S.nodes.blockquote:
        parts.push(
          flattenBlockText(node)
            .split("\n")
            .map((l) => `> ${l}`)
            .join("\n")
        );
        break;
      case S.nodes.callout: {
        const icon = node.attrs.icon || "💡";
        const lines = flattenBlockText(node).split("\n");
        parts.push(lines.map((l, idx) => (idx === 0 ? `> ${icon} ${l}` : `> ${l}`)).join("\n"));
        break;
      }
      case S.nodes.code_block:
        parts.push(`\`\`\`${node.attrs.language || ""}\n${node.textContent}\n\`\`\``);
        break;
      case S.nodes.horizontal_rule:
        parts.push("---");
        break;
      case S.nodes.embed: {
        const uri = String(node.attrs.uri || "").trim();
        if (!uri) break;
        const cap = String(node.attrs.caption || "").replace(/[\[\]]/g, "");
        parts.push(`![${cap}](${uri})`);
        break;
      }
      case S.nodes.paragraph: {
        const text = serializeInlineMarkdown(node);
        if (text.length > 0) parts.push(text);
        break;
      }
    }
  });
  return parts.join("\n\n");
}

export function normalizeVfsKey(raw: string | null | undefined): string {
  if (!raw) return "";
  const cleaned = raw.trim().replace(/^vfs:\/\//i, "").split(/[?#]/)[0];
  if (!cleaned) return "";
  return cleaned.startsWith("/") ? cleaned : `/${cleaned}`;
}

export function normalizeBlobKey(raw: string | null | undefined): string {
  if (!raw) return "";
  return raw.trim().replace(/^blob:\/\//i, "").split(/[?#]/)[0].replace(/^blake3_/i, "").toLowerCase();
}

/** Collect all normalized `vfs://` paths and `blob://` hashes currently embedded inside a ProseMirror `doc`. */
export function collectEmbeddedRefs(doc: PMNode): { vfsPaths: Set<string>; blobHashes: Set<string> } {
  const vfsPaths = new Set<string>();
  const blobHashes = new Set<string>();
  doc.descendants((node) => {
    if (node.type === S.nodes.embed) {
      const vp = normalizeVfsKey(node.attrs.vfsPath);
      if (vp) vfsPaths.add(vp);
      const bh = normalizeBlobKey(node.attrs.blobHash);
      if (bh) blobHashes.add(bh);
      const uri = String(node.attrs.uri || "");
      if (uri.startsWith("vfs://")) {
        const uvp = normalizeVfsKey(uri);
        if (uvp) vfsPaths.add(uvp);
      } else if (uri.startsWith("blob://")) {
        const ubh = normalizeBlobKey(uri);
        if (ubh) blobHashes.add(ubh);
      }
      const frag = /#blob=([^&?\s]+)/i.exec(uri);
      if (frag) {
        const fbh = normalizeBlobKey(frag[1]);
        if (fbh) blobHashes.add(fbh);
      }
    }
  });
  return { vfsPaths, blobHashes };
}

/** Collect all `vfs://` paths currently embedded inside a ProseMirror `doc`. */
export function collectEmbeddedVfsPaths(doc: PMNode): Set<string> {
  return collectEmbeddedRefs(doc).vfsPaths;
}
