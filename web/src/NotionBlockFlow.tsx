import type { TargetedClipboardEvent, TargetedKeyboardEvent } from "preact";
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "preact/hooks";
import { apiFetch, errorMessage } from "./api.ts";
import { useI18n } from "./i18n.ts";
import { Icon, type IconName } from "./Icons.tsx";
import { Markdown } from "./markdown.tsx";
import type { BlockView, VfsEntryInfo } from "./types.ts";
import { useImeGuard } from "./ui.tsx";

export type FlowBlockKind =
  | "paragraph"
  | "heading"
  | "todo"
  | "list_item"
  | "quote"
  | "callout"
  | "code"
  | "divider"
  | "embed";

export interface FlowBlock {
  id: string;
  kind: FlowBlockKind;
  text: string;
  level?: 1 | 2 | 3;
  checked?: boolean;
  style?: "bullet" | "numbered";
  icon?: string;
  language?: string;
  uri?: string;
  caption?: string;
  vfs_path?: string | null;
  blob_hash?: string | null;
}

export interface SubBlockPayload {
  kind: string;
  title: string;
  props: Record<string, unknown>;
  blob_hash?: string | null;
  vfs_path?: string | null;
}

let nextLocalBlockSeq = 1;
export function genFlowId(): string {
  nextLocalBlockSeq += 1;
  return `fb_${Date.now().toString(36)}_${nextLocalBlockSeq.toString(36)}`;
}

export function newFlowBlock(
  kind: FlowBlockKind = "paragraph",
  partial: Partial<FlowBlock> = {}
): FlowBlock {
  const base: FlowBlock = {
    id: partial.id || genFlowId(),
    kind,
    text: partial.text ?? "",
    ...partial,
  };
  if (kind === "heading" && !base.level) base.level = 2;
  if (kind === "todo" && base.checked === undefined) base.checked = false;
  if (kind === "list_item" && !base.style) base.style = "bullet";
  if (kind === "callout" && !base.icon) base.icon = "💡";
  if (kind === "code" && base.language === undefined) base.language = "";
  return base;
}

/** Hydrate editable Notion flow blocks directly from SQLite `doc` child rows. */
export function childrenToFlowBlocks(children: BlockView[]): FlowBlock[] {
  const out: FlowBlock[] = [];
  for (const b of children) {
    const p = b.props || {};
    const text = typeof p.text === "string" ? p.text : "";
    switch (b.kind) {
      case "heading": {
        const rawLvl = typeof p.level === "number" ? p.level : 2;
        const level = (rawLvl <= 1 ? 1 : rawLvl >= 3 ? 3 : 2) as 1 | 2 | 3;
        out.push({ id: b.id, kind: "heading", text, level });
        break;
      }
      case "todo":
        out.push({ id: b.id, kind: "todo", text, checked: Boolean(p.checked) });
        break;
      case "list_item":
        out.push({
          id: b.id,
          kind: "list_item",
          text,
          style: p.style === "numbered" ? "numbered" : "bullet",
        });
        break;
      case "quote":
        out.push({ id: b.id, kind: "quote", text });
        break;
      case "callout":
        out.push({
          id: b.id,
          kind: "callout",
          text,
          icon: typeof p.icon === "string" && p.icon ? p.icon : "💡",
        });
        break;
      case "code":
        out.push({
          id: b.id,
          kind: "code",
          text,
          language: typeof p.language === "string" ? p.language : "",
        });
        break;
      case "divider":
        out.push({ id: b.id, kind: "divider", text: "" });
        break;
      case "embed": {
        const uri = typeof p.uri === "string" ? p.uri : "";
        const caption = typeof p.caption === "string" ? p.caption : b.title || "";
        out.push({
          id: b.id,
          kind: "embed",
          text: "",
          uri,
          caption,
          vfs_path: b.vfs_path ?? null,
          blob_hash: b.blob_hash ?? null,
        });
        break;
      }
      case "file": {
        const fname =
          typeof p.filename === "string" && p.filename ? p.filename : b.title || "file";
        const uri = b.vfs_path
          ? `vfs://${b.vfs_path}`
          : b.blob_hash
            ? `blob://${b.blob_hash}`
            : `block://${b.id}`;
        out.push({
          id: b.id,
          kind: "embed",
          text: "",
          uri,
          caption: fname,
          vfs_path: b.vfs_path ?? null,
          blob_hash: b.blob_hash ?? null,
        });
        break;
      }
      default:
        out.push({ id: b.id, kind: "paragraph", text });
        break;
    }
  }
  return out.length > 0 ? out : [newFlowBlock("paragraph")];
}

/** Convert editable Notion flow blocks to backend `SubBlockSpec[]` for lossless persistence. */
export function flowBlocksToSubBlocks(blocks: FlowBlock[]): SubBlockPayload[] {
  const out: SubBlockPayload[] = [];
  for (const b of blocks) {
    switch (b.kind) {
      case "heading":
        out.push({
          kind: "heading",
          title: "",
          props: { level: b.level || 2, text: b.text },
        });
        break;
      case "todo":
        out.push({
          kind: "todo",
          title: "",
          props: { checked: Boolean(b.checked), text: b.text },
        });
        break;
      case "list_item":
        out.push({
          kind: "list_item",
          title: "",
          props: { style: b.style === "numbered" ? "numbered" : "bullet", text: b.text },
        });
        break;
      case "quote":
        out.push({ kind: "quote", title: "", props: { text: b.text } });
        break;
      case "callout":
        out.push({
          kind: "callout",
          title: "",
          props: { icon: b.icon || "💡", text: b.text },
        });
        break;
      case "code":
        out.push({
          kind: "code",
          title: "",
          props: { language: b.language || "", text: b.text },
        });
        break;
      case "divider":
        out.push({ kind: "divider", title: "", props: {} });
        break;
      case "embed": {
        const uri = (b.uri || "").trim();
        if (!uri) break;
        const caption = (b.caption || "").trim();
        const vfsPath =
          b.vfs_path ??
          (uri.startsWith("vfs://") ? uri.slice("vfs://".length).split(/[?#]/)[0] : null);
        const blobHash =
          b.blob_hash ??
          (uri.startsWith("blob://")
            ? uri.slice("blob://".length).split(/[?#]/)[0].replace(/^blake3_/, "")
            : null);
        out.push({
          kind: "embed",
          title: caption,
          props: { caption, uri },
          vfs_path: vfsPath,
          blob_hash: blobHash,
        });
        break;
      }
      default: {
        // Keep non-empty paragraphs (or preserve single trailing blank paragraph only if doc has more blocks? Drop pure empty trailing blocks)
        if (b.text.length > 0) {
          out.push({ kind: "paragraph", title: "", props: { text: b.text } });
        }
        break;
      }
    }
  }
  return out;
}

/** Parse Markdown into ordered Notion FlowBlocks (mirrors backend `parse_markdown_to_sub_blocks`). */
export function markdownToFlowBlocks(md: string): FlowBlock[] {
  const src = (md || "").replace(/\r\n/g, "\n");
  if (!src.trim()) return [newFlowBlock("paragraph")];
  const lines = src.split("\n");
  const out: FlowBlock[] = [];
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
      const lang = trimmed.slice(3).trim();
      const body: string[] = [];
      i += 1;
      while (i < lines.length && !lines[i].trim().startsWith("```")) {
        body.push(lines[i]);
        i += 1;
      }
      if (i < lines.length) i += 1;
      out.push(newFlowBlock("code", { language: lang, text: body.join("\n") }));
      continue;
    }

    // Divider
    if (trimmed === "---" || trimmed === "***" || trimmed === "___") {
      out.push(newFlowBlock("divider"));
      i += 1;
      continue;
    }

    // Heading
    const hm = /^(#{1,6})\s+(.*)$/.exec(trimmed);
    if (hm) {
      const level = Math.min(3, Math.max(1, hm[1].length)) as 1 | 2 | 3;
      out.push(newFlowBlock("heading", { level, text: hm[2].trim() }));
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
      out.push(
        newFlowBlock("embed", {
          caption,
          uri,
          vfs_path: vfsPath,
          blob_hash: blobHash,
        })
      );
      i += 1;
      continue;
    }

    // Todo
    const todoOpen = /^[-*]\s+\[\s\]\s*(.*)$/.exec(trimmed);
    if (todoOpen) {
      out.push(newFlowBlock("todo", { checked: false, text: todoOpen[1] }));
      i += 1;
      continue;
    }
    const todoDone = /^[-*]\s+\[[xX]\]\s*(.*)$/.exec(trimmed);
    if (todoDone) {
      out.push(newFlowBlock("todo", { checked: true, text: todoDone[1] }));
      i += 1;
      continue;
    }

    // Unordered list
    const ul = /^[-*]\s+(.*)$/.exec(trimmed);
    if (ul) {
      out.push(newFlowBlock("list_item", { style: "bullet", text: ul[1] }));
      i += 1;
      continue;
    }

    // Ordered list
    const ol = /^\d+\.\s+(.*)$/.exec(trimmed);
    if (ol) {
      out.push(newFlowBlock("list_item", { style: "numbered", text: ol[1] }));
      i += 1;
      continue;
    }

    // Blockquote / Callout
    if (trimmed.startsWith("> ")) {
      const qLines: string[] = [trimmed.slice(2)];
      i += 1;
      while (i < lines.length && lines[i].trim().startsWith("> ")) {
        qLines.push(lines[i].trim().slice(2));
        i += 1;
      }
      const first = qLines[0] || "";
      const calloutIcons = ["💡", "⚠️", "ℹ️", "📌", "✅", "🔥", "📝"];
      const matchedIcon = calloutIcons.find((ic) => first.startsWith(`${ic} `));
      if (matchedIcon) {
        qLines[0] = first.slice(matchedIcon.length + 1);
        out.push(newFlowBlock("callout", { icon: matchedIcon, text: qLines.join("\n") }));
      } else {
        out.push(newFlowBlock("quote", { text: qLines.join("\n") }));
      }
      continue;
    }

    // Paragraph (consecutive non-special lines)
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
    out.push(newFlowBlock("paragraph", { text: para.join("\n") }));
  }

  return out.length > 0 ? out : [newFlowBlock("paragraph")];
}

/** Serialize ordered Notion FlowBlocks cleanly back into Markdown. */
export function flowBlocksToMarkdown(blocks: FlowBlock[]): string {
  const parts: string[] = [];
  let numIdx = 0;
  for (const b of blocks) {
    if (b.kind === "list_item" && b.style === "numbered") {
      numIdx += 1;
    } else {
      numIdx = 0;
    }
    switch (b.kind) {
      case "heading": {
        const hashes = "#".repeat(b.level || 2);
        parts.push(`${hashes} ${b.text}`);
        break;
      }
      case "todo":
        parts.push(`- [${b.checked ? "x" : " "}] ${b.text}`);
        break;
      case "list_item":
        parts.push(b.style === "numbered" ? `${numIdx}. ${b.text}` : `- ${b.text}`);
        break;
      case "quote":
        parts.push(
          (b.text || "")
            .split("\n")
            .map((l) => `> ${l}`)
            .join("\n")
        );
        break;
      case "callout": {
        const lines = (b.text || "").split("\n");
        const icon = b.icon || "💡";
        parts.push(
          lines.map((l, idx) => (idx === 0 ? `> ${icon} ${l}` : `> ${l}`)).join("\n")
        );
        break;
      }
      case "code":
        parts.push(`\`\`\`${b.language || ""}\n${b.text}\n\`\`\``);
        break;
      case "divider":
        parts.push("---");
        break;
      case "embed": {
        const uri = (b.uri || "").trim();
        if (!uri) break;
        const cap = (b.caption || "").replace(/[\[\]]/g, "");
        parts.push(`![${cap}](${uri})`);
        break;
      }
      default:
        if (b.text.length > 0) parts.push(b.text);
        break;
    }
  }
  return parts.join("\n\n");
}

interface SlashOption {
  id: string;
  labelZh: string;
  labelEn: string;
  hintZh: string;
  hintEn: string;
  icon: IconName;
  keywords: string;
  kind?: FlowBlockKind;
  level?: 1 | 2 | 3;
  style?: "bullet" | "numbered";
  action?: "upload" | "pick_block" | "pick_vfs";
}

const SLASH_OPTIONS: SlashOption[] = [
  {
    id: "paragraph",
    labelZh: "正文段落",
    labelEn: "Paragraph",
    hintZh: "普通文字块",
    hintEn: "Plain text block",
    icon: "fileText",
    keywords: "text p paragraph 正文 段落",
    kind: "paragraph",
  },
  {
    id: "h1",
    labelZh: "一级标题",
    labelEn: "Heading 1",
    hintZh: "# 大标题",
    hintEn: "# Section title",
    icon: "fileText",
    keywords: "h1 heading title 标题 一级",
    kind: "heading",
    level: 1,
  },
  {
    id: "h2",
    labelZh: "二级标题",
    labelEn: "Heading 2",
    hintZh: "## 中标题",
    hintEn: "## Sub-heading",
    icon: "fileText",
    keywords: "h2 heading subtitle 标题 二级",
    kind: "heading",
    level: 2,
  },
  {
    id: "h3",
    labelZh: "三级标题",
    labelEn: "Heading 3",
    hintZh: "### 小标题",
    hintEn: "### Small heading",
    icon: "fileText",
    keywords: "h3 heading 标题 三级",
    kind: "heading",
    level: 3,
  },
  {
    id: "todo",
    labelZh: "待办事项",
    labelEn: "To-do",
    hintZh: "可勾选复选框",
    hintEn: "Checkable task",
    icon: "checkSquare",
    keywords: "todo checkbox task 待办 复选",
    kind: "todo",
  },
  {
    id: "bullet",
    labelZh: "无序列表",
    labelEn: "Bullet List",
    hintZh: "项目符号条目",
    hintEn: "Bulleted item",
    icon: "listView",
    keywords: "bullet ul list 列表 无序",
    kind: "list_item",
    style: "bullet",
  },
  {
    id: "numbered",
    labelZh: "有序列表",
    labelEn: "Numbered List",
    hintZh: "自动编号条目",
    hintEn: "Numbered item",
    icon: "listView",
    keywords: "number ol list 列表 有序 编号",
    kind: "list_item",
    style: "numbered",
  },
  {
    id: "quote",
    labelZh: "引用块",
    labelEn: "Quote",
    hintZh: "高亮引用段落",
    hintEn: "Quoted text",
    icon: "quote",
    keywords: "quote blockquote 引用",
    kind: "quote",
  },
  {
    id: "callout",
    labelZh: "提示框",
    labelEn: "Callout",
    hintZh: "带图标的重点说明",
    hintEn: "Highlighted note",
    icon: "spark",
    keywords: "callout tip note 提示 高亮",
    kind: "callout",
  },
  {
    id: "code",
    labelZh: "代码块",
    labelEn: "Code Block",
    hintZh: "支持指定语言",
    hintEn: "Monospace code snippet",
    icon: "code",
    keywords: "code snippet 代码",
    kind: "code",
  },
  {
    id: "divider",
    labelZh: "分割线",
    labelEn: "Divider",
    hintZh: "水平分隔区域",
    hintEn: "Horizontal rule",
    icon: "minus",
    keywords: "divider hr line 分割线",
    kind: "divider",
  },
  {
    id: "upload",
    labelZh: "上传图片 / 文件",
    labelEn: "Upload Image / File",
    hintZh: "图片、CSV/TSV、PDF、音视频…",
    hintEn: "Image, CSV/TSV, PDF, media…",
    icon: "upload",
    keywords: "upload image file photo media csv tsv 上传 图片 文件 附件",
    action: "upload",
  },
  {
    id: "pick_block",
    labelZh: "嵌入工作区 Block",
    labelEn: "Embed Block",
    hintZh: "引用已有文档 / 产物 / 表格",
    hintEn: "Reference doc, artifact, or file block",
    icon: "layers",
    keywords: "block embed reference artifact doc 嵌入 块 引用",
    action: "pick_block",
  },
  {
    id: "pick_vfs",
    labelZh: "嵌入 VFS 文件",
    labelEn: "Embed VFS File",
    hintZh: "插入工作区文件实时预览",
    hintEn: "Live preview of a VFS file",
    icon: "folder",
    keywords: "vfs file embed workspace 工作区 文件",
    action: "pick_vfs",
  },
];

const CALLOUT_ICONS = ["💡", "📌", "⚠️", "✅", "🔥", "📝"];

const SUPPORTS_FIELD_SIZING =
  typeof CSS !== "undefined" && typeof CSS.supports === "function" && CSS.supports("field-sizing", "content");

/** Auto-resizing textarea using CSS `field-sizing: content` with JS fallback. */
function AutoGrowArea({
  elRef,
  className,
  value,
  placeholder,
  disabled,
  ariaLabel,
  spellcheck,
  onInput,
  onKeyDown,
  onPaste,
  onSelect,
  onClick,
  onFocus,
  onCompositionStart,
  onCompositionEnd,
}: {
  elRef: (el: HTMLTextAreaElement | null) => void;
  className: string;
  value: string;
  placeholder?: string;
  disabled?: boolean;
  ariaLabel?: string;
  spellcheck?: boolean;
  onInput: (e: Event & { currentTarget: HTMLTextAreaElement }) => void;
  onKeyDown: (e: TargetedKeyboardEvent<HTMLTextAreaElement>) => void;
  onPaste: (e: TargetedClipboardEvent<HTMLTextAreaElement>) => void;
  onSelect?: (e: Event & { currentTarget: HTMLTextAreaElement }) => void;
  onClick?: (e: Event & { currentTarget: HTMLTextAreaElement }) => void;
  onFocus?: () => void;
  onCompositionStart: () => void;
  onCompositionEnd: (e: CompositionEvent) => void;
}) {
  const localRef = useRef<HTMLTextAreaElement | null>(null);

  useLayoutEffect(() => {
    if (SUPPORTS_FIELD_SIZING) return;
    const el = localRef.current;
    if (!el) return;
    el.style.height = "auto";
    el.style.height = `${Math.max(22, el.scrollHeight)}px`;
  }, [value]);

  return (
    <textarea
      ref={(el) => {
        localRef.current = el;
        elRef(el);
      }}
      rows={1}
      class={`nbf-textarea ${className}`}
      value={value}
      placeholder={placeholder}
      disabled={disabled}
      aria-label={ariaLabel}
      spellcheck={spellcheck}
      onCompositionStart={onCompositionStart}
      onCompositionEnd={onCompositionEnd}
      onInput={onInput}
      onKeyDown={onKeyDown}
      onPaste={onPaste}
      onSelect={onSelect}
      onClick={onClick}
      onFocus={onFocus}
    />
  );
}

export interface ComposerMentionSignal {
  blockIdx: number;
  kind: "/" | "@";
  start: number;
  end: number;
  query: string;
}

export interface NotionBlockFlowProps {
  blocks: FlowBlock[];
  onChange: (next: FlowBlock[]) => void;
  mode: "doc" | "composer";
  placeholder?: string;
  disabled?: boolean;
  onSubmit?: () => void;
  onUploadFiles?: (files: File[], insertAfterIdx: number) => Promise<void> | void;
  onRemoveEmbed?: (block: FlowBlock) => void;
  onMentionChange?: (sig: ComposerMentionSignal | null) => void;
  mentionOpen?: boolean;
  onMentionKeyDown?: (e: KeyboardEvent) => boolean;
  focusApiRef?: {
    current: ((idx: number, pos?: "start" | "end" | number) => void) | null;
  };
  openInsertMenuRef?: {
    current: ((idx?: number) => void) | null;
  };
  onToast?: (msg: string, tone?: "default" | "ok" | "danger") => void;
}

function detectComposerMention(
  blockIdx: number,
  text: string,
  caret: number
): ComposerMentionSignal | null {
  const safe = Math.max(0, Math.min(caret, text.length));
  const before = text.slice(0, safe);
  const m = /(?:^|[\s\n])([/@])([^\s\n]*)$/.exec(before);
  if (!m) return null;
  const kind = m[1] as "/" | "@";
  const query = m[2] || "";
  return {
    blockIdx,
    kind,
    start: safe - query.length - 1,
    end: safe,
    query,
  };
}

export function NotionBlockFlow({
  blocks,
  onChange,
  mode,
  placeholder,
  disabled = false,
  onSubmit,
  onUploadFiles,
  onRemoveEmbed,
  onMentionChange,
  mentionOpen = false,
  onMentionKeyDown,
  focusApiRef,
  openInsertMenuRef,
  onToast,
}: NotionBlockFlowProps) {
  const { locale } = useI18n();
  const zh = locale === "zh";
  const ime = useImeGuard();

  const containerRef = useRef<HTMLDivElement>(null);
  const rowRefs = useRef<Map<string, HTMLDivElement>>(new Map());
  const taRefs = useRef<Map<string, HTMLTextAreaElement>>(new Map());
  const uploadInputRef = useRef<HTMLInputElement>(null);
  const uploadTargetIdxRef = useRef<number>(blocks.length - 1);

  const [activeIdx, setActiveIdx] = useState<number>(0);
  const [slashState, setSlashState] = useState<{
    idx: number;
    query: string;
    viaTyping: boolean;
    subPicker: null | "block" | "vfs";
  } | null>(null);
  const [slashCursor, setSlashCursor] = useState(0);
  const [blockMenuIdx, setBlockMenuIdx] = useState<number | null>(null);
  const [pickerBlocks, setPickerBlocks] = useState<BlockView[]>([]);
  const [pickerFiles, setPickerFiles] = useState<VfsEntryInfo[]>([]);
  const [pickerQuery, setPickerQuery] = useState("");
  const [uploadingLocal, setUploadingLocal] = useState(false);

  // Pointer drag-and-drop state (single-axis vertical reorder per Modern Web Guidance)
  const [dragIdx, setDragIdx] = useState<number | null>(null);
  const [dropBeforeIdx, setDropBeforeIdx] = useState<number | null>(null);
  const [liveStatus, setLiveStatus] = useState("");
  const dragPointerRef = useRef<{
    pointerId: number;
    fromIdx: number;
    handleEl: HTMLElement;
  } | null>(null);

  const safeBlocks = blocks.length > 0 ? blocks : [newFlowBlock("paragraph")];

  const focusBlock = useCallback(
    (idx: number, pos: "start" | "end" | number = "end") => {
      const clamped = Math.max(0, Math.min(idx, safeBlocks.length - 1));
      setActiveIdx(clamped);
      const target = safeBlocks[clamped];
      if (!target) return;
      requestAnimationFrame(() => {
        const ta = taRefs.current.get(target.id);
        if (ta) {
          ta.focus({ preventScroll: false });
          const len = ta.value.length;
          const caret =
            pos === "start" ? 0 : pos === "end" ? len : Math.max(0, Math.min(pos, len));
          ta.setSelectionRange(caret, caret);
        } else {
          rowRefs.current.get(target.id)?.focus();
        }
      });
    },
    [safeBlocks]
  );

  useEffect(() => {
    if (focusApiRef) focusApiRef.current = focusBlock;
  }, [focusApiRef, focusBlock]);

  useEffect(() => {
    if (openInsertMenuRef) {
      openInsertMenuRef.current = (idx?: number) => {
        const target = idx !== undefined ? idx : activeIdx;
        setSlashState({
          idx: Math.max(0, Math.min(target, safeBlocks.length - 1)),
          query: "",
          viaTyping: false,
          subPicker: null,
        });
        setSlashCursor(0);
      };
    }
  }, [openInsertMenuRef, activeIdx, safeBlocks.length]);

  // Close menus on outside click
  useEffect(() => {
    if (!slashState && blockMenuIdx === null) return;
    const onDown = (e: MouseEvent) => {
      const target = e.target as HTMLElement | null;
      if (target?.closest(".nbf-slash-pop, .nbf-block-menu")) return;
      setSlashState(null);
      setBlockMenuIdx(null);
    };
    document.addEventListener("mousedown", onDown);
    return () => document.removeEventListener("mousedown", onDown);
  }, [slashState, blockMenuIdx]);

  // Load workspace blocks/files lazily when subPicker opens
  useEffect(() => {
    if (!slashState?.subPicker) return;
    let alive = true;
    setPickerQuery("");
    if (slashState.subPicker === "block") {
      apiFetch<{ blocks?: BlockView[] }>("/blocks?recursive=true")
        .then((res) => {
          if (!alive) return;
          const list = (res.blocks || []).filter(
            (b) =>
              b.kind === "doc" ||
              b.kind === "artifact" ||
              b.kind === "file" ||
              b.kind === "canvas" ||
              b.kind.startsWith("ext:")
          );
          list.sort((a, b) => (b.updated_at || 0) - (a.updated_at || 0));
          setPickerBlocks(list);
        })
        .catch(() => {});
    } else if (slashState.subPicker === "vfs") {
      apiFetch<VfsEntryInfo[] | { entries?: VfsEntryInfo[] }>("/vfs?recursive=true")
        .then((res) => {
          if (!alive) return;
          const list = Array.isArray(res) ? res : res?.entries || [];
          setPickerFiles(list.filter((e) => e.entry_type === "file"));
        })
        .catch(() => {});
    }
    return () => {
      alive = false;
    };
  }, [slashState?.subPicker]);

  const filteredSlashOptions = useMemo(() => {
    if (!slashState) return [];
    const q = slashState.query.trim().toLowerCase();
    if (!q) return SLASH_OPTIONS;
    return SLASH_OPTIONS.filter(
      (opt) =>
        opt.labelZh.toLowerCase().includes(q) ||
        opt.labelEn.toLowerCase().includes(q) ||
        opt.keywords.toLowerCase().includes(q)
    );
  }, [slashState]);

  useEffect(() => {
    setSlashCursor(0);
  }, [slashState?.query, slashState?.idx]);

  const updateAt = useCallback(
    (idx: number, patch: Partial<FlowBlock>) => {
      const next = safeBlocks.map((b, i) => (i === idx ? { ...b, ...patch } : b));
      onChange(next);
    },
    [safeBlocks, onChange]
  );

  const insertAfter = useCallback(
    (idx: number, block: FlowBlock, focusPos: "start" | "end" = "start") => {
      const next = [...safeBlocks];
      next.splice(idx + 1, 0, block);
      onChange(next);
      setActiveIdx(idx + 1);
      requestAnimationFrame(() => {
        const ta = taRefs.current.get(block.id);
        if (ta) {
          ta.focus();
          const p = focusPos === "start" ? 0 : ta.value.length;
          ta.setSelectionRange(p, p);
        }
      });
    },
    [safeBlocks, onChange]
  );

  const deleteAt = useCallback(
    (idx: number) => {
      const removed = safeBlocks[idx];
      if (removed?.kind === "embed") onRemoveEmbed?.(removed);
      if (safeBlocks.length <= 1) {
        onChange([newFlowBlock("paragraph")]);
        return;
      }
      const next = safeBlocks.filter((_, i) => i !== idx);
      onChange(next);
      const focusTarget = Math.max(0, idx - 1);
      setActiveIdx(focusTarget);
      requestAnimationFrame(() => {
        const prev = next[focusTarget];
        if (!prev) return;
        const ta = taRefs.current.get(prev.id);
        if (ta) {
          ta.focus();
          ta.setSelectionRange(ta.value.length, ta.value.length);
        }
      });
    },
    [safeBlocks, onChange, onRemoveEmbed]
  );

  const moveItem = useCallback(
    (fromIdx: number, toBeforeIdx: number) => {
      if (fromIdx < 0 || fromIdx >= safeBlocks.length) return;
      const targetSlot = toBeforeIdx > fromIdx ? toBeforeIdx - 1 : toBeforeIdx;
      if (targetSlot === fromIdx || targetSlot < 0 || targetSlot >= safeBlocks.length) return;
      const next = [...safeBlocks];
      const [moved] = next.splice(fromIdx, 1);
      next.splice(targetSlot, 0, moved);
      onChange(next);
      setActiveIdx(targetSlot);
      setLiveStatus(
        zh
          ? `已将块移动到第 ${targetSlot + 1} 位`
          : `Moved block to position ${targetSlot + 1} of ${next.length}`
      );
    },
    [safeBlocks, onChange, zh]
  );

  const handleUploadInsert = useCallback(
    async (files: File[], afterIdx: number) => {
      const valid = files.filter((f) => f && f.size > 0);
      if (!valid.length) return;
      if (onUploadFiles) {
        await onUploadFiles(valid, afterIdx);
        return;
      }
      setUploadingLocal(true);
      try {
        const createdEmbeds: FlowBlock[] = [];
        for (const file of valid) {
          const mime = file.type || "application/octet-stream";
          const q = new URLSearchParams({
            filename: file.name || "upload.bin",
            save_tmp: "true",
          }).toString();
          const res = await apiFetch<{
            id: string;
            mime_type: string;
            filename: string;
            content_hash: string;
            vfs_path?: string | null;
          }>(`/attachments?${q}`, {
            method: "POST",
            headers: { "Content-Type": mime },
            body: file,
          });
          const caption = res.filename || file.name || "file";
          const uri = res.vfs_path
            ? `vfs://${res.vfs_path}`
            : `blob://${res.content_hash}`;
          createdEmbeds.push(
            newFlowBlock("embed", {
              caption,
              uri,
              vfs_path: res.vfs_path ?? null,
              blob_hash: res.content_hash ?? null,
            })
          );
        }
        if (createdEmbeds.length > 0) {
          const next = [...safeBlocks];
          const cur = next[afterIdx];
          const replaceEmptyCur = cur && cur.kind === "paragraph" && !cur.text.trim();
          const insertAt = replaceEmptyCur ? afterIdx : afterIdx + 1;
          if (replaceEmptyCur) {
            next.splice(afterIdx, 1, ...createdEmbeds);
          } else {
            next.splice(insertAt, 0, ...createdEmbeds);
          }
          // Ensure a trailing paragraph exists below embeds for easy continued typing
          const tailIdx = insertAt + createdEmbeds.length - 1;
          if (tailIdx === next.length - 1) {
            next.push(newFlowBlock("paragraph"));
          }
          onChange(next);
          focusBlock(Math.min(tailIdx + 1, next.length - 1), "start");
        }
      } catch (e) {
        onToast?.(errorMessage(e), "danger");
      } finally {
        setUploadingLocal(false);
      }
    },
    [onUploadFiles, safeBlocks, onChange, focusBlock, onToast]
  );

  const insertEmbedAt = useCallback(
    (idx: number, caption: string, uri: string, vfsPath?: string | null, blobHash?: string | null) => {
      const embed = newFlowBlock("embed", {
        caption,
        uri,
        vfs_path: vfsPath ?? null,
        blob_hash: blobHash ?? null,
      });
      const next = [...safeBlocks];
      const cur = next[idx];
      const shouldReplace =
        cur &&
        cur.kind === "paragraph" &&
        (!cur.text.trim() || (slashState?.viaTyping && cur.text.trim().startsWith("/")));
      let afterEmbedIdx: number;
      if (shouldReplace) {
        next.splice(idx, 1, embed);
        afterEmbedIdx = idx + 1;
      } else {
        next.splice(idx + 1, 0, embed);
        afterEmbedIdx = idx + 2;
      }
      if (afterEmbedIdx >= next.length) {
        next.push(newFlowBlock("paragraph"));
      }
      onChange(next);
      setSlashState(null);
      focusBlock(Math.min(afterEmbedIdx, next.length - 1), "start");
    },
    [safeBlocks, slashState, onChange, focusBlock]
  );

  const applySlashOption = useCallback(
    (opt: SlashOption) => {
      if (!slashState) return;
      const idx = slashState.idx;
      if (opt.action === "upload") {
        uploadTargetIdxRef.current = idx;
        if (slashState.viaTyping) {
          updateAt(idx, { text: "" });
        }
        setSlashState(null);
        uploadInputRef.current?.click();
        return;
      }
      if (opt.action === "pick_block") {
        setSlashState({ ...slashState, subPicker: "block" });
        return;
      }
      if (opt.action === "pick_vfs") {
        setSlashState({ ...slashState, subPicker: "vfs" });
        return;
      }
      if (!opt.kind) return;

      const cur = safeBlocks[idx];
      const replaceCurrent =
        slashState.viaTyping || (cur && cur.kind === "paragraph" && !cur.text.trim());

      if (opt.kind === "divider") {
        const divBlock = newFlowBlock("divider");
        const next = [...safeBlocks];
        if (replaceCurrent) {
          next.splice(idx, 1, divBlock);
          if (idx + 1 >= next.length) next.push(newFlowBlock("paragraph"));
          onChange(next);
          setSlashState(null);
          focusBlock(idx + 1, "start");
        } else {
          next.splice(idx + 1, 0, divBlock);
          if (idx + 2 >= next.length) next.push(newFlowBlock("paragraph"));
          onChange(next);
          setSlashState(null);
          focusBlock(idx + 2, "start");
        }
        return;
      }

      const fresh = newFlowBlock(opt.kind, {
        ...(opt.level ? { level: opt.level } : {}),
        ...(opt.style ? { style: opt.style } : {}),
        text: replaceCurrent && !slashState.viaTyping ? cur?.text || "" : "",
      });

      if (replaceCurrent) {
        const next = safeBlocks.map((b, i) => (i === idx ? { ...fresh, id: b.id } : b));
        onChange(next);
        setSlashState(null);
        focusBlock(idx, "end");
      } else {
        setSlashState(null);
        insertAfter(idx, fresh, "start");
      }
    },
    [slashState, safeBlocks, onChange, updateAt, focusBlock, insertAfter]
  );

  // Instant Markdown shortcuts on space / prefix
  const tryMarkdownShortcut = useCallback(
    (idx: number, raw: string): boolean => {
      const b = safeBlocks[idx];
      if (!b || b.kind !== "paragraph") return false;
      if (raw === "# ") {
        updateAt(idx, { kind: "heading", level: 1, text: "" });
        return true;
      }
      if (raw === "## ") {
        updateAt(idx, { kind: "heading", level: 2, text: "" });
        return true;
      }
      if (raw === "### ") {
        updateAt(idx, { kind: "heading", level: 3, text: "" });
        return true;
      }
      if (raw === "- " || raw === "* ") {
        updateAt(idx, { kind: "list_item", style: "bullet", text: "" });
        return true;
      }
      if (raw === "1. ") {
        updateAt(idx, { kind: "list_item", style: "numbered", text: "" });
        return true;
      }
      if (raw === "[] " || raw === "[ ] ") {
        updateAt(idx, { kind: "todo", checked: false, text: "" });
        return true;
      }
      if (raw === "[x] " || raw === "[X] ") {
        updateAt(idx, { kind: "todo", checked: true, text: "" });
        return true;
      }
      if (raw === "> ") {
        updateAt(idx, { kind: "quote", text: "" });
        return true;
      }
      if (raw === "---" || raw === "***") {
        const next = [...safeBlocks];
        next.splice(idx, 1, newFlowBlock("divider"));
        if (idx + 1 >= next.length) next.push(newFlowBlock("paragraph"));
        onChange(next);
        focusBlock(idx + 1, "start");
        return true;
      }
      const codeFence = /^```([a-zA-Z0-9_+-]*)\s$/.exec(raw);
      if (codeFence) {
        updateAt(idx, { kind: "code", language: codeFence[1] || "", text: "" });
        return true;
      }
      return false;
    },
    [safeBlocks, updateAt, onChange, focusBlock]
  );

  // Pointer drag handlers (vertical midpoint comparison on container)
  const computeDropSlot = useCallback(
    (clientY: number): number => {
      let slot = safeBlocks.length;
      for (let i = 0; i < safeBlocks.length; i++) {
        const el = rowRefs.current.get(safeBlocks[i].id);
        if (!el) continue;
        const rect = el.getBoundingClientRect();
        const mid = rect.top + rect.height / 2;
        if (clientY < mid) {
          slot = i;
          break;
        }
      }
      return slot;
    },
    [safeBlocks]
  );

  const finishDrag = useCallback(
    (commit: boolean, finalClientY?: number) => {
      const active = dragPointerRef.current;
      dragPointerRef.current = null;
      document.documentElement.classList.remove("nbf-is-dragging");
      if (active && commit && finalClientY !== undefined) {
        const slot = computeDropSlot(finalClientY);
        moveItem(active.fromIdx, slot);
      }
      setDragIdx(null);
      setDropBeforeIdx(null);
    },
    [computeDropSlot, moveItem]
  );

  useEffect(() => {
    if (dragIdx === null) return;
    const onMove = (e: PointerEvent) => {
      const active = dragPointerRef.current;
      if (!active || e.pointerId !== active.pointerId) return;
      setDropBeforeIdx(computeDropSlot(e.clientY));
    };
    const onUp = (e: PointerEvent) => {
      const active = dragPointerRef.current;
      if (!active || e.pointerId !== active.pointerId) return;
      finishDrag(true, e.clientY);
    };
    const onCancel = (e: PointerEvent) => {
      const active = dragPointerRef.current;
      if (!active || e.pointerId !== active.pointerId) return;
      finishDrag(false);
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        e.preventDefault();
        finishDrag(false);
        setLiveStatus(zh ? "已取消排序" : "Reorder cancelled");
      }
    };
    document.addEventListener("pointermove", onMove);
    document.addEventListener("pointerup", onUp);
    document.addEventListener("pointercancel", onCancel);
    document.addEventListener("keydown", onKey);
    return () => {
      document.removeEventListener("pointermove", onMove);
      document.removeEventListener("pointerup", onUp);
      document.removeEventListener("pointercancel", onCancel);
      document.removeEventListener("keydown", onKey);
    };
  }, [dragIdx, computeDropSlot, finishDrag, zh]);

  const startHandleDrag = (idx: number, e: PointerEvent) => {
    if (disabled || e.button !== 0) return;
    e.preventDefault();
    const handleEl = e.currentTarget as HTMLElement;
    try {
      handleEl.setPointerCapture(e.pointerId);
    } catch {}
    dragPointerRef.current = { pointerId: e.pointerId, fromIdx: idx, handleEl };
    document.documentElement.classList.add("nbf-is-dragging");
    setDragIdx(idx);
    setDropBeforeIdx(idx);
    setBlockMenuIdx(null);
  };

  const handleTextInput = (idx: number, el: HTMLTextAreaElement) => {
    const val = el.value;
    if (tryMarkdownShortcut(idx, val)) {
      setSlashState(null);
      onMentionChange?.(null);
      return;
    }
    updateAt(idx, { text: val });
    const caret = el.selectionStart ?? val.length;
    if (mode === "doc") {
      const b = safeBlocks[idx];
      if (b?.kind === "paragraph" && val.startsWith("/") && !val.includes("\n") && !val.includes(" ")) {
        setSlashState({ idx, query: val.slice(1), viaTyping: true, subPicker: null });
      } else if (slashState?.viaTyping && slashState.idx === idx) {
        setSlashState(null);
      }
    } else {
      onMentionChange?.(detectComposerMention(idx, val, caret));
    }
  };

  const handleKeyDown = (idx: number, e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
    // IME safety guard (Chrome/Firefox isComposing + Safari keyCode 229)
    if (ime.isImeEnter(e)) return;

    // 1. Composer mention popover takes precedence when open
    if (mode === "composer" && mentionOpen && onMentionKeyDown) {
      if (onMentionKeyDown(e)) return;
    }

    // 2. Slash menu keyboard navigation (in doc mode or via '+' button)
    if (slashState && slashState.idx === idx && !slashState.subPicker) {
      if (e.key === "ArrowDown" && filteredSlashOptions.length > 0) {
        e.preventDefault();
        setSlashCursor((c) => (c + 1) % filteredSlashOptions.length);
        return;
      }
      if (e.key === "ArrowUp" && filteredSlashOptions.length > 0) {
        e.preventDefault();
        setSlashCursor((c) => (c - 1 + filteredSlashOptions.length) % filteredSlashOptions.length);
        return;
      }
      if (e.key === "Escape") {
        e.preventDefault();
        setSlashState(null);
        return;
      }
      if ((e.key === "Enter" || e.key === "Tab") && filteredSlashOptions[slashCursor]) {
        e.preventDefault();
        applySlashOption(filteredSlashOptions[slashCursor]);
        return;
      }
    }

    const block = safeBlocks[idx];
    const el = e.currentTarget;
    const selStart = el.selectionStart ?? 0;
    const selEnd = el.selectionEnd ?? 0;

    // Alt+ArrowUp / Alt+ArrowDown keyboard block reordering
    if (e.altKey && e.key === "ArrowUp" && idx > 0) {
      e.preventDefault();
      moveItem(idx, idx - 1);
      return;
    }
    if (e.altKey && e.key === "ArrowDown" && idx < safeBlocks.length - 1) {
      e.preventDefault();
      moveItem(idx, idx + 2);
      return;
    }

    // Code block special keys: Tab indents, Cmd/Ctrl+Enter exits into next paragraph
    if (block.kind === "code") {
      if (e.key === "Tab") {
        e.preventDefault();
        const nextVal = `${block.text.slice(0, selStart)}  ${block.text.slice(selEnd)}`;
        updateAt(idx, { text: nextVal });
        requestAnimationFrame(() => el.setSelectionRange(selStart + 2, selStart + 2));
        return;
      }
      if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) {
        e.preventDefault();
        if (mode === "composer" && onSubmit) {
          onSubmit();
        } else {
          insertAfter(idx, newFlowBlock("paragraph"), "start");
        }
        return;
      }
      if (e.key === "Backspace" && !block.text && selStart === 0 && selEnd === 0) {
        e.preventDefault();
        updateAt(idx, { kind: "paragraph", language: undefined });
        return;
      }
      return;
    }

    // Composer mode: Enter submits (unless Shift+Enter), Shift+Enter creates new block
    if (mode === "composer") {
      if (e.key === "Enter" && !e.shiftKey) {
        e.preventDefault();
        onSubmit?.();
        return;
      }
      if (e.key === "Enter" && e.shiftKey) {
        e.preventDefault();
        const before = block.text.slice(0, selStart);
        const after = block.text.slice(selEnd);
        if (
          (block.kind === "list_item" || block.kind === "todo" || block.kind === "quote") &&
          !block.text.trim()
        ) {
          updateAt(idx, { kind: "paragraph", checked: undefined, style: undefined });
          return;
        }
        const nextKind: FlowBlockKind =
          block.kind === "todo" || block.kind === "list_item" ? block.kind : "paragraph";
        const nextBlock = newFlowBlock(nextKind, {
          text: after,
          ...(nextKind === "list_item" ? { style: block.style || "bullet" } : {}),
        });
        const nextList = safeBlocks.map((b, i) => (i === idx ? { ...b, text: before } : b));
        nextList.splice(idx + 1, 0, nextBlock);
        onChange(nextList);
        setActiveIdx(idx + 1);
        requestAnimationFrame(() => {
          const ta = taRefs.current.get(nextBlock.id);
          ta?.focus();
          ta?.setSelectionRange(0, 0);
        });
        return;
      }
    }

    // Doc mode: Enter splits block or creates next block; Shift+Enter inserts soft newline
    if (mode === "doc" && e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      if (
        (block.kind === "list_item" ||
          block.kind === "todo" ||
          block.kind === "quote" ||
          block.kind === "callout") &&
        !block.text.trim()
      ) {
        updateAt(idx, { kind: "paragraph", checked: undefined, style: undefined, icon: undefined });
        return;
      }
      const before = block.text.slice(0, selStart);
      const after = block.text.slice(selEnd);
      const nextKind: FlowBlockKind =
        block.kind === "todo" || block.kind === "list_item" ? block.kind : "paragraph";
      const nextBlock = newFlowBlock(nextKind, {
        text: after,
        ...(nextKind === "list_item" ? { style: block.style || "bullet" } : {}),
      });
      const nextList = safeBlocks.map((b, i) => (i === idx ? { ...b, text: before } : b));
      nextList.splice(idx + 1, 0, nextBlock);
      onChange(nextList);
      setActiveIdx(idx + 1);
      requestAnimationFrame(() => {
        const ta = taRefs.current.get(nextBlock.id);
        ta?.focus();
        ta?.setSelectionRange(0, 0);
      });
      return;
    }

    // Backspace at caret 0: unwrap formatting or merge with previous text block
    if (e.key === "Backspace" && selStart === 0 && selEnd === 0) {
      if (block.kind !== "paragraph") {
        e.preventDefault();
        updateAt(idx, {
          kind: "paragraph",
          level: undefined,
          checked: undefined,
          style: undefined,
          icon: undefined,
        });
        return;
      }
      if (idx > 0) {
        const prev = safeBlocks[idx - 1];
        if (prev.kind === "divider" || prev.kind === "embed") {
          e.preventDefault();
          if (!block.text) {
            deleteAt(idx);
          } else {
            deleteAt(idx - 1);
          }
          return;
        }
        e.preventDefault();
        const joinPos = prev.text.length;
        const mergedText = prev.text + block.text;
        const nextList = safeBlocks
          .map((b, i) => (i === idx - 1 ? { ...b, text: mergedText } : b))
          .filter((_, i) => i !== idx);
        onChange(nextList);
        setActiveIdx(idx - 1);
        requestAnimationFrame(() => {
          const prevTa = taRefs.current.get(prev.id);
          if (prevTa) {
            prevTa.focus();
            prevTa.setSelectionRange(joinPos, joinPos);
          }
        });
        return;
      }
    }

    // ArrowUp on first line -> jump to previous block
    if (e.key === "ArrowUp" && selStart === selEnd && idx > 0) {
      const beforeCaret = block.text.slice(0, selStart);
      if (!beforeCaret.includes("\n")) {
        e.preventDefault();
        focusBlock(idx - 1, "end");
        return;
      }
    }

    // ArrowDown on last line -> jump to next block
    if (e.key === "ArrowDown" && selStart === selEnd && idx < safeBlocks.length - 1) {
      const afterCaret = block.text.slice(selEnd);
      if (!afterCaret.includes("\n")) {
        e.preventDefault();
        focusBlock(idx + 1, "start");
        return;
      }
    }
  };

  const handlePaste = (idx: number, e: TargetedClipboardEvent<HTMLTextAreaElement>) => {
    const files = e.clipboardData?.files;
    if (files && files.length > 0) {
      e.preventDefault();
      void handleUploadInsert(Array.from(files), idx);
      return;
    }
    // Multi-block markdown paste in doc mode
    if (mode === "doc" && safeBlocks[idx]?.kind !== "code") {
      const plain = e.clipboardData?.getData("text/plain") || "";
      if (plain.includes("\n\n") || /^#{1,3}\s|^```|^[-*]\s|^!\[/m.test(plain)) {
        const parsed = markdownToFlowBlocks(plain);
        if (parsed.length > 1 || parsed[0]?.kind !== "paragraph") {
          e.preventDefault();
          const next = [...safeBlocks];
          const cur = next[idx];
          if (cur && cur.kind === "paragraph" && !cur.text.trim()) {
            next.splice(idx, 1, ...parsed);
            onChange(next);
            focusBlock(idx + parsed.length - 1, "end");
          } else {
            next.splice(idx + 1, 0, ...parsed);
            onChange(next);
            focusBlock(idx + parsed.length, "end");
          }
        }
      }
    }
  };

  // Compute sequential numbering for ordered list items
  let orderedCounter = 0;

  return (
    <div
      ref={containerRef}
      class={`nbf-root nbf-mode-${mode}`}
      data-dragging={dragIdx !== null ? "1" : undefined}
    >
      <div class="sr-only" role="status" aria-live="polite">
        {liveStatus}
      </div>
      <input
        ref={uploadInputRef}
        type="file"
        multiple
        hidden
        onChange={(e) => {
          const list = Array.from(e.currentTarget.files || []);
          if (list.length > 0) {
            void handleUploadInsert(list, uploadTargetIdxRef.current);
          }
          e.currentTarget.value = "";
        }}
      />

      {safeBlocks.map((b, idx) => {
        if (b.kind === "list_item" && b.style === "numbered") {
          orderedCounter += 1;
        } else {
          orderedCounter = 0;
        }
        const itemNum = orderedCounter;
        const isDragged = dragIdx === idx;
        const showDropBefore =
          dragIdx !== null && dropBeforeIdx === idx && dragIdx !== idx && dragIdx + 1 !== idx;
        const showDropAfterLast =
          dragIdx !== null &&
          idx === safeBlocks.length - 1 &&
          dropBeforeIdx === safeBlocks.length &&
          dragIdx !== idx;
        const isSlashHere = slashState?.idx === idx;
        const showGutter = mode === "doc" || safeBlocks.length > 1 || b.kind !== "paragraph";

        const defaultPlaceholder =
          idx === 0 && safeBlocks.length === 1
            ? placeholder ||
              (mode === "doc"
                ? zh
                  ? "输入正文，或按 / 插入标题、待办、代码、图片与文件…"
                  : "Write something, or press '/' for blocks & media…"
                : zh
                  ? "输入消息…（粘贴/拖入图片或文件即内联成块，Shift+Enter 换行）"
                  : "Message… (paste/drop images or files inline, Shift+Enter for new block)")
            : b.kind === "heading"
              ? zh
                ? `标题 ${b.level || 2}`
                : `Heading ${b.level || 2}`
              : b.kind === "todo"
                ? zh
                  ? "待办内容…"
                  : "To-do…"
                : b.kind === "quote"
                  ? zh
                    ? "引用内容…"
                    : "Quote…"
                  : b.kind === "callout"
                    ? zh
                      ? "重点提示…"
                      : "Callout…"
                    : b.kind === "code"
                      ? zh
                        ? "输入代码…"
                        : "Code…"
                      : mode === "doc"
                        ? zh
                          ? "按 / 插入块…"
                          : "Press '/' for commands…"
                        : "";

        return (
          <div
            key={b.id}
            ref={(el) => {
              if (el) rowRefs.current.set(b.id, el);
              else rowRefs.current.delete(b.id);
            }}
            class={`nbf-row kind-${b.kind} ${isDragged ? "is-dragged" : ""} ${showDropBefore ? "has-drop-before" : ""} ${showDropAfterLast ? "has-drop-after" : ""}`}
          >
            {showGutter && (
              <div class="nbf-gutter">
                <button
                  type="button"
                  class="nbf-gutter-btn"
                  disabled={disabled}
                  title={zh ? "在下方插入块" : "Insert block"}
                  aria-label={zh ? "插入块" : "Insert block"}
                  onClick={() => {
                    setBlockMenuIdx(null);
                    setSlashState(
                      isSlashHere
                        ? null
                        : { idx, query: "", viaTyping: false, subPicker: null }
                    );
                  }}
                >
                  <Icon n="plus" s={12} />
                </button>
                <button
                  type="button"
                  class="nbf-gutter-btn nbf-drag-handle"
                  disabled={disabled}
                  title={zh ? "拖动排序，或点击打开块操作" : "Drag to reorder, or click for block actions"}
                  aria-label={zh ? "拖动或操作块" : "Drag or manage block"}
                  onPointerDown={(e) => {
                    const startY = e.clientY;
                    const startX = e.clientX;
                    let moved = false;
                    const onFirstMove = (mv: PointerEvent) => {
                      if (Math.hypot(mv.clientX - startX, mv.clientY - startY) > 4) {
                        moved = true;
                        document.removeEventListener("pointermove", onFirstMove);
                        document.removeEventListener("pointerup", onQuickUp);
                        startHandleDrag(idx, e);
                      }
                    };
                    const onQuickUp = () => {
                      document.removeEventListener("pointermove", onFirstMove);
                      document.removeEventListener("pointerup", onQuickUp);
                      if (!moved) {
                        setSlashState(null);
                        setBlockMenuIdx((cur) => (cur === idx ? null : idx));
                      }
                    };
                    document.addEventListener("pointermove", onFirstMove);
                    document.addEventListener("pointerup", onQuickUp);
                  }}
                >
                  <Icon n="grip" s={12} />
                </button>
              </div>
            )}

            <div class="nbf-content">
              {b.kind === "heading" && (
                <AutoGrowArea
                  elRef={(el) => {
                    if (el) taRefs.current.set(b.id, el);
                    else taRefs.current.delete(b.id);
                  }}
                  className={`nbf-heading lvl-${b.level || 2}`}
                  value={b.text}
                  placeholder={defaultPlaceholder}
                  disabled={disabled}
                  onCompositionStart={ime.onCompositionStart}
                  onCompositionEnd={ime.onCompositionEnd}
                  onFocus={() => setActiveIdx(idx)}
                  onInput={(e) => handleTextInput(idx, e.currentTarget)}
                  onKeyDown={(e) => handleKeyDown(idx, e)}
                  onPaste={(e) => handlePaste(idx, e)}
                />
              )}

              {b.kind === "paragraph" && (
                <AutoGrowArea
                  elRef={(el) => {
                    if (el) taRefs.current.set(b.id, el);
                    else taRefs.current.delete(b.id);
                  }}
                  className="nbf-paragraph"
                  value={b.text}
                  placeholder={defaultPlaceholder}
                  disabled={disabled}
                  onCompositionStart={ime.onCompositionStart}
                  onCompositionEnd={ime.onCompositionEnd}
                  onFocus={() => setActiveIdx(idx)}
                  onInput={(e) => handleTextInput(idx, e.currentTarget)}
                  onKeyDown={(e) => handleKeyDown(idx, e)}
                  onPaste={(e) => handlePaste(idx, e)}
                  onSelect={(e) => {
                    if (mode === "composer") {
                      onMentionChange?.(
                        detectComposerMention(
                          idx,
                          e.currentTarget.value,
                          e.currentTarget.selectionStart ?? 0
                        )
                      );
                    }
                  }}
                  onClick={(e) => {
                    if (mode === "composer") {
                      onMentionChange?.(
                        detectComposerMention(
                          idx,
                          e.currentTarget.value,
                          e.currentTarget.selectionStart ?? 0
                        )
                      );
                    }
                  }}
                />
              )}

              {b.kind === "todo" && (
                <div class={`nbf-todo ${b.checked ? "is-checked" : ""}`}>
                  <input
                    type="checkbox"
                    class="nbf-todo-check"
                    checked={Boolean(b.checked)}
                    disabled={disabled}
                    aria-label={zh ? "完成待办" : "Toggle to-do"}
                    onChange={(e) => updateAt(idx, { checked: e.currentTarget.checked })}
                  />
                  <AutoGrowArea
                    elRef={(el) => {
                      if (el) taRefs.current.set(b.id, el);
                      else taRefs.current.delete(b.id);
                    }}
                    className="nbf-todo-text"
                    value={b.text}
                    placeholder={defaultPlaceholder}
                    disabled={disabled}
                    onCompositionStart={ime.onCompositionStart}
                    onCompositionEnd={ime.onCompositionEnd}
                    onFocus={() => setActiveIdx(idx)}
                    onInput={(e) => handleTextInput(idx, e.currentTarget)}
                    onKeyDown={(e) => handleKeyDown(idx, e)}
                    onPaste={(e) => handlePaste(idx, e)}
                  />
                </div>
              )}

              {b.kind === "list_item" && (
                <div class="nbf-list">
                  <span class="nbf-list-marker mono">
                    {b.style === "numbered" ? `${itemNum}.` : "•"}
                  </span>
                  <AutoGrowArea
                    elRef={(el) => {
                      if (el) taRefs.current.set(b.id, el);
                      else taRefs.current.delete(b.id);
                    }}
                    className="nbf-list-text"
                    value={b.text}
                    placeholder={defaultPlaceholder}
                    disabled={disabled}
                    onCompositionStart={ime.onCompositionStart}
                    onCompositionEnd={ime.onCompositionEnd}
                    onFocus={() => setActiveIdx(idx)}
                    onInput={(e) => handleTextInput(idx, e.currentTarget)}
                    onKeyDown={(e) => handleKeyDown(idx, e)}
                    onPaste={(e) => handlePaste(idx, e)}
                  />
                </div>
              )}

              {b.kind === "quote" && (
                <div class="nbf-quote">
                  <AutoGrowArea
                    elRef={(el) => {
                      if (el) taRefs.current.set(b.id, el);
                      else taRefs.current.delete(b.id);
                    }}
                    className="nbf-quote-text"
                    value={b.text}
                    placeholder={defaultPlaceholder}
                    disabled={disabled}
                    onCompositionStart={ime.onCompositionStart}
                    onCompositionEnd={ime.onCompositionEnd}
                    onFocus={() => setActiveIdx(idx)}
                    onInput={(e) => handleTextInput(idx, e.currentTarget)}
                    onKeyDown={(e) => handleKeyDown(idx, e)}
                    onPaste={(e) => handlePaste(idx, e)}
                  />
                </div>
              )}

              {b.kind === "callout" && (
                <div class="nbf-callout">
                  <button
                    type="button"
                    class="nbf-callout-icon"
                    disabled={disabled}
                    title={zh ? "切换图标" : "Cycle icon"}
                    onClick={() => {
                      const curIdx = CALLOUT_ICONS.indexOf(b.icon || "💡");
                      const nextIcon = CALLOUT_ICONS[(curIdx + 1) % CALLOUT_ICONS.length];
                      updateAt(idx, { icon: nextIcon });
                    }}
                  >
                    {b.icon || "💡"}
                  </button>
                  <AutoGrowArea
                    elRef={(el) => {
                      if (el) taRefs.current.set(b.id, el);
                      else taRefs.current.delete(b.id);
                    }}
                    className="nbf-callout-text"
                    value={b.text}
                    placeholder={defaultPlaceholder}
                    disabled={disabled}
                    onCompositionStart={ime.onCompositionStart}
                    onCompositionEnd={ime.onCompositionEnd}
                    onFocus={() => setActiveIdx(idx)}
                    onInput={(e) => handleTextInput(idx, e.currentTarget)}
                    onKeyDown={(e) => handleKeyDown(idx, e)}
                    onPaste={(e) => handlePaste(idx, e)}
                  />
                </div>
              )}

              {b.kind === "code" && (
                <div class="nbf-code-box">
                  <div class="nbf-code-bar">
                    <input
                      type="text"
                      class="nbf-code-lang mono"
                      value={b.language || ""}
                      disabled={disabled}
                      placeholder={zh ? "语言（如 ts / rust / python）" : "language"}
                      onInput={(e) => updateAt(idx, { language: e.currentTarget.value })}
                    />
                    <span class="xs muted">
                      {mode === "doc"
                        ? zh
                          ? "⌘↵ 跳出代码块"
                          : "⌘↵ exit"
                        : zh
                          ? "⌘↵ 发送"
                          : "⌘↵ send"}
                    </span>
                  </div>
                  <AutoGrowArea
                    elRef={(el) => {
                      if (el) taRefs.current.set(b.id, el);
                      else taRefs.current.delete(b.id);
                    }}
                    className="nbf-code-area mono"
                    value={b.text}
                    placeholder={defaultPlaceholder}
                    disabled={disabled}
                    spellcheck={false}
                    onCompositionStart={ime.onCompositionStart}
                    onCompositionEnd={ime.onCompositionEnd}
                    onFocus={() => setActiveIdx(idx)}
                    onInput={(e) => handleTextInput(idx, e.currentTarget)}
                    onKeyDown={(e) => handleKeyDown(idx, e)}
                    onPaste={(e) => handlePaste(idx, e)}
                  />
                </div>
              )}

              {b.kind === "divider" && (
                <div class="nbf-divider-wrap">
                  <hr class="nbf-divider" />
                  {!disabled && (
                    <button
                      type="button"
                      class="btn-icon btn-xs nbf-embed-del"
                      title={zh ? "删除分割线" : "Remove divider"}
                      onClick={() => deleteAt(idx)}
                    >
                      <Icon n="x" s={11} />
                    </button>
                  )}
                </div>
              )}

              {b.kind === "embed" && (
                <div class="nbf-embed-wrap">
                  <div class="nbf-embed-preview">
                    {b.uri ? (
                      <Markdown text={`![${(b.caption || "").replace(/[\[\]]/g, "")}](${b.uri})`} />
                    ) : (
                      <div class="muted text-xs">{zh ? "空嵌入块" : "Empty embed"}</div>
                    )}
                  </div>
                  <div class="nbf-embed-tools">
                    <input
                      type="text"
                      class="nbf-embed-cap"
                      value={b.caption || ""}
                      disabled={disabled}
                      placeholder={zh ? "说明文字（可选）" : "Caption (optional)"}
                      onInput={(e) => updateAt(idx, { caption: e.currentTarget.value })}
                    />
                    {!disabled && (
                      <button
                        type="button"
                        class="btn-icon btn-xs"
                        title={zh ? "在下方新建段落" : "Insert paragraph below"}
                        onClick={() => insertAfter(idx, newFlowBlock("paragraph"), "start")}
                      >
                        <Icon n="plus" s={12} />
                      </button>
                    )}
                    {!disabled && (
                      <button
                        type="button"
                        class="btn-icon btn-xs"
                        title={zh ? "移除此嵌入块" : "Remove embed"}
                        onClick={() => deleteAt(idx)}
                      >
                        <Icon n="trash" s={12} />
                      </button>
                    )}
                  </div>
                </div>
              )}

              {/* Block Context Action Popover */}
              {blockMenuIdx === idx && (
                <div class="nbf-block-menu" role="menu">
                  <button
                    type="button"
                    class="nbf-menu-item"
                    disabled={idx === 0}
                    onClick={() => {
                      moveItem(idx, idx - 1);
                      setBlockMenuIdx(null);
                    }}
                  >
                    <Icon n="arrowUp" s={12} />
                    <span>{zh ? "上移" : "Move up"}</span>
                  </button>
                  <button
                    type="button"
                    class="nbf-menu-item"
                    disabled={idx >= safeBlocks.length - 1}
                    onClick={() => {
                      moveItem(idx, idx + 2);
                      setBlockMenuIdx(null);
                    }}
                  >
                    <Icon n="arrowDown" s={12} />
                    <span>{zh ? "下移" : "Move down"}</span>
                  </button>
                  <button
                    type="button"
                    class="nbf-menu-item"
                    onClick={() => {
                      insertAfter(idx, { ...b, id: genFlowId() }, "end");
                      setBlockMenuIdx(null);
                    }}
                  >
                    <Icon n="copy" s={12} />
                    <span>{zh ? "复制块" : "Duplicate"}</span>
                  </button>
                  <button
                    type="button"
                    class="nbf-menu-item"
                    onClick={() => {
                      setBlockMenuIdx(null);
                      setSlashState({ idx, query: "", viaTyping: false, subPicker: null });
                    }}
                  >
                    <Icon n="layers" s={12} />
                    <span>{zh ? "插入 / 转换块…" : "Insert / Turn into…"}</span>
                  </button>
                  <div class="nbf-menu-sep" />
                  <button
                    type="button"
                    class="nbf-menu-item is-danger"
                    onClick={() => {
                      setBlockMenuIdx(null);
                      deleteAt(idx);
                    }}
                  >
                    <Icon n="trash" s={12} />
                    <span>{zh ? "删除块" : "Delete"}</span>
                  </button>
                </div>
              )}

              {/* Slash Command / Insert Block Popover */}
              {isSlashHere && slashState && (
                <div class="nbf-slash-pop no-scrollbar" role="listbox">
                  {slashState.subPicker === "block" ? (
                    <div class="nbf-picker-box">
                      <div class="nbf-picker-head">
                        <button
                          type="button"
                          class="btn-icon btn-xs"
                          onClick={() => setSlashState({ ...slashState, subPicker: null })}
                        >
                          <Icon n="arrowLeft" s={12} />
                        </button>
                        <input
                          type="text"
                          class="nbf-picker-input"
                          autoFocus
                          value={pickerQuery}
                          placeholder={zh ? "搜索要嵌入的 Block…" : "Search workspace blocks…"}
                          onInput={(e) => setPickerQuery(e.currentTarget.value)}
                        />
                      </div>
                      <div class="nbf-picker-list no-scrollbar">
                        {pickerBlocks
                          .filter((pb) => {
                            const q = pickerQuery.trim().toLowerCase();
                            return (
                              !q ||
                              (pb.title || "").toLowerCase().includes(q) ||
                              pb.kind.toLowerCase().includes(q) ||
                              pb.id.toLowerCase().includes(q)
                            );
                          })
                          .slice(0, 24)
                          .map((pb) => (
                            <button
                              key={pb.id}
                              type="button"
                              class="nbf-slash-item"
                              onClick={() =>
                                insertEmbedAt(
                                  idx,
                                  pb.title || pb.kind,
                                  `block://${pb.id}`
                                )
                              }
                            >
                              <span class="nbf-slash-ic">
                                <Icon
                                  n={
                                    pb.kind === "artifact"
                                      ? "spark"
                                      : pb.kind === "canvas"
                                        ? "network"
                                        : pb.kind === "file"
                                          ? "paperclip"
                                          : "fileText"
                                  }
                                  s={13}
                                />
                              </span>
                              <span class="nbf-slash-meta">
                                <span class="nbf-slash-title truncate">{pb.title || pb.id}</span>
                                <span class="nbf-slash-hint mono">{pb.kind}</span>
                              </span>
                            </button>
                          ))}
                      </div>
                    </div>
                  ) : slashState.subPicker === "vfs" ? (
                    <div class="nbf-picker-box">
                      <div class="nbf-picker-head">
                        <button
                          type="button"
                          class="btn-icon btn-xs"
                          onClick={() => setSlashState({ ...slashState, subPicker: null })}
                        >
                          <Icon n="arrowLeft" s={12} />
                        </button>
                        <input
                          type="text"
                          class="nbf-picker-input"
                          autoFocus
                          value={pickerQuery}
                          placeholder={zh ? "搜索 VFS 文件路径…" : "Search VFS files…"}
                          onInput={(e) => setPickerQuery(e.currentTarget.value)}
                        />
                      </div>
                      <div class="nbf-picker-list no-scrollbar">
                        {pickerFiles
                          .filter((pf) => {
                            const q = pickerQuery.trim().toLowerCase();
                            return (
                              !q ||
                              pf.path.toLowerCase().includes(q) ||
                              pf.name.toLowerCase().includes(q)
                            );
                          })
                          .slice(0, 30)
                          .map((pf) => (
                            <button
                              key={pf.path}
                              type="button"
                              class="nbf-slash-item"
                              onClick={() =>
                                insertEmbedAt(idx, pf.name, `vfs://${pf.path}`, pf.path)
                              }
                            >
                              <span class="nbf-slash-ic">
                                <Icon n="fileText" s={13} />
                              </span>
                              <span class="nbf-slash-meta">
                                <span class="nbf-slash-title truncate">{pf.name}</span>
                                <span class="nbf-slash-hint mono truncate">{pf.path}</span>
                              </span>
                            </button>
                          ))}
                      </div>
                    </div>
                  ) : (
                    <>
                      <div class="nbf-slash-head">
                        <span>{zh ? "插入块" : "Insert block"}</span>
                        <span class="xs muted">↑↓ ↵</span>
                      </div>
                      {filteredSlashOptions.length === 0 ? (
                        <div class="nbf-slash-empty xs muted">
                          {zh ? "无匹配块类型" : "No matching block"}
                        </div>
                      ) : (
                        filteredSlashOptions.map((opt, oi) => (
                          <button
                            key={opt.id}
                            type="button"
                            role="option"
                            aria-selected={oi === slashCursor}
                            class={`nbf-slash-item ${oi === slashCursor ? "is-active" : ""}`}
                            onMouseEnter={() => setSlashCursor(oi)}
                            onMouseDown={(e) => {
                              e.preventDefault();
                              applySlashOption(opt);
                            }}
                          >
                            <span class="nbf-slash-ic">
                              <Icon n={opt.icon} s={13} />
                            </span>
                            <span class="nbf-slash-meta">
                              <span class="nbf-slash-title">
                                {zh ? opt.labelZh : opt.labelEn}
                              </span>
                              <span class="nbf-slash-hint">
                                {zh ? opt.hintZh : opt.hintEn}
                              </span>
                            </span>
                          </button>
                        ))
                      )}
                    </>
                  )}
                </div>
              )}
            </div>
          </div>
        );
      })}

      {uploadingLocal && (
        <div class="nbf-upload-hint xs muted">
          {zh ? "正在上传文件并插入到文档流…" : "Uploading & embedding file…"}
        </div>
      )}

      {mode === "doc" && !disabled && (
        <button
          type="button"
          class="nbf-add-tail"
          onClick={() => insertAfter(safeBlocks.length - 1, newFlowBlock("paragraph"), "start")}
        >
          <Icon n="plus" s={12} />
          <span>{zh ? "添加新块（或直接输入 / ）" : "Add block (or type '/')"}</span>
        </button>
      )}
    </div>
  );
}
