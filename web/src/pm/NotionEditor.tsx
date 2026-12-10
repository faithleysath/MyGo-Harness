import { toggleMark } from "prosemirror-commands";
import type { Node as PMNode } from "prosemirror-model";
import { EditorState, Plugin, PluginKey, TextSelection } from "prosemirror-state";
import { Decoration, DecorationSet, EditorView } from "prosemirror-view";
import { useCallback, useContext, useEffect, useMemo, useRef, useState } from "preact/hooks";
import { apiFetch, errorMessage } from "../api.ts";
import { useI18n } from "../i18n.ts";
import { Icon, type IconName } from "../Icons.tsx";
import { MarkdownActionsContext } from "../markdown.tsx";
import type { BlockView, VfsEntryInfo } from "../types.ts";
import {
  childrenToPmDoc,
  markdownToPmDoc,
  pmDocToMarkdown,
  pmDocToSubBlocks,
  type SubBlockPayload,
} from "./codec.ts";
import {
  activeBlockKind,
  buildKeymaps,
  buildNodeViews,
  buildPlaceholderPlugin,
  convertBlockTo,
  deleteTopLevelBlock,
  detectSlashOrMentionAtCaret,
  duplicateTopLevelBlock,
  focusEndEnsureParagraph,
  insertBlockAfterIndex,
  isMarkActive,
  moveTopLevelBlock,
  toggleLinkMark,
} from "./plugins.ts";
import { notionSchema as S } from "./schema.ts";

const anchorHighlightKey = new PluginKey<{ from: number; to: number } | null>("anchorHighlight");

function buildAnchorHighlightPlugin(): Plugin {
  return new Plugin<{ from: number; to: number } | null>({
    key: anchorHighlightKey,
    state: {
      init: () => null,
      apply(tr, prev) {
        const meta = tr.getMeta(anchorHighlightKey);
        if (meta !== undefined) return meta;
        if (!prev) return null;
        if (tr.docChanged) {
          const from = tr.mapping.map(prev.from);
          const to = tr.mapping.map(prev.to);
          return to > from ? { from, to } : null;
        }
        return prev;
      },
    },
    props: {
      decorations(state) {
        const range = anchorHighlightKey.getState(state);
        if (!range) return null;
        if (range.from < 0 || range.to > state.doc.content.size || range.to <= range.from) {
          return null;
        }
        return DecorationSet.create(state.doc, [
          Decoration.node(range.from, range.to, { class: "is-jump-highlight" }),
        ]);
      },
    },
  });
}

export interface PmMentionSignal {
  kind: "/" | "@";
  from: number;
  to: number;
  query: string;
  rect: { left: number; top: number; bottom: number };
}

export interface NotionEditorHandle {
  focus: () => void;
  focusEnd: () => void;
  getDoc: () => PMNode | null;
  getMarkdown: () => string;
  getSubBlocks: () => SubBlockPayload[];
  setMarkdown: (md: string) => void;
  setChildren: (children: BlockView[], fallbackMd?: string | null) => void;
  insertEmbed: (attrs: {
    uri: string;
    caption: string;
    vfsPath?: string | null;
    blobHash?: string | null;
  }) => void;
  replaceRangeWithEmbed: (
    from: number,
    to: number,
    attrs: {
      uri: string;
      caption: string;
      vfsPath?: string | null;
      blobHash?: string | null;
    }
  ) => void;
  replaceRange: (from: number, to: number, text: string) => void;
  insertAtCaret: (text: string) => void;
  openInsertMenu: (anchorRect?: DOMRect) => void;
  scrollToAnchor: (opts: { subBlockId?: string; blockIndex?: number; quote?: string }) => boolean;
}

export interface NotionEditorProps {
  mode: "doc" | "composer";
  initialDoc?: PMNode;
  initialMarkdown?: string;
  placeholder?: string;
  readOnly?: boolean;
  showGutter?: boolean;
  compact?: boolean;
  onChange?: (doc: PMNode, markdown: string) => void;
  onSubmit?: () => void;
  onUploadFiles?: (files: File[]) => Promise<Array<{
    uri: string;
    caption: string;
    vfsPath?: string | null;
    blobHash?: string | null;
  }>> | void;
  onRemoveEmbed?: (attrs: {
    uri: string;
    caption: string;
    vfsPath?: string | null;
    blobHash?: string | null;
  }) => void;
  onMentionChange?: (sig: PmMentionSignal | null) => void;
  mentionOpen?: boolean;
  onMentionKeyDown?: (e: KeyboardEvent) => boolean;
  onCommentAnchor?: (anchor: {
    type: "text" | "block";
    quote?: string;
    block_index?: number;
    sub_block_id?: string;
  }) => void;
  editorRef?: { current: NotionEditorHandle | null };
  onToast?: (text: string, tone?: "default" | "ok" | "danger") => void;
}

interface SlashCmd {
  id: string;
  group: "basic" | "media";
  labelZh: string;
  labelEn: string;
  hintZh: string;
  hintEn: string;
  icon: IconName;
  badge?: string;
  keywords: string;
  convert?:
    | "paragraph"
    | "h1"
    | "h2"
    | "h3"
    | "bullet"
    | "ordered"
    | "task"
    | "blockquote"
    | "callout"
    | "code";
  action?: "hr" | "upload" | "pick_block" | "pick_vfs";
}

const SLASH_CMDS: SlashCmd[] = [
  {
    id: "paragraph",
    group: "basic",
    labelZh: "正文",
    labelEn: "Text",
    hintZh: "普通段落",
    hintEn: "Start writing plain text",
    icon: "fileText",
    badge: "T",
    keywords: "p text paragraph 正文 段落",
    convert: "paragraph",
  },
  {
    id: "h1",
    group: "basic",
    labelZh: "一级标题",
    labelEn: "Heading 1",
    hintZh: "# 大章节标题",
    hintEn: "# Big section heading",
    icon: "fileText",
    badge: "H1",
    keywords: "h1 title heading 标题 一级",
    convert: "h1",
  },
  {
    id: "h2",
    group: "basic",
    labelZh: "二级标题",
    labelEn: "Heading 2",
    hintZh: "## 中标题",
    hintEn: "## Medium heading",
    icon: "fileText",
    badge: "H2",
    keywords: "h2 heading 标题 二级",
    convert: "h2",
  },
  {
    id: "h3",
    group: "basic",
    labelZh: "三级标题",
    labelEn: "Heading 3",
    hintZh: "### 小标题",
    hintEn: "### Small heading",
    icon: "fileText",
    badge: "H3",
    keywords: "h3 heading 标题 三级",
    convert: "h3",
  },
  {
    id: "task",
    group: "basic",
    labelZh: "待办列表",
    labelEn: "To-do list",
    hintZh: "[] 可勾选任务",
    hintEn: "Track tasks with checkboxes",
    icon: "checkSquare",
    keywords: "todo task checkbox 待办 任务 勾选",
    convert: "task",
  },
  {
    id: "bullet",
    group: "basic",
    labelZh: "无序列表",
    labelEn: "Bullet list",
    hintZh: "- 项目符号列表",
    hintEn: "Simple bulleted list",
    icon: "listView",
    keywords: "ul bullet list 无序 列表",
    convert: "bullet",
  },
  {
    id: "ordered",
    group: "basic",
    labelZh: "有序列表",
    labelEn: "Numbered list",
    hintZh: "1. 编号列表",
    hintEn: "List with numbering",
    icon: "listView",
    badge: "1.",
    keywords: "ol number ordered list 有序 编号 列表",
    convert: "ordered",
  },
  {
    id: "blockquote",
    group: "basic",
    labelZh: "引用",
    labelEn: "Quote",
    hintZh: "> 引用一段文字",
    hintEn: "Capture a quote",
    icon: "quote",
    keywords: "quote blockquote 引用",
    convert: "blockquote",
  },
  {
    id: "callout",
    group: "basic",
    labelZh: "提示框",
    labelEn: "Callout",
    hintZh: "带图标的重点说明",
    hintEn: "Make writing stand out",
    icon: "spark",
    keywords: "callout note tip 提示 高亮",
    convert: "callout",
  },
  {
    id: "code",
    group: "basic",
    labelZh: "代码块",
    labelEn: "Code",
    hintZh: "``` 等宽代码片段",
    hintEn: "Capture a code snippet",
    icon: "code",
    keywords: "code snippet fence 代码",
    convert: "code",
  },
  {
    id: "hr",
    group: "basic",
    labelZh: "分割线",
    labelEn: "Divider",
    hintZh: "--- 视觉分隔线",
    hintEn: "Visually divide blocks",
    icon: "minus",
    keywords: "divider hr rule line 分割线",
    action: "hr",
  },
  {
    id: "upload",
    group: "media",
    labelZh: "上传图片 / 文件",
    labelEn: "Image or file",
    hintZh: "图片、CSV/TSV、PDF、音视频…",
    hintEn: "Image, CSV/TSV, PDF, media…",
    icon: "upload",
    keywords: "upload image photo file csv tsv pdf media 上传 图片 文件 附件",
    action: "upload",
  },
  {
    id: "pick_block",
    group: "media",
    labelZh: "嵌入工作区 Block",
    labelEn: "Embed block",
    hintZh: "引用已有文档 / 产物 / 表格",
    hintEn: "Embed doc, artifact, or file block",
    icon: "layers",
    keywords: "block embed ref doc artifact 嵌入 块 引用",
    action: "pick_block",
  },
  {
    id: "pick_vfs",
    group: "media",
    labelZh: "嵌入 VFS 文件",
    labelEn: "Embed VFS file",
    hintZh: "从工作区文件库插入实时预览",
    hintEn: "Live preview from workspace VFS",
    icon: "folder",
    keywords: "vfs file workspace 文件 工作区",
    action: "pick_vfs",
  },
];

function clampFixedPopover(
  x: number,
  topY: number,
  bottomY: number,
  width: number,
  height: number,
  preferAbove = false
): { left: number; top: number } {
  const vw = typeof window !== "undefined" ? window.innerWidth : 1200;
  const vh = typeof window !== "undefined" ? window.innerHeight : 800;
  const left = Math.max(10, Math.min(x, vw - width - 10));
  const fitsBelow = bottomY + 6 + height <= vh - 12;
  const fitsAbove = topY - 6 - height >= 12;
  let top: number;
  if (preferAbove) {
    top = fitsAbove ? topY - height - 6 : Math.min(bottomY + 6, vh - height - 12);
  } else {
    top = fitsBelow ? bottomY + 6 : fitsAbove ? topY - height - 6 : Math.max(12, vh - height - 12);
  }
  return { left, top: Math.max(10, top) };
}

export function NotionEditor({
  mode,
  initialDoc,
  initialMarkdown = "",
  placeholder = "",
  readOnly = false,
  showGutter = mode === "doc",
  compact = false,
  onChange,
  onSubmit,
  onUploadFiles,
  onRemoveEmbed,
  onMentionChange,
  mentionOpen = false,
  onMentionKeyDown,
  onCommentAnchor,
  editorRef,
  onToast,
}: NotionEditorProps) {
  const { locale } = useI18n();
  const zh = locale === "zh";
  const markdownActions = useContext(MarkdownActionsContext);

  const hostRef = useRef<HTMLDivElement>(null);
  const viewRef = useRef<EditorView | null>(null);
  const uploadInputRef = useRef<HTMLInputElement>(null);

  // Refs to avoid recreating EditorView on callback prop identity changes
  const localeRef = useRef(locale);
  localeRef.current = locale;
  const mdActionsRef = useRef(markdownActions);
  mdActionsRef.current = markdownActions;
  const placeholderRef = useRef(placeholder);
  placeholderRef.current = placeholder;
  const onChangeRef = useRef(onChange);
  onChangeRef.current = onChange;
  const onSubmitRef = useRef(onSubmit);
  onSubmitRef.current = onSubmit;
  const onUploadRef = useRef(onUploadFiles);
  onUploadRef.current = onUploadFiles;
  const onRemoveEmbedRef = useRef(onRemoveEmbed);
  onRemoveEmbedRef.current = onRemoveEmbed;
  const onMentionRef = useRef(onMentionChange);
  onMentionRef.current = onMentionChange;
  const mentionOpenRef = useRef(mentionOpen);
  mentionOpenRef.current = mentionOpen;
  const onMentionKeyDownRef = useRef(onMentionKeyDown);
  onMentionKeyDownRef.current = onMentionKeyDown;
  const onToastRef = useRef(onToast);
  onToastRef.current = onToast;

  // Floating Bubble Toolbar state (position: fixed)
  const [bubble, setBubble] = useState<{
    left: number;
    top: number;
    strong: boolean;
    em: boolean;
    strike: boolean;
    code: boolean;
    link: boolean;
    blockKind: string;
  } | null>(null);
  const [linkPromptOpen, setLinkPromptOpen] = useState(false);
  const [linkDraft, setLinkDraft] = useState("");
  const [turnMenuOpen, setTurnMenuOpen] = useState(false);
  const linkPromptOpenRef = useRef(false);
  linkPromptOpenRef.current = linkPromptOpen;
  const turnMenuOpenRef = useRef(false);
  turnMenuOpenRef.current = turnMenuOpen;
  const slashPopRef = useRef<HTMLDivElement>(null);

  // Floating Slash / Insert Menu state (position: fixed)
  const [slash, setSlash] = useState<{
    from: number | null;
    to: number | null;
    insertAfterBlockIdx: number | null;
    query: string;
    left: number;
    top: number;
    subPicker: null | "block" | "vfs";
  } | null>(null);
  const [slashIdx, setSlashIdx] = useState(0);
  const [pickerBlocks, setPickerBlocks] = useState<BlockView[]>([]);
  const [pickerFiles, setPickerFiles] = useState<VfsEntryInfo[]>([]);
  const [pickerQuery, setPickerQuery] = useState("");

  // Floating Left-Margin Block Gutter & Drag Reorder state
  const [hoveredBlock, setHoveredBlock] = useState<{
    idx: number;
    top: number;
    left: number;
  } | null>(null);
  const [blockMenu, setBlockMenu] = useState<{
    idx: number;
    left: number;
    top: number;
  } | null>(null);
  const [dragState, setDragState] = useState<{
    fromIdx: number;
    dropBeforeIdx: number;
    lineTop: number;
    lineLeft: number;
    lineWidth: number;
  } | null>(null);
  const dragRef = useRef<{
    pointerId: number;
    fromIdx: number;
  } | null>(null);

  const [uploading, setUploading] = useState(false);

  const isPopupOpenRef = useRef(false);
  isPopupOpenRef.current = Boolean(slash || mentionOpen || linkPromptOpen);

  const filteredSlash = useMemo(() => {
    if (!slash) return [];
    const q = slash.query.trim().toLowerCase();
    if (!q) return SLASH_CMDS;
    return SLASH_CMDS.filter(
      (c) =>
        c.labelZh.toLowerCase().includes(q) ||
        c.labelEn.toLowerCase().includes(q) ||
        c.keywords.toLowerCase().includes(q)
    );
  }, [slash]);

  useEffect(() => {
    setSlashIdx(0);
  }, [slash?.query, slash?.from]);

  // Keep keyboard-selected slash item scrolled into view
  useEffect(() => {
    if (!slash || slash.subPicker) return;
    const active = slashPopRef.current?.querySelector(".nbf-slash-item.is-active") as HTMLElement | null;
    active?.scrollIntoView({ block: "nearest" });
  }, [slashIdx, slash]);

  const slashStateRef = useRef(slash);
  slashStateRef.current = slash;
  const filteredSlashRef = useRef(filteredSlash);
  filteredSlashRef.current = filteredSlash;
  const slashIdxRef = useRef(slashIdx);
  slashIdxRef.current = slashIdx;

  // Insert an embed node cleanly at caret or after a top-level block index
  const insertEmbedNode = useCallback(
    (
      attrs: { uri: string; caption: string; vfsPath?: string | null; blobHash?: string | null },
      afterIdx: number | null = null
    ) => {
      const view = viewRef.current;
      if (!view) return;
      const node = S.nodes.embed.create({
        uri: attrs.uri,
        caption: attrs.caption,
        vfsPath: attrs.vfsPath ?? null,
        blobHash: attrs.blobHash ?? null,
      });
      if (afterIdx !== null) {
        insertBlockAfterIndex(view, afterIdx, node);
        return;
      }
      const { state } = view;
      const { $from } = state.selection;
      const tr = state.tr;
      // If sitting on an empty paragraph, replace it with the embed + paragraph below
      if ($from.parent.type === S.nodes.paragraph && $from.parent.content.size === 0 && $from.depth === 1) {
        const start = $from.before(1);
        const end = $from.after(1);
        const para = S.nodes.paragraph.create();
        tr.replaceWith(start, end, [node, para]);
        const targetPos = Math.min(start + node.nodeSize + 1, tr.doc.content.size);
        tr.setSelection(TextSelection.near(tr.doc.resolve(targetPos), 1));
      } else {
        const insertPos = $from.depth >= 1 ? $from.after(1) : state.doc.content.size;
        tr.insert(insertPos, node);
        const afterEmbed = insertPos + node.nodeSize;
        const nextNode = afterEmbed < tr.doc.content.size ? tr.doc.nodeAt(afterEmbed) : null;
        if (!nextNode || !nextNode.isTextblock) {
          tr.insert(afterEmbed, S.nodes.paragraph.create());
        }
        const targetPos = Math.min(afterEmbed + 1, tr.doc.content.size);
        tr.setSelection(TextSelection.near(tr.doc.resolve(targetPos), 1));
      }
      view.dispatch(tr.scrollIntoView());
      view.focus();
    },
    []
  );

  // Upload files & insert inline embed nodes without losing focus
  const uploadAndInsertFiles = useCallback(
    async (files: File[], afterIdx: number | null = null) => {
      const valid = files.filter((f) => f && f.size > 0);
      if (!valid.length) return;
      if (onUploadRef.current) {
        const customResult = await onUploadRef.current(valid);
        if (Array.isArray(customResult)) {
          for (const item of customResult) {
            insertEmbedNode(item, afterIdx);
          }
        }
        return;
      }
      setUploading(true);
      try {
        for (const file of valid) {
          const mime = file.type || "application/octet-stream";
          const q = new URLSearchParams({
            filename: file.name || "upload.bin",
            save_tmp: "true",
          }).toString();
          const res = await apiFetch<{
            filename: string;
            content_hash: string;
            vfs_path?: string | null;
          }>(`/attachments?${q}`, {
            method: "POST",
            headers: { "Content-Type": mime },
            body: file,
          });
          const uri = res.vfs_path ? `vfs://${res.vfs_path}` : `blob://${res.content_hash}`;
          insertEmbedNode(
            {
              uri,
              caption: res.filename || file.name || "file",
              vfsPath: res.vfs_path ?? null,
              blobHash: res.content_hash ?? null,
            },
            afterIdx
          );
        }
      } catch (e) {
        onToastRef.current?.(errorMessage(e), "danger");
      } finally {
        setUploading(false);
      }
    },
    [insertEmbedNode]
  );

  const pendingUploadAfterIdxRef = useRef<number | null>(null);

  const executeSlashCmd = useCallback(
    (cmd: SlashCmd) => {
      const view = viewRef.current;
      const curSlash = slashStateRef.current;
      if (!view || !curSlash) return;

      // Remove `/query` text if triggered by typing
      if (curSlash.from !== null && curSlash.to !== null) {
        const tr = view.state.tr.delete(curSlash.from, curSlash.to);
        view.dispatch(tr);
      }

      if (cmd.action === "upload") {
        pendingUploadAfterIdxRef.current = curSlash.insertAfterBlockIdx;
        setSlash(null);
        uploadInputRef.current?.click();
        return;
      }
      if (cmd.action === "pick_block") {
        setSlash({ ...curSlash, from: null, to: null, subPicker: "block" });
        return;
      }
      if (cmd.action === "pick_vfs") {
        setSlash({ ...curSlash, from: null, to: null, subPicker: "vfs" });
        return;
      }

      if (cmd.action === "hr") {
        const hr = S.nodes.horizontal_rule.create();
        if (curSlash.insertAfterBlockIdx !== null) {
          insertBlockAfterIndex(view, curSlash.insertAfterBlockIdx, hr);
        } else {
          const { $from } = view.state.selection;
          const pos = $from.depth >= 1 ? $from.after(1) : view.state.doc.content.size;
          const tr = view.state.tr.insert(pos, [hr, S.nodes.paragraph.create()]);
          tr.setSelection(TextSelection.create(tr.doc, Math.min(pos + hr.nodeSize + 1, tr.doc.content.size)));
          view.dispatch(tr.scrollIntoView());
        }
        setSlash(null);
        view.focus();
        return;
      }

      if (cmd.convert) {
        if (curSlash.insertAfterBlockIdx !== null) {
          // Insert a fresh paragraph below that block first, then convert it
          insertBlockAfterIndex(view, curSlash.insertAfterBlockIdx, S.nodes.paragraph.create());
        }
        convertBlockTo(view, cmd.convert);
        setSlash(null);
        view.focus();
      }
    },
    []
  );
  const executeSlashRef = useRef(executeSlashCmd);
  executeSlashRef.current = executeSlashCmd;

  // Lazy load blocks / files when sub-picker opens
  useEffect(() => {
    if (!slash?.subPicker) return;
    let alive = true;
    setPickerQuery("");
    if (slash.subPicker === "block") {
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
    } else if (slash.subPicker === "vfs") {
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
  }, [slash?.subPicker]);

  // Sync floating Bubble Toolbar & Slash / Mention popups on every ProseMirror state update
  const syncOverlays = useCallback((view: EditorView) => {
    const { state } = view;
    const { selection } = state;

    // 1. Selection Bubble Toolbar (non-empty text selection, not inside code_block)
    if (
      !readOnly &&
      !selection.empty &&
      selection instanceof TextSelection &&
      selection.$from.parent.type !== S.nodes.code_block &&
      view.hasFocus()
    ) {
      try {
        const startC = view.coordsAtPos(selection.from);
        const endC = view.coordsAtPos(selection.to);
        const midX = (startC.left + endC.right) / 2 - 150;
        const pos = clampFixedPopover(midX, Math.min(startC.top, endC.top), Math.max(startC.bottom, endC.bottom), 320, 40, true);
        setBubble({
          left: pos.left,
          top: pos.top,
          strong: isMarkActive(state, S.marks.strong),
          em: isMarkActive(state, S.marks.em),
          strike: isMarkActive(state, S.marks.strike),
          code: isMarkActive(state, S.marks.code),
          link: isMarkActive(state, S.marks.link),
          blockKind: activeBlockKind(state),
        });
      } catch {
        setBubble(null);
      }
    } else if (!linkPromptOpenRef.current && !turnMenuOpenRef.current) {
      setBubble(null);
    }

    // 2. Slash menu (Doc mode) or Composer Mentions (/skills & @blocks/files)
    if (!readOnly && view.hasFocus()) {
      if (mode === "doc") {
        const hit = detectSlashOrMentionAtCaret(state, ["/"]);
        if (hit) {
          try {
            const coords = view.coordsAtPos(hit.to);
            const pos = clampFixedPopover(coords.left, coords.top, coords.bottom, 290, 310, false);
            setSlash((prev) => ({
              from: hit.from,
              to: hit.to,
              insertAfterBlockIdx: null,
              query: hit.query,
              left: pos.left,
              top: pos.top,
              subPicker: prev?.subPicker ?? null,
            }));
          } catch {}
        } else if (slashStateRef.current?.from !== null) {
          setSlash(null);
        }
      } else {
        const hit = detectSlashOrMentionAtCaret(state, ["/", "@"]);
        if (hit) {
          try {
            const coords = view.coordsAtPos(hit.to);
            onMentionRef.current?.({
              kind: hit.kind,
              from: hit.from,
              to: hit.to,
              query: hit.query,
              rect: { left: coords.left, top: coords.top, bottom: coords.bottom },
            });
          } catch {
            onMentionRef.current?.(null);
          }
        } else {
          onMentionRef.current?.(null);
        }
      }
    }
  }, [mode, readOnly]);

  const syncOverlaysRef = useRef(syncOverlays);
  syncOverlaysRef.current = syncOverlays;

  // Mount ProseMirror EditorView ONCE
  useEffect(() => {
    const el = hostRef.current;
    if (!el) return;

    const startDoc = initialDoc ?? markdownToPmDoc(initialMarkdown);
    const openLinkDialog = () => {
      const v = viewRef.current;
      if (!v || v.state.selection.empty) return;
      const cur = v.state.selection.$from
        .marks()
        .find((m) => m.type === S.marks.link)?.attrs.href;
      setLinkDraft(typeof cur === "string" ? cur : "");
      setLinkPromptOpen(true);
    };

    const openSlashAtCaret = () => {
      const v = viewRef.current;
      if (!v) return;
      try {
        const c = v.coordsAtPos(v.state.selection.to);
        const pos = clampFixedPopover(c.left, c.top, c.bottom, 290, 310, mode === "composer");
        setSlash({
          from: null,
          to: null,
          insertAfterBlockIdx: null,
          query: "",
          left: pos.left,
          top: pos.top,
          subPicker: null,
        });
      } catch {}
    };

    const state = EditorState.create({
      doc: startDoc,
      plugins: [
        ...buildKeymaps({
          mode,
          onSubmitRef,
          onModK: openLinkDialog,
          onModSlash: openSlashAtCaret,
          isPopupOpenRef,
        }),
        buildPlaceholderPlugin(
          () => placeholderRef.current,
          mode === "doc"
            ? () => (localeRef.current === "zh" ? "输入 '/' 插入块…" : "Type '/' for commands…")
            : undefined
        ),
        buildAnchorHighlightPlugin(),
      ],
    });

    const view = new EditorView(el, {
      state,
      editable: () => !readOnly,
      nodeViews: buildNodeViews({
        getLocale: () => localeRef.current,
        getMarkdownActions: () => mdActionsRef.current,
        onRemoveEmbed: (attrs) => onRemoveEmbedRef.current?.(attrs),
        onToast: (m, t) => onToastRef.current?.(m, t),
      }),
      dispatchTransaction(tr) {
        const nextState = view.state.apply(tr);
        view.updateState(nextState);
        if (tr.docChanged) {
          onChangeRef.current?.(nextState.doc, pmDocToMarkdown(nextState.doc));
        }
        syncOverlaysRef.current(view);
      },
      handleDOMEvents: {
        keydown(_view, e) {
          // IME safety check (Chrome/Firefox isComposing + Safari keyCode 229)
          if (e.isComposing || e.keyCode === 229) return false;

          // Composer mention popover interception
          if (mode === "composer" && mentionOpenRef.current && onMentionKeyDownRef.current) {
            if (onMentionKeyDownRef.current(e)) return true;
          }

          // Slash menu keyboard navigation
          const curSlash = slashStateRef.current;
          if (curSlash && !curSlash.subPicker) {
            const list = filteredSlashRef.current;
            if (e.key === "ArrowDown" && list.length > 0) {
              e.preventDefault();
              setSlashIdx((i) => (i + 1) % list.length);
              return true;
            }
            if (e.key === "ArrowUp" && list.length > 0) {
              e.preventDefault();
              setSlashIdx((i) => (i - 1 + list.length) % list.length);
              return true;
            }
            if (e.key === "Escape") {
              e.preventDefault();
              setSlash(null);
              return true;
            }
            if ((e.key === "Enter" || e.key === "Tab") && !e.shiftKey && list[slashIdxRef.current]) {
              e.preventDefault();
              executeSlashRef.current(list[slashIdxRef.current]);
              return true;
            }
          }
          if (e.key === "Escape") {
            if (linkPromptOpenRef.current || turnMenuOpenRef.current) {
              e.preventDefault();
              setLinkPromptOpen(false);
              setTurnMenuOpen(false);
              return true;
            }
          }
          return false;
        },
        blur() {
          window.setTimeout(() => {
            const active = document.activeElement as HTMLElement | null;
            if (active?.closest(".pm-bubble, .pm-slash-pop, .pm-block-menu, .pm-gutter")) return;
            if (!linkPromptOpenRef.current && !turnMenuOpenRef.current) {
              setBubble(null);
            }
          }, 120);
          return false;
        },
      },
      handlePaste(v, e) {
        const files = e.clipboardData?.files;
        if (files && files.length > 0) {
          e.preventDefault();
          void uploadAndInsertFiles(Array.from(files), null);
          return true;
        }
        // Smart Markdown paste when plain text has Markdown block syntax and no HTML rich copy
        const html = e.clipboardData?.getData("text/html") || "";
        const plain = e.clipboardData?.getData("text/plain") || "";
        if (
          !html &&
          plain &&
          v.state.selection.$from.parent.type !== S.nodes.code_block &&
          (/^#{1,3}\s|^```|^[-*]\s+\[[ xX]\]|^[-*]\s+|^\d+\.\s+|^>\s|^!\[[^\]]*\]\([^)]+\)/m.test(
            plain
          ) ||
            plain.includes("\n\n"))
        ) {
          e.preventDefault();
          const parsed = markdownToPmDoc(plain);
          const { $from } = v.state.selection;
          const isSingleEmptyPara =
            v.state.selection.empty &&
            $from.depth === 1 &&
            $from.parent.type === S.nodes.paragraph &&
            $from.parent.content.size === 0;
          const tr = v.state.tr;
          if (isSingleEmptyPara) {
            const from = $from.before(1);
            const to = $from.after(1);
            tr.replaceWith(from, to, parsed.content);
            const endPos = Math.min(from + parsed.content.size - 1, tr.doc.content.size);
            if (endPos >= 1) tr.setSelection(TextSelection.near(tr.doc.resolve(endPos), -1));
          } else {
            tr.replaceSelectionWith(parsed.firstChild || S.nodes.paragraph.create());
            let insertPos = tr.selection.to;
            for (let i = 1; i < parsed.childCount; i++) {
              const child = parsed.child(i);
              const pos = Math.min(insertPos, tr.doc.content.size);
              tr.insert(pos, child);
              insertPos = pos + child.nodeSize;
            }
          }
          v.dispatch(tr.scrollIntoView());
          return true;
        }
        return false;
      },
      handleDrop(_v, e) {
        const files = e.dataTransfer?.files;
        if (files && files.length > 0) {
          e.preventDefault();
          e.stopPropagation();
          void uploadAndInsertFiles(Array.from(files), null);
          return true;
        }
        return false;
      },
    });

    viewRef.current = view;

    return () => {
      view.destroy();
      viewRef.current = null;
    };
  }, [mode, readOnly]);

  // Expose imperative handle
  useEffect(() => {
    if (!editorRef) return;
    editorRef.current = {
      focus: () => viewRef.current?.focus(),
      focusEnd: () => {
        if (viewRef.current) focusEndEnsureParagraph(viewRef.current);
      },
      getDoc: () => viewRef.current?.state.doc ?? null,
      getMarkdown: () => (viewRef.current ? pmDocToMarkdown(viewRef.current.state.doc) : ""),
      getSubBlocks: () => (viewRef.current ? pmDocToSubBlocks(viewRef.current.state.doc) : []),
      setMarkdown: (md: string) => {
        const view = viewRef.current;
        if (!view) return;
        const nextDoc = markdownToPmDoc(md);
        const tr = view.state.tr.replaceWith(0, view.state.doc.content.size, nextDoc.content);
        tr.setMeta("addToHistory", false);
        view.updateState(view.state.apply(tr));
      },
      setChildren: (children: BlockView[], fallbackMd?: string | null) => {
        const view = viewRef.current;
        if (!view) return;
        const nextDoc = childrenToPmDoc(children, fallbackMd);
        const tr = view.state.tr.replaceWith(0, view.state.doc.content.size, nextDoc.content);
        tr.setMeta("addToHistory", false);
        view.updateState(view.state.apply(tr));
      },
      insertEmbed: (attrs) => insertEmbedNode(attrs, null),
      replaceRangeWithEmbed: (from, to, attrs) => {
        const view = viewRef.current;
        if (!view) return;
        const safeFrom = Math.max(0, Math.min(from, view.state.doc.content.size));
        const safeTo = Math.max(safeFrom, Math.min(to, view.state.doc.content.size));
        const tr = view.state.tr.delete(safeFrom, safeTo);
        const node = S.nodes.embed.create({
          uri: attrs.uri,
          caption: attrs.caption,
          vfsPath: attrs.vfsPath ?? null,
          blobHash: attrs.blobHash ?? null,
        });
        const $pos = tr.doc.resolve(Math.min(safeFrom, tr.doc.content.size));
        if ($pos.parent.type === S.nodes.paragraph && $pos.parent.content.size === 0 && $pos.depth === 1) {
          const start = $pos.before(1);
          const end = $pos.after(1);
          tr.replaceWith(start, end, [node, S.nodes.paragraph.create()]);
          const selPos = Math.min(start + node.nodeSize + 1, tr.doc.content.size);
          tr.setSelection(TextSelection.near(tr.doc.resolve(selPos), 1));
        } else {
          const insertPos = $pos.depth >= 1 ? $pos.after(1) : tr.doc.content.size;
          tr.insert(insertPos, node);
          const afterEmbed = insertPos + node.nodeSize;
          const nextNode = afterEmbed < tr.doc.content.size ? tr.doc.nodeAt(afterEmbed) : null;
          if (!nextNode || !nextNode.isTextblock) {
            tr.insert(afterEmbed, S.nodes.paragraph.create());
          }
          const selPos = Math.min(afterEmbed + 1, tr.doc.content.size);
          tr.setSelection(TextSelection.near(tr.doc.resolve(selPos), 1));
        }
        view.dispatch(tr.scrollIntoView());
        view.focus();
      },
      replaceRange: (from, to, text) => {
        const view = viewRef.current;
        if (!view) return;
        const safeFrom = Math.max(0, Math.min(from, view.state.doc.content.size));
        const safeTo = Math.max(safeFrom, Math.min(to, view.state.doc.content.size));
        const tr = view.state.tr.insertText(text, safeFrom, safeTo);
        view.dispatch(tr.scrollIntoView());
        view.focus();
      },
      insertAtCaret: (text) => {
        const view = viewRef.current;
        if (!view) return;
        const tr = view.state.tr.insertText(text);
        view.dispatch(tr.scrollIntoView());
        view.focus();
      },
      scrollToAnchor: ({ subBlockId, blockIndex, quote }) => {
        const view = viewRef.current;
        if (!view) return false;
        let matchRange: { from: number; to: number } | null = null;
        if (subBlockId) {
          view.state.doc.descendants((node, pos) => {
            if (matchRange) return false;
            if (node.attrs && node.attrs.blockId === subBlockId) {
              matchRange = { from: pos, to: pos + node.nodeSize };
              return false;
            }
            return true;
          });
        }
        if (!matchRange && quote && quote.trim()) {
          const needle = quote.trim().toLowerCase();
          view.state.doc.forEach((node, offset) => {
            if (matchRange) return;
            if (node.textContent.toLowerCase().includes(needle)) {
              matchRange = { from: offset, to: offset + node.nodeSize };
            }
          });
        }
        if (!matchRange && typeof blockIndex === "number" && blockIndex >= 0 && blockIndex < view.state.doc.childCount) {
          let idx = 0;
          view.state.doc.forEach((node, offset) => {
            if (idx === blockIndex) {
              matchRange = { from: offset, to: offset + node.nodeSize };
            }
            idx += 1;
          });
        }
        if (!matchRange) return false;
        const { from, to } = matchRange as { from: number; to: number };
        const tr = view.state.tr.setMeta(anchorHighlightKey, { from, to }).setMeta("addToHistory", false);
        view.dispatch(tr);
        const domNode = view.nodeDOM(from);
        if (domNode instanceof HTMLElement) {
          domNode.scrollIntoView({ behavior: "smooth", block: "center" });
        }
        window.setTimeout(() => {
          const curView = viewRef.current;
          if (!curView) return;
          const curRange = anchorHighlightKey.getState(curView.state);
          if (curRange && curRange.from === from && curRange.to === to) {
            curView.dispatch(
              curView.state.tr.setMeta(anchorHighlightKey, null).setMeta("addToHistory", false)
            );
          }
        }, 2000);
        return true;
      },
      openInsertMenu: (anchorRect?: DOMRect) => {
        const view = viewRef.current;
        if (anchorRect) {
          const pos = clampFixedPopover(
            anchorRect.left,
            anchorRect.top,
            anchorRect.bottom,
            290,
            320,
            mode === "composer"
          );
          setSlash({
            from: null,
            to: null,
            insertAfterBlockIdx: null,
            query: "",
            left: pos.left,
            top: pos.top,
            subPicker: null,
          });
          return;
        }
        if (view) {
          try {
            const c = view.coordsAtPos(view.state.selection.to);
            const pos = clampFixedPopover(c.left, c.top, c.bottom, 290, 320, mode === "composer");
            setSlash({
              from: null,
              to: null,
              insertAfterBlockIdx: null,
              query: "",
              left: pos.left,
              top: pos.top,
              subPicker: null,
            });
          } catch {}
        }
      },
    };
  }, [editorRef, insertEmbedNode, mode]);

  // Close popovers on outside click
  useEffect(() => {
    if (!slash && !blockMenu && !turnMenuOpen && !linkPromptOpen) return;
    const onDown = (e: MouseEvent) => {
      const t = e.target as HTMLElement | null;
      if (t?.closest(".pm-slash-pop, .pm-block-menu, .pm-bubble, .pm-gutter")) return;
      setSlash(null);
      setBlockMenu(null);
      setTurnMenuOpen(false);
      setLinkPromptOpen(false);
    };
    document.addEventListener("mousedown", onDown);
    return () => document.removeEventListener("mousedown", onDown);
  }, [slash, blockMenu, turnMenuOpen, linkPromptOpen]);

  // Track hovered top-level block for floating left-margin Notion gutter (dead-zone free & optically aligned)
  const handleHostMouseMove = useCallback(
    (e: MouseEvent) => {
      if (!showGutter || readOnly || dragRef.current) return;
      const view = viewRef.current;
      const host = hostRef.current;
      if (!view || !host) return;
      const children = Array.from(view.dom.children) as HTMLElement[];
      if (children.length === 0) return;
      const hostRect = host.getBoundingClientRect();
      const y = e.clientY;

      // Pick exact block under pointer or nearest block (no flicker in vertical margins between headings/blocks)
      let bestIdx = -1;
      let bestDist = Infinity;
      for (let i = 0; i < children.length; i++) {
        const r = children[i].getBoundingClientRect();
        if (y >= r.top && y <= r.bottom) {
          bestIdx = i;
          bestDist = 0;
          break;
        }
        const d = y < r.top ? r.top - y : y - r.bottom;
        if (d < bestDist) {
          bestDist = d;
          bestIdx = i;
        }
      }
      if (bestIdx < 0 || bestDist > 42) return;

      const el = children[bestIdx];
      const r = el.getBoundingClientRect();
      const tag = el.tagName;
      let opticalOffset = 2;
      if (tag === "H1") opticalOffset = 6;
      else if (tag === "H2") opticalOffset = 4;
      else if (tag === "H3") opticalOffset = 2;
      else if (el.classList.contains("pm-callout")) opticalOffset = 13;
      else if (el.classList.contains("pm-code-wrap")) opticalOffset = 6;
      else if (tag === "HR") opticalOffset = Math.max(0, Math.round(r.height / 2) - 11);
      else if (el.classList.contains("pm-embed-block")) opticalOffset = 6;

      const nextTop = Math.round(r.top - hostRect.top + opticalOffset);
      setHoveredBlock((prev) =>
        prev && prev.idx === bestIdx && Math.abs(prev.top - nextTop) < 2
          ? prev
          : { idx: bestIdx, top: nextTop, left: 0 }
      );
    },
    [showGutter, readOnly]
  );

  // Pointer drag-and-drop for top-level Notion blocks via the ⋮⋮ gutter handle
  const computeDropVisual = useCallback((clientY: number) => {
    const view = viewRef.current;
    if (!view) return null;
    const children = Array.from(view.dom.children) as HTMLElement[];
    if (children.length === 0) return null;
    const editorRect = view.dom.getBoundingClientRect();
    let dropBeforeIdx = children.length;
    let lineTop = children[children.length - 1].getBoundingClientRect().bottom + 2;
    for (let i = 0; i < children.length; i++) {
      const r = children[i].getBoundingClientRect();
      if (clientY < r.top + r.height / 2) {
        dropBeforeIdx = i;
        lineTop = r.top - 2;
        break;
      }
    }
    return {
      dropBeforeIdx,
      lineTop,
      lineLeft: editorRect.left,
      lineWidth: editorRect.width,
    };
  }, []);

  useEffect(() => {
    if (!dragState) return;
    const onMove = (e: PointerEvent) => {
      const active = dragRef.current;
      if (!active || e.pointerId !== active.pointerId) return;
      const vis = computeDropVisual(e.clientY);
      if (vis) setDragState({ fromIdx: active.fromIdx, ...vis });
    };
    const onUp = (e: PointerEvent) => {
      const active = dragRef.current;
      if (!active || e.pointerId !== active.pointerId) return;
      dragRef.current = null;
      document.documentElement.classList.remove("nbf-is-dragging");
      const vis = computeDropVisual(e.clientY);
      setDragState(null);
      if (vis && viewRef.current) {
        moveTopLevelBlock(viewRef.current, active.fromIdx, vis.dropBeforeIdx);
      }
    };
    const onCancel = () => {
      dragRef.current = null;
      document.documentElement.classList.remove("nbf-is-dragging");
      setDragState(null);
    };
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        e.preventDefault();
        onCancel();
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
  }, [Boolean(dragState), computeDropVisual]);

  const onGutterHandlePointerDown = (idx: number, e: PointerEvent) => {
    if (e.button !== 0 || readOnly) return;
    e.preventDefault();
    const startX = e.clientX;
    const startY = e.clientY;
    const btnRect = (e.currentTarget as HTMLElement).getBoundingClientRect();
    let startedDrag = false;

    const onEarlyMove = (mv: PointerEvent) => {
      if (Math.hypot(mv.clientX - startX, mv.clientY - startY) > 4) {
        startedDrag = true;
        document.removeEventListener("pointermove", onEarlyMove);
        document.removeEventListener("pointerup", onEarlyUp);
        dragRef.current = { pointerId: e.pointerId, fromIdx: idx };
        document.documentElement.classList.add("nbf-is-dragging");
        setBlockMenu(null);
        setSlash(null);
        const vis = computeDropVisual(mv.clientY);
        if (vis) setDragState({ fromIdx: idx, ...vis });
      }
    };
    const onEarlyUp = () => {
      document.removeEventListener("pointermove", onEarlyMove);
      document.removeEventListener("pointerup", onEarlyUp);
      if (!startedDrag) {
        const pos = clampFixedPopover(btnRect.left, btnRect.top, btnRect.bottom, 184, 210, false);
        setSlash(null);
        setBlockMenu((cur) => (cur?.idx === idx ? null : { idx, left: pos.left, top: pos.top }));
      }
    };
    document.addEventListener("pointermove", onEarlyMove);
    document.addEventListener("pointerup", onEarlyUp);
  };

  const turnLabel = (kind: string) => {
    switch (kind) {
      case "h1":
        return "H1";
      case "h2":
        return "H2";
      case "h3":
        return "H3";
      case "bullet":
        return zh ? "列表" : "Bullet";
      case "ordered":
        return zh ? "编号" : "Number";
      case "task":
        return zh ? "待办" : "To-do";
      case "blockquote":
        return zh ? "引用" : "Quote";
      case "callout":
        return zh ? "提示" : "Callout";
      case "code":
        return zh ? "代码" : "Code";
      default:
        return zh ? "正文" : "Text";
    }
  };

  return (
    <div
      class={`pm-editor-shell pm-mode-${mode} ${showGutter ? "has-gutter" : ""} ${compact ? "is-compact" : ""}`}
      onMouseMove={handleHostMouseMove}
      onMouseLeave={() => {
        if (!blockMenu && !dragRef.current) setHoveredBlock(null);
      }}
    >
      <input
        ref={uploadInputRef}
        type="file"
        multiple
        hidden
        onChange={(e) => {
          const list = Array.from(e.currentTarget.files || []);
          const afterIdx = pendingUploadAfterIdxRef.current;
          pendingUploadAfterIdxRef.current = null;
          if (list.length > 0) void uploadAndInsertFiles(list, afterIdx);
          e.currentTarget.value = "";
        }}
      />

      {/* Floating Left-Margin Block Gutter (+ and ⋮⋮ drag handle) */}
      {showGutter && !readOnly && hoveredBlock && (
        <div
          class="pm-gutter"
          style={`top:${hoveredBlock.top}px`}
          onMouseDown={(e) => e.preventDefault()}
        >
          <button
            type="button"
            class="pm-gutter-btn"
            title={zh ? "在下方插入块" : "Insert block below"}
            aria-label={zh ? "插入块" : "Insert block"}
            onClick={(e) => {
              const r = (e.currentTarget as HTMLElement).getBoundingClientRect();
              const pos = clampFixedPopover(r.right + 6, r.top, r.bottom, 290, 320, false);
              setBlockMenu(null);
              setSlash({
                from: null,
                to: null,
                insertAfterBlockIdx: hoveredBlock.idx,
                query: "",
                left: pos.left,
                top: pos.top,
                subPicker: null,
              });
            }}
          >
            <Icon n="plus" s={13} />
          </button>
          <button
            type="button"
            class="pm-gutter-btn pm-drag-handle"
            title={zh ? "拖动排序，或点击操作块" : "Drag to move, click for options"}
            aria-label={zh ? "拖动或操作块" : "Drag or manage block"}
            onPointerDown={(e) => onGutterHandlePointerDown(hoveredBlock.idx, e)}
          >
            <Icon n="grip" s={13} />
          </button>
        </div>
      )}

      {/* ProseMirror DOM mount */}
      <div ref={hostRef} class="pm-host" />

      {uploading && (
        <div class="pm-upload-status xs muted">
          {zh ? "正在上传并内联插入文件…" : "Uploading & embedding file…"}
        </div>
      )}

      {/* Live Drag Drop Indicator Line (position: fixed) */}
      {dragState && (
        <div
          class="pm-drop-line"
          style={`top:${dragState.lineTop}px;left:${dragState.lineLeft}px;width:${dragState.lineWidth}px`}
        />
      )}

      {/* Selection Bubble Formatting Toolbar (position: fixed, never clipped) */}
      {bubble && !readOnly && (
        <div
          class="pm-bubble"
          style={`left:${bubble.left}px;top:${bubble.top}px`}
          onMouseDown={(e) => {
            if (!(e.target as HTMLElement)?.closest("input")) e.preventDefault();
          }}
        >
          {linkPromptOpen ? (
            <form
              class="pm-link-form"
              onSubmit={(e) => {
                e.preventDefault();
                if (viewRef.current) toggleLinkMark(viewRef.current, linkDraft);
                setLinkPromptOpen(false);
                viewRef.current?.focus();
              }}
            >
              <input
                type="text"
                class="pm-link-input"
                autoFocus
                value={linkDraft}
                placeholder="https://…"
                onInput={(e) => setLinkDraft(e.currentTarget.value)}
                onKeyDown={(e) => {
                  if (e.key === "Escape") {
                    e.preventDefault();
                    setLinkPromptOpen(false);
                    viewRef.current?.focus();
                  }
                }}
              />
              <button type="submit" class="pm-bubble-btn is-active">
                <Icon n="check" s={12} />
              </button>
              {bubble.link && (
                <button
                  type="button"
                  class="pm-bubble-btn"
                  title={zh ? "移除链接" : "Remove link"}
                  onClick={() => {
                    if (viewRef.current) toggleLinkMark(viewRef.current, "");
                    setLinkPromptOpen(false);
                    viewRef.current?.focus();
                  }}
                >
                  <Icon n="x" s={12} />
                </button>
              )}
            </form>
          ) : (
            <>
              <div class="pm-bubble-group">
                <button
                  type="button"
                  class={`pm-bubble-btn pm-bubble-turn ${turnMenuOpen ? "is-active" : ""}`}
                  onClick={() => setTurnMenuOpen((v) => !v)}
                >
                  <span>{turnLabel(bubble.blockKind)}</span>
                  <Icon n="chevronDown" s={11} />
                </button>
                {turnMenuOpen && (
                  <div class="pm-turn-dropdown">
                    {(
                      [
                        ["paragraph", zh ? "正文" : "Text"],
                        ["h1", zh ? "一级标题" : "Heading 1"],
                        ["h2", zh ? "二级标题" : "Heading 2"],
                        ["h3", zh ? "三级标题" : "Heading 3"],
                        ["task", zh ? "待办列表" : "To-do"],
                        ["bullet", zh ? "无序列表" : "Bullet list"],
                        ["ordered", zh ? "有序列表" : "Numbered"],
                        ["blockquote", zh ? "引用" : "Quote"],
                        ["callout", zh ? "提示框" : "Callout"],
                        ["code", zh ? "代码块" : "Code"],
                      ] as const
                    ).map(([k, lbl]) => (
                      <button
                        key={k}
                        type="button"
                        class={`pm-turn-item ${bubble.blockKind === k ? "is-active" : ""}`}
                        onClick={() => {
                          if (viewRef.current) convertBlockTo(viewRef.current, k);
                          setTurnMenuOpen(false);
                          viewRef.current?.focus();
                        }}
                      >
                        {lbl}
                      </button>
                    ))}
                  </div>
                )}
              </div>
              <span class="pm-bubble-sep" />
              <button
                type="button"
                class={`pm-bubble-btn ${bubble.strong ? "is-active" : ""}`}
                title={zh ? "加粗 (⌘B)" : "Bold (⌘B)"}
                onClick={() => {
                  const v = viewRef.current;
                  if (v) toggleMark(S.marks.strong)(v.state, v.dispatch);
                }}
              >
                <strong>B</strong>
              </button>
              <button
                type="button"
                class={`pm-bubble-btn ${bubble.em ? "is-active" : ""}`}
                title={zh ? "斜体 (⌘I)" : "Italic (⌘I)"}
                onClick={() => {
                  const v = viewRef.current;
                  if (v) toggleMark(S.marks.em)(v.state, v.dispatch);
                }}
              >
                <em>I</em>
              </button>
              <button
                type="button"
                class={`pm-bubble-btn ${bubble.strike ? "is-active" : ""}`}
                title={zh ? "删除线 (⌘⇧S)" : "Strikethrough (⌘⇧S)"}
                onClick={() => {
                  const v = viewRef.current;
                  if (v) toggleMark(S.marks.strike)(v.state, v.dispatch);
                }}
              >
                <span style="text-decoration:line-through">S</span>
              </button>
              <button
                type="button"
                class={`pm-bubble-btn mono ${bubble.code ? "is-active" : ""}`}
                title={zh ? "行内代码 (⌘E)" : "Inline code (⌘E)"}
                onClick={() => {
                  const v = viewRef.current;
                  if (v) toggleMark(S.marks.code)(v.state, v.dispatch);
                }}
              >
                {"</>"}
              </button>
              <button
                type="button"
                class={`pm-bubble-btn ${bubble.link ? "is-active" : ""}`}
                title={zh ? "链接 (⌘K)" : "Link (⌘K)"}
                onClick={() => {
                  const v = viewRef.current;
                  const cur = v?.state.selection.$from
                    .marks()
                    .find((m) => m.type === S.marks.link)?.attrs.href;
                  setLinkDraft(typeof cur === "string" ? cur : "");
                  setLinkPromptOpen(true);
                }}
              >
                <Icon n="link" s={12} />
              </button>
              {onCommentAnchor && (
                <>
                  <span class="pm-bubble-sep" />
                  <button
                    type="button"
                    class="pm-bubble-btn"
                    title={zh ? "批注选中内容" : "Comment on selection"}
                    onClick={() => {
                      const v = viewRef.current;
                      if (!v) return;
                      const { from, to, $from } = v.state.selection;
                      const quote = v.state.doc.textBetween(from, to, " ").trim().slice(0, 180);
                      const blockIndex = $from.depth >= 1 ? $from.index(0) : 0;
                      const topNode = $from.depth >= 1 ? $from.node(1) : null;
                      const subBlockId =
                        typeof topNode?.attrs?.blockId === "string" && topNode.attrs.blockId
                          ? topNode.attrs.blockId
                          : undefined;
                      onCommentAnchor({
                        type: "text",
                        quote: quote || undefined,
                        block_index: blockIndex,
                        ...(subBlockId ? { sub_block_id: subBlockId } : {}),
                      });
                    }}
                  >
                    <Icon n="message" s={12} />
                  </button>
                </>
              )}
            </>
          )}
        </div>
      )}

      {/* Block Gutter Context Menu (position: fixed, never clipped) */}
      {blockMenu && !readOnly && (
        <div
          class="pm-block-menu"
          style={`left:${blockMenu.left}px;top:${blockMenu.top}px`}
          role="menu"
          onMouseDown={(e) => e.preventDefault()}
        >
          <button
            type="button"
            class="nbf-menu-item"
            disabled={blockMenu.idx === 0}
            onClick={() => {
              if (viewRef.current) moveTopLevelBlock(viewRef.current, blockMenu.idx, blockMenu.idx - 1);
              setBlockMenu(null);
            }}
          >
            <Icon n="arrowUp" s={12} />
            <span>{zh ? "上移" : "Move up"}</span>
          </button>
          <button
            type="button"
            class="nbf-menu-item"
            disabled={!viewRef.current || blockMenu.idx >= viewRef.current.state.doc.childCount - 1}
            onClick={() => {
              if (viewRef.current) moveTopLevelBlock(viewRef.current, blockMenu.idx, blockMenu.idx + 2);
              setBlockMenu(null);
            }}
          >
            <Icon n="arrowDown" s={12} />
            <span>{zh ? "下移" : "Move down"}</span>
          </button>
          <button
            type="button"
            class="nbf-menu-item"
            onClick={() => {
              if (viewRef.current) duplicateTopLevelBlock(viewRef.current, blockMenu.idx);
              setBlockMenu(null);
            }}
          >
            <Icon n="copy" s={12} />
            <span>{zh ? "复制块" : "Duplicate"}</span>
          </button>
          <button
            type="button"
            class="nbf-menu-item"
            onClick={() => {
              const targetIdx = blockMenu.idx;
              const left = blockMenu.left;
              const top = blockMenu.top;
              setBlockMenu(null);
              setSlash({
                from: null,
                to: null,
                insertAfterBlockIdx: targetIdx,
                query: "",
                left,
                top,
                subPicker: null,
              });
            }}
          >
            <Icon n="plus" s={12} />
            <span>{zh ? "在下方插入块…" : "Insert below…"}</span>
          </button>
          {onCommentAnchor && (
            <button
              type="button"
              class="nbf-menu-item"
              onClick={() => {
                const v = viewRef.current;
                const idx = blockMenu.idx;
                let quote = "";
                let subBlockId: string | undefined;
                if (v && idx >= 0 && idx < v.state.doc.childCount) {
                  const child = v.state.doc.child(idx);
                  quote = child.textContent.trim().slice(0, 180);
                  if (typeof child.attrs?.blockId === "string" && child.attrs.blockId) {
                    subBlockId = child.attrs.blockId;
                  }
                }
                setBlockMenu(null);
                onCommentAnchor({
                  type: "block",
                  quote: quote || undefined,
                  block_index: idx,
                  ...(subBlockId ? { sub_block_id: subBlockId } : {}),
                });
              }}
            >
              <Icon n="message" s={12} />
              <span>{zh ? "批注此块" : "Comment on block"}</span>
            </button>
          )}
          <div class="nbf-menu-sep" />
          <button
            type="button"
            class="nbf-menu-item is-danger"
            onClick={() => {
              if (viewRef.current) deleteTopLevelBlock(viewRef.current, blockMenu.idx);
              setBlockMenu(null);
            }}
          >
            <Icon n="trash" s={12} />
            <span>{zh ? "删除块" : "Delete"}</span>
          </button>
        </div>
      )}

      {/* Top-Layer Fixed Slash Command & Embed Picker Menu (NEVER clipped by parent overflow!) */}
      {slash && !readOnly && (
        <div
          ref={slashPopRef}
          class="pm-slash-pop no-scrollbar"
          style={`left:${slash.left}px;top:${slash.top}px`}
          role="listbox"
          onMouseDown={(e) => {
            if (!(e.target as HTMLElement)?.closest("input")) e.preventDefault();
          }}
        >
          {slash.subPicker === "block" ? (
            <div class="nbf-picker-box">
              <div class="nbf-picker-head">
                <button
                  type="button"
                  class="btn-icon btn-xs"
                  onClick={() => setSlash({ ...slash, subPicker: null })}
                >
                  <Icon n="arrowLeft" s={12} />
                </button>
                <input
                  type="text"
                  class="nbf-picker-input"
                  autoFocus
                  value={pickerQuery}
                  placeholder={zh ? "搜索要嵌入的工作区 Block…" : "Search workspace blocks…"}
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
                      onClick={() => {
                        insertEmbedNode(
                          { uri: `block://${pb.id}`, caption: pb.title || pb.kind },
                          slash.insertAfterBlockIdx
                        );
                        setSlash(null);
                      }}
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
          ) : slash.subPicker === "vfs" ? (
            <div class="nbf-picker-box">
              <div class="nbf-picker-head">
                <button
                  type="button"
                  class="btn-icon btn-xs"
                  onClick={() => setSlash({ ...slash, subPicker: null })}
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
                      onClick={() => {
                        insertEmbedNode(
                          { uri: `vfs://${pf.path}`, caption: pf.name, vfsPath: pf.path },
                          slash.insertAfterBlockIdx
                        );
                        setSlash(null);
                      }}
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
              {filteredSlash.length === 0 ? (
                <div class="nbf-slash-empty xs muted">
                  {zh ? "无匹配块类型" : "No matching block"}
                </div>
              ) : (
                filteredSlash.map((cmd, idx) => {
                  const prevGroup = idx > 0 ? filteredSlash[idx - 1].group : null;
                  const showGroupTitle = !slash.query.trim() && cmd.group !== prevGroup;
                  return (
                    <div key={cmd.id}>
                      {showGroupTitle && (
                        <div class={`pm-slash-group-label ${idx > 0 ? "has-top" : ""}`}>
                          {cmd.group === "basic"
                            ? zh
                              ? "基础块"
                              : "Basic blocks"
                            : zh
                              ? "媒体与工作区嵌入"
                              : "Media & embeds"}
                        </div>
                      )}
                      <button
                        type="button"
                        role="option"
                        aria-selected={idx === slashIdx}
                        class={`nbf-slash-item ${idx === slashIdx ? "is-active" : ""}`}
                        onMouseEnter={() => setSlashIdx(idx)}
                        onClick={() => executeSlashCmd(cmd)}
                      >
                        <span class={`nbf-slash-ic ${cmd.badge ? "is-typo" : ""}`}>
                          {cmd.badge ? cmd.badge : <Icon n={cmd.icon} s={13} />}
                        </span>
                        <span class="nbf-slash-meta">
                          <span class="nbf-slash-title">{zh ? cmd.labelZh : cmd.labelEn}</span>
                          <span class="nbf-slash-hint">{zh ? cmd.hintZh : cmd.hintEn}</span>
                        </span>
                      </button>
                    </div>
                  );
                })
              )}
            </>
          )}
        </div>
      )}
    </div>
  );
}
