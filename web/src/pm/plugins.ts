import {
  baseKeymap,
  chainCommands,
  exitCode,
  lift,
  selectParentNode,
  setBlockType,
  toggleMark,
  wrapIn,
} from "prosemirror-commands";
import { dropCursor } from "prosemirror-dropcursor";
import { gapCursor } from "prosemirror-gapcursor";
import { history, redo, undo } from "prosemirror-history";
import {
  InputRule,
  inputRules,
  textblockTypeInputRule,
  wrappingInputRule,
} from "prosemirror-inputrules";
import { keymap } from "prosemirror-keymap";
import type { MarkType, Node as PMNode, NodeType } from "prosemirror-model";
import {
  liftListItem,
  sinkListItem,
  splitListItem,
  wrapInList,
} from "prosemirror-schema-list";
import { NodeSelection, Plugin, PluginKey, TextSelection, type Command, type EditorState } from "prosemirror-state";
import { Decoration, DecorationSet, type EditorView, type NodeView } from "prosemirror-view";
import { h, render } from "preact";
import { copyText } from "../api.ts";
import { I18nContext, type Locale } from "../i18n.ts";
import { Icon } from "../Icons.tsx";
import { Markdown, MarkdownActionsContext, type MarkdownActions } from "../markdown.tsx";
import { notionSchema as S } from "./schema.ts";

const CALLOUT_ICONS = ["💡", "📌", "⚠️", "✅", "🔥", "📝"];

/** Inline mark InputRule: e.g. `**bold**` -> bold mark, preserving any leading character before the delimiter. */
function markInputRule(regexp: RegExp, markType: MarkType, delimLen: number): InputRule {
  return new InputRule(regexp, (state, match, start, end) => {
    const prefix = match[1] ?? "";
    const inner = match[2];
    if (!inner) return null;
    const openStart = start + prefix.length;
    const innerStart = openStart + delimLen;
    const innerEnd = innerStart + inner.length;
    const tr = state.tr;
    if (innerEnd < end) tr.delete(innerEnd, end);
    tr.delete(openStart, innerStart);
    tr.addMark(openStart, openStart + inner.length, markType.create());
    tr.removeStoredMark(markType);
    return tr;
  });
}

/** Task list InputRule: `[] ` / `[ ] ` / `[x] ` at start of paragraph -> task_list > task_item. */
function taskItemInputRule(): InputRule {
  return new InputRule(/^\s*\[([ xX]?)\]\s$/, (state, match, start, end) => {
    const checked = (match[1] || "").toLowerCase() === "x";
    const $start = state.doc.resolve(start);
    if ($start.parent.type !== S.nodes.paragraph) return null;
    const range = $start.blockRange();
    if (!range) return null;
    const tr = state.tr.delete(start, end);
    const mappedStart = tr.doc.resolve(tr.mapping.map(start));
    const mappedRange = mappedStart.blockRange();
    if (!mappedRange) return null;
    try {
      tr.wrap(mappedRange, [
        { type: S.nodes.task_list },
        { type: S.nodes.task_item, attrs: { checked } },
      ]);
      return tr;
    } catch {
      return null;
    }
  });
}

/** Horizontal rule InputRule: typing `---` + space or `---` on empty line inserts HR + paragraph. */
function hrInputRule(): InputRule {
  return new InputRule(/^(?:---|___|\*\*\*)\s$/, (state, _match, start) => {
    const $start = state.doc.resolve(start);
    if ($start.parent.type !== S.nodes.paragraph) return null;
    const blockStart = $start.before();
    const blockEnd = $start.after();
    const hr = S.nodes.horizontal_rule.create();
    const para = S.nodes.paragraph.create();
    const tr = state.tr.replaceWith(blockStart, blockEnd, [hr, para]);
    const pos = Math.min(blockStart + hr.nodeSize + 1, tr.doc.content.size);
    tr.setSelection(TextSelection.create(tr.doc, pos));
    return tr;
  });
}

export function buildInputRulesPlugin(): Plugin {
  return inputRules({
    rules: [
      // Headings # / ## / ###
      textblockTypeInputRule(/^(#{1,3})\s$/, S.nodes.heading, (m) => ({ level: m[1].length })),
      // Blockquote >
      wrappingInputRule(/^\s*>\s$/, S.nodes.blockquote),
      // Bullet list - / *
      wrappingInputRule(/^\s*([-*+])\s$/, S.nodes.bullet_list),
      // Ordered list 1.
      wrappingInputRule(
        /^(\d+)\.\s$/,
        S.nodes.ordered_list,
        (m) => ({ order: Number(m[1]) || 1 }),
        (m, node) => node.childCount + node.attrs.order === Number(m[1])
      ),
      // Task list [] / [ ] / [x]
      taskItemInputRule(),
      // Code block ```lang + space
      textblockTypeInputRule(/^```([a-zA-Z0-9_+-]*)\s$/, S.nodes.code_block, (m) => ({
        language: m[1] || "",
      })),
      // Divider --- + space
      hrInputRule(),
      // Inline WYSIWYG marks (group 1 = untouched leading char, group 2 = inner text)
      markInputRule(/(^|[^*])\*\*([^*\n]+)\*\*$/, S.marks.strong, 2),
      markInputRule(/(^|[^*])\*([^*\n]+)\*$/, S.marks.em, 1),
      markInputRule(/(^|[^~])~~([^~\n]+)~~$/, S.marks.strike, 2),
      markInputRule(/(^|[^`])`([^`\n]+)`$/, S.marks.code, 1),
    ],
  });
}

/** Backspace at offset 0 of a heading/code_block turns it cleanly back into a paragraph. */
const resetEmptyOrLeadingBlock: Command = (state, dispatch) => {
  const { $from, empty } = state.selection;
  if (!empty || $from.parentOffset !== 0) return false;
  if ($from.parent.type === S.nodes.heading) {
    return setBlockType(S.nodes.paragraph)(state, dispatch);
  }
  if ($from.parent.type === S.nodes.code_block && $from.parent.textContent.length === 0) {
    return setBlockType(S.nodes.paragraph)(state, dispatch);
  }
  // If inside blockquote or callout at very start of first child, lift out cleanly
  if ($from.depth >= 2) {
    const parent = $from.node($from.depth - 1);
    if (
      (parent.type === S.nodes.blockquote || parent.type === S.nodes.callout) &&
      $from.index($from.depth - 1) === 0
    ) {
      return lift(state, dispatch);
    }
  }
  return false;
};

/** Enter on an empty paragraph at end of blockquote/callout exits cleanly to a paragraph below. */
const exitContainerOnEmptyEnter: Command = (state, dispatch) => {
  const { $from, empty } = state.selection;
  if (!empty || $from.parent.type !== S.nodes.paragraph || $from.parent.content.size > 0) {
    return false;
  }
  if ($from.depth >= 2) {
    const parent = $from.node($from.depth - 1);
    if (parent.type === S.nodes.blockquote || parent.type === S.nodes.callout) {
      return lift(state, dispatch);
    }
  }
  return false;
};

/** Code block Tab inserts 2 spaces. */
const codeBlockTab: Command = (state, dispatch) => {
  if (state.selection.$from.parent.type !== S.nodes.code_block) return false;
  if (dispatch) dispatch(state.tr.insertText("  "));
  return true;
};

/** Code block Enter inserts newline; triple-backtick on empty line creates code_block on Enter too! */
const enterOnCodeFence: Command = (state, dispatch) => {
  const { $from, empty } = state.selection;
  if (!empty || $from.parent.type !== S.nodes.paragraph) return false;
  const m = /^```([a-zA-Z0-9_+-]*)$/.exec($from.parent.textContent.trim());
  if (!m) return false;
  if (dispatch) {
    const from = $from.before();
    const to = $from.after();
    const cb = S.nodes.code_block.create({ language: m[1] || "" });
    const tr = state.tr.replaceWith(from, to, cb);
    tr.setSelection(TextSelection.create(tr.doc, from + 1));
    dispatch(tr);
  }
  return true;
};

/** Exit code_block cleanly into a paragraph below on Mod-Enter or ArrowDown at very end of doc. */
const exitCodeBlockBelow: Command = (state, dispatch) => {
  const { $from } = state.selection;
  if ($from.parent.type !== S.nodes.code_block) return false;
  return exitCode(state, dispatch);
};

const ensureTrailingParagraphOnDown: Command = (state, dispatch) => {
  const { $to, empty } = state.selection;
  if (!empty) return false;
  // If cursor is at very end of a trailing code_block, hr, or embed, append a fresh paragraph
  const lastChild = state.doc.lastChild;
  if (!lastChild) return false;
  if (
    lastChild.type === S.nodes.code_block &&
    $to.parent === lastChild &&
    $to.parentOffset === lastChild.content.size
  ) {
    if (dispatch) {
      const endPos = state.doc.content.size;
      const tr = state.tr.insert(endPos, S.nodes.paragraph.create());
      tr.setSelection(TextSelection.create(tr.doc, endPos + 1));
      dispatch(tr.scrollIntoView());
    }
    return true;
  }
  if (state.selection instanceof NodeSelection) {
    const after = state.selection.to;
    if (after >= state.doc.content.size) {
      if (dispatch) {
        const tr = state.tr.insert(after, S.nodes.paragraph.create());
        tr.setSelection(TextSelection.create(tr.doc, after + 1));
        dispatch(tr.scrollIntoView());
      }
      return true;
    }
  }
  return false;
};

/** Turn current block into target kind (used by Bubble toolbar, Slash menu, and Block Actions). */
export function convertBlockTo(
  view: EditorView,
  target:
    | "paragraph"
    | "h1"
    | "h2"
    | "h3"
    | "bullet"
    | "ordered"
    | "task"
    | "blockquote"
    | "callout"
    | "code"
): boolean {
  const { state, dispatch } = view;
  // First lift out of list/quote/callout if converting to a different top-level block
  const runLiftIfNested = (st: EditorState): EditorState => {
    let cur = st;
    for (let guard = 0; guard < 4; guard++) {
      const $f = cur.selection.$from;
      if ($f.depth <= 1) break;
      const parent = $f.node($f.depth - 1);
      let applied = false;
      if (parent.type === S.nodes.list_item) {
        applied = liftListItem(S.nodes.list_item)(cur, (tr) => {
          cur = cur.apply(tr);
        });
      } else if (parent.type === S.nodes.task_item) {
        applied = liftListItem(S.nodes.task_item)(cur, (tr) => {
          cur = cur.apply(tr);
        });
      } else if (parent.type === S.nodes.blockquote || parent.type === S.nodes.callout) {
        applied = lift(cur, (tr) => {
          cur = cur.apply(tr);
        });
      }
      if (!applied) break;
    }
    return cur;
  };

  if (target === "paragraph") {
    // Lift out of containers and set paragraph
    const $f = state.selection.$from;
    if ($f.depth > 1) {
      liftListItem(S.nodes.list_item)(state, dispatch) ||
        liftListItem(S.nodes.task_item)(state, dispatch) ||
        lift(state, dispatch);
      setBlockType(S.nodes.paragraph)(view.state, view.dispatch);
      return true;
    }
    return setBlockType(S.nodes.paragraph)(state, dispatch);
  }
  if (target === "h1" || target === "h2" || target === "h3") {
    const level = target === "h1" ? 1 : target === "h2" ? 2 : 3;
    const $f = state.selection.$from;
    if ($f.depth > 1) {
      liftListItem(S.nodes.list_item)(state, dispatch) ||
        liftListItem(S.nodes.task_item)(state, dispatch) ||
        lift(state, dispatch);
    }
    return setBlockType(S.nodes.heading, { level })(view.state, view.dispatch);
  }
  if (target === "code") {
    return setBlockType(S.nodes.code_block, { language: "" })(state, dispatch);
  }
  if (target === "bullet") {
    if (wrapInList(S.nodes.bullet_list)(state, dispatch)) return true;
    // Try lifting first
    const lifted = runLiftIfNested(state);
    if (lifted !== state) {
      let ok = false;
      wrapInList(S.nodes.bullet_list)(lifted, (tr) => {
        dispatch(state.tr.replaceWith(0, state.doc.content.size, lifted.apply(tr).doc.content));
        ok = true;
      });
      return ok;
    }
    return false;
  }
  if (target === "ordered") {
    return wrapInList(S.nodes.ordered_list)(state, dispatch);
  }
  if (target === "task") {
    const $f = state.selection.$from;
    if ($f.parent.type !== S.nodes.paragraph) {
      setBlockType(S.nodes.paragraph)(view.state, view.dispatch);
    }
    const st = view.state;
    const range = st.selection.$from.blockRange(st.selection.$to);
    if (!range) return false;
    try {
      const tr = st.tr.wrap(range, [
        { type: S.nodes.task_list },
        { type: S.nodes.task_item, attrs: { checked: false } },
      ]);
      view.dispatch(tr);
      return true;
    } catch {
      return false;
    }
  }
  if (target === "blockquote") {
    return wrapIn(S.nodes.blockquote)(state, dispatch);
  }
  if (target === "callout") {
    return wrapIn(S.nodes.callout, { icon: "💡" })(state, dispatch);
  }
  return false;
}

export function buildKeymaps(opts: {
  mode: "doc" | "composer";
  onSubmitRef: { current: (() => void) | undefined };
  onModK: () => void;
  onModSlash: () => void;
  isPopupOpenRef: { current: boolean };
}): Plugin[] {
  const hardBreak: Command = (state, dispatch) => {
    if (dispatch) dispatch(state.tr.replaceSelectionWith(S.nodes.hard_break.create()).scrollIntoView());
    return true;
  };

  const composerEnter: Command = (state, dispatch, view) => {
    if (opts.isPopupOpenRef.current) return false;
    if (view?.composing) return false;
    // Inside a code block, Enter inserts a normal newline
    if (state.selection.$from.parent.type === S.nodes.code_block) {
      if (dispatch) dispatch(state.tr.insertText("\n"));
      return true;
    }
    opts.onSubmitRef.current?.();
    return true;
  };

  const composerShiftEnter: Command = chainCommands(
    enterOnCodeFence,
    splitListItem(S.nodes.task_item),
    splitListItem(S.nodes.list_item),
    exitContainerOnEmptyEnter,
    (state, dispatch) => {
      // Split into a clean new paragraph in Composer on Shift+Enter
      const { $from } = state.selection;
      if ($from.parent.type === S.nodes.code_block) {
        if (dispatch) dispatch(state.tr.insertText("\n"));
        return true;
      }
      return baseKeymap.Enter(state, dispatch);
    }
  );

  const docEnter: Command = chainCommands(
    (_s, _d, view) => Boolean(opts.isPopupOpenRef.current || view?.composing),
    enterOnCodeFence,
    splitListItem(S.nodes.task_item),
    splitListItem(S.nodes.list_item),
    exitContainerOnEmptyEnter
  );

  const modEnter: Command = (state, dispatch) => {
    if (opts.mode === "composer") {
      opts.onSubmitRef.current?.();
      return true;
    }
    return exitCodeBlockBelow(state, dispatch);
  };

  const customKeys: Record<string, Command> = {
    "Mod-z": undo,
    "Shift-Mod-z": redo,
    "Mod-y": redo,
    "Mod-b": toggleMark(S.marks.strong),
    "Mod-i": toggleMark(S.marks.em),
    "Mod-e": toggleMark(S.marks.code),
    "Mod-Shift-s": toggleMark(S.marks.strike),
    "Mod-k": () => {
      opts.onModK();
      return true;
    },
    "Mod-/": () => {
      opts.onModSlash();
      return true;
    },
    "Mod-Enter": modEnter,
    "Shift-Enter": opts.mode === "composer" ? composerShiftEnter : chainCommands(exitCode, hardBreak),
    Enter: opts.mode === "composer" ? composerEnter : docEnter,
    Backspace: chainCommands(resetEmptyOrLeadingBlock, baseKeymap.Backspace),
    Tab: chainCommands(
      codeBlockTab,
      sinkListItem(S.nodes.task_item),
      sinkListItem(S.nodes.list_item)
    ),
    "Shift-Tab": chainCommands(
      liftListItem(S.nodes.task_item),
      liftListItem(S.nodes.list_item)
    ),
    ArrowDown: ensureTrailingParagraphOnDown,
    Escape: selectParentNode,
  };

  return [
    history(),
    buildInputRulesPlugin(),
    keymap(customKeys),
    keymap(baseKeymap),
    dropCursor({ color: "var(--accent)", width: 2 }),
    gapCursor(),
  ];
}

const placeholderKey = new PluginKey("pm-placeholder");

export function buildPlaceholderPlugin(getPlaceholder: () => string): Plugin {
  return new Plugin({
    key: placeholderKey,
    props: {
      decorations(state) {
        const doc = state.doc;
        if (
          doc.childCount === 1 &&
          doc.firstChild?.type === S.nodes.paragraph &&
          doc.firstChild.content.size === 0
        ) {
          const text = getPlaceholder();
          if (!text) return DecorationSet.empty;
          return DecorationSet.create(doc, [
            Decoration.node(0, doc.firstChild.nodeSize, {
              class: "is-empty-placeholder",
              "data-placeholder": text,
            }),
          ]);
        }
        return DecorationSet.empty;
      },
    },
  });
}

export interface NodeViewContext {
  getLocale: () => Locale;
  getMarkdownActions: () => MarkdownActions;
  onRemoveEmbed?: (attrs: { uri: string; caption: string; vfsPath?: string | null; blobHash?: string | null }) => void;
  onToast?: (msg: string, tone?: "default" | "ok" | "danger") => void;
}

export function buildNodeViews(ctx: NodeViewContext) {
  return {
    task_item(node: PMNode, view: EditorView, getPos: () => number | undefined): NodeView {
      let curNode = node;
      const dom = document.createElement("li");
      dom.setAttribute("data-type", "taskItem");
      dom.className = `pm-task-item${node.attrs.checked ? " is-checked" : ""}`;

      const boxWrap = document.createElement("label");
      boxWrap.className = "pm-task-box";
      boxWrap.contentEditable = "false";

      const checkbox = document.createElement("input");
      checkbox.type = "checkbox";
      checkbox.checked = Boolean(node.attrs.checked);
      checkbox.addEventListener("mousedown", (e) => e.preventDefault());
      checkbox.addEventListener("change", () => {
        const pos = getPos();
        if (pos === undefined) return;
        view.dispatch(
          view.state.tr.setNodeMarkup(pos, undefined, {
            ...curNode.attrs,
            checked: checkbox.checked,
          })
        );
      });
      boxWrap.appendChild(checkbox);

      const contentDOM = document.createElement("div");
      contentDOM.className = "pm-task-content";

      dom.appendChild(boxWrap);
      dom.appendChild(contentDOM);

      return {
        dom,
        contentDOM,
        update(updated) {
          if (updated.type !== S.nodes.task_item) return false;
          curNode = updated;
          checkbox.checked = Boolean(updated.attrs.checked);
          dom.className = `pm-task-item${updated.attrs.checked ? " is-checked" : ""}`;
          return true;
        },
      };
    },

    callout(node: PMNode, view: EditorView, getPos: () => number | undefined): NodeView {
      let curNode = node;
      const dom = document.createElement("div");
      dom.setAttribute("data-type", "callout");
      dom.className = "pm-callout";

      const iconBtn = document.createElement("button");
      iconBtn.type = "button";
      iconBtn.className = "pm-callout-icon";
      iconBtn.contentEditable = "false";
      iconBtn.textContent = String(node.attrs.icon || "💡");
      iconBtn.title = ctx.getLocale() === "zh" ? "点击切换图标" : "Click to change icon";
      iconBtn.addEventListener("mousedown", (e) => e.preventDefault());
      iconBtn.addEventListener("click", () => {
        const pos = getPos();
        if (pos === undefined) return;
        const idx = CALLOUT_ICONS.indexOf(String(curNode.attrs.icon || "💡"));
        const nextIcon = CALLOUT_ICONS[(idx + 1) % CALLOUT_ICONS.length];
        view.dispatch(
          view.state.tr.setNodeMarkup(pos, undefined, { ...curNode.attrs, icon: nextIcon })
        );
      });

      const contentDOM = document.createElement("div");
      contentDOM.className = "pm-callout-content";

      dom.appendChild(iconBtn);
      dom.appendChild(contentDOM);

      return {
        dom,
        contentDOM,
        update(updated) {
          if (updated.type !== S.nodes.callout) return false;
          curNode = updated;
          iconBtn.textContent = String(updated.attrs.icon || "💡");
          return true;
        },
        stopEvent(e) {
          return iconBtn.contains(e.target as Node);
        },
      };
    },

    code_block(node: PMNode, view: EditorView, getPos: () => number | undefined): NodeView {
      let curNode = node;
      const dom = document.createElement("div");
      dom.className = "pm-code-wrap";

      const head = document.createElement("div");
      head.className = "pm-code-head";
      head.contentEditable = "false";

      const langInput = document.createElement("input");
      langInput.type = "text";
      langInput.className = "pm-code-lang mono";
      langInput.value = String(node.attrs.language || "");
      langInput.placeholder = ctx.getLocale() === "zh" ? "语言 (ts / rust / py)" : "language";
      langInput.addEventListener("input", () => {
        const pos = getPos();
        if (pos === undefined) return;
        view.dispatch(
          view.state.tr.setNodeMarkup(pos, undefined, {
            ...curNode.attrs,
            language: langInput.value,
          })
        );
      });
      langInput.addEventListener("keydown", (e) => {
        if (e.key === "Enter" || e.key === "Escape") {
          e.preventDefault();
          view.focus();
        }
      });

      const copyBtn = document.createElement("button");
      copyBtn.type = "button";
      copyBtn.className = "pm-code-copy";
      copyBtn.textContent = ctx.getLocale() === "zh" ? "复制" : "Copy";
      copyBtn.addEventListener("mousedown", (e) => e.preventDefault());
      copyBtn.addEventListener("click", () => {
        void copyText(curNode.textContent).then((ok) => {
          if (ok) {
            copyBtn.textContent = ctx.getLocale() === "zh" ? "已复制" : "Copied";
            window.setTimeout(() => {
              copyBtn.textContent = ctx.getLocale() === "zh" ? "复制" : "Copy";
            }, 1400);
          }
        });
      });

      head.appendChild(langInput);
      head.appendChild(copyBtn);

      const pre = document.createElement("pre");
      pre.className = "pm-code-pre";
      const code = document.createElement("code");
      pre.appendChild(code);

      dom.appendChild(head);
      dom.appendChild(pre);

      return {
        dom,
        contentDOM: code,
        update(updated) {
          if (updated.type !== S.nodes.code_block) return false;
          curNode = updated;
          const nextLang = String(updated.attrs.language || "");
          if (document.activeElement !== langInput && langInput.value !== nextLang) {
            langInput.value = nextLang;
          }
          return true;
        },
        stopEvent(e) {
          return head.contains(e.target as Node);
        },
        ignoreMutation(m) {
          return head.contains(m.target);
        },
      };
    },

    embed(node: PMNode, view: EditorView, getPos: () => number | undefined): NodeView {
      let curNode = node;
      const dom = document.createElement("div");
      dom.className = "pm-embed-block";
      dom.contentEditable = "false";

      const mountPreact = () => {
        const uri = String(curNode.attrs.uri || "");
        const caption = String(curNode.attrs.caption || "");
        const locale = ctx.getLocale();
        const zh = locale === "zh";
        const mdText = uri ? `![${caption.replace(/[\[\]]/g, "")}](${uri})` : "";

        const vnode = h(
          I18nContext.Provider,
          { value: locale },
          h(
            MarkdownActionsContext.Provider,
            { value: ctx.getMarkdownActions() },
            h(
              "div",
              { class: "pm-embed-inner" },
              h(
                "div",
                { class: "pm-embed-body" },
                mdText
                  ? h(Markdown, { text: mdText })
                  : h("div", { class: "muted text-xs" }, zh ? "空嵌入块" : "Empty embed")
              ),
              h(
                "div",
                { class: "pm-embed-overlay" },
                h(
                  "button",
                  {
                    type: "button",
                    class: "pm-embed-act",
                    title: zh ? "在下方新建段落" : "Insert paragraph below",
                    onMouseDown: (e: MouseEvent) => e.preventDefault(),
                    onClick: (e: MouseEvent) => {
                      e.stopPropagation();
                      const pos = getPos();
                      if (pos === undefined) return;
                      const after = pos + curNode.nodeSize;
                      const tr = view.state.tr.insert(after, S.nodes.paragraph.create());
                      tr.setSelection(TextSelection.create(tr.doc, after + 1));
                      view.dispatch(tr.scrollIntoView());
                      view.focus();
                    },
                  },
                  h(Icon, { n: "plus", s: 12 })
                ),
                h(
                  "button",
                  {
                    type: "button",
                    class: "pm-embed-act is-danger",
                    title: zh ? "移除嵌入块" : "Remove embed",
                    onMouseDown: (e: MouseEvent) => e.preventDefault(),
                    onClick: (e: MouseEvent) => {
                      e.stopPropagation();
                      const pos = getPos();
                      if (pos === undefined) return;
                      const attrs = {
                        uri: String(curNode.attrs.uri || ""),
                        caption: String(curNode.attrs.caption || ""),
                        vfsPath: curNode.attrs.vfsPath ?? null,
                        blobHash: curNode.attrs.blobHash ?? null,
                      };
                      const tr = view.state.tr.delete(pos, pos + curNode.nodeSize);
                      if (tr.doc.childCount === 0) {
                        tr.insert(0, S.nodes.paragraph.create());
                      }
                      view.dispatch(tr);
                      ctx.onRemoveEmbed?.(attrs);
                      view.focus();
                    },
                  },
                  h(Icon, { n: "trash", s: 12 })
                )
              )
            )
          )
        );
        render(vnode, dom);
      };

      mountPreact();

      return {
        dom,
        update(updated) {
          if (updated.type !== S.nodes.embed) return false;
          if (
            updated.attrs.uri === curNode.attrs.uri &&
            updated.attrs.caption === curNode.attrs.caption
          ) {
            curNode = updated;
            return true;
          }
          curNode = updated;
          mountPreact();
          return true;
        },
        selectNode() {
          dom.classList.add("ProseMirror-selectednode");
        },
        deselectNode() {
          dom.classList.remove("ProseMirror-selectednode");
        },
        stopEvent(e) {
          const t = e.target as HTMLElement | null;
          return Boolean(t?.closest("button, a, input, video, audio, img"));
        },
        ignoreMutation() {
          return true;
        },
        destroy() {
          render(null, dom);
        },
      };
    },
  };
}

export function isMarkActive(state: EditorState, type: MarkType): boolean {
  const { from, $from, to, empty } = state.selection;
  if (empty) return Boolean(type.isInSet(state.storedMarks || $from.marks()));
  return state.doc.rangeHasMark(from, to, type);
}

export function activeBlockKind(state: EditorState): string {
  const { $from } = state.selection;
  if ($from.parent.type === S.nodes.heading) return `h${$from.parent.attrs.level || 2}`;
  if ($from.parent.type === S.nodes.code_block) return "code";
  for (let d = $from.depth - 1; d >= 1; d--) {
    const n = $from.node(d);
    if (n.type === S.nodes.task_list) return "task";
    if (n.type === S.nodes.bullet_list) return "bullet";
    if (n.type === S.nodes.ordered_list) return "ordered";
    if (n.type === S.nodes.callout) return "callout";
    if (n.type === S.nodes.blockquote) return "blockquote";
  }
  return "paragraph";
}

export function getTopLevelBlockAtPos(
  doc: PMNode,
  pos: number
): { index: number; pos: number; node: PMNode } | null {
  const clamped = Math.max(0, Math.min(pos, doc.content.size));
  const $p = doc.resolve(clamped);
  if ($p.depth === 0) return null;
  const index = $p.index(0);
  const startPos = $p.before(1);
  const node = doc.child(index);
  return { index, pos: startPos, node };
}

export function moveTopLevelBlock(view: EditorView, fromIdx: number, toBeforeIdx: number): boolean {
  const doc = view.state.doc;
  if (fromIdx < 0 || fromIdx >= doc.childCount) return false;
  if (toBeforeIdx === fromIdx || toBeforeIdx === fromIdx + 1) return false;
  if (toBeforeIdx < 0 || toBeforeIdx > doc.childCount) return false;

  // Compute exact ProseMirror positions for source and destination
  let curPos = 0;
  let fromStart = 0;
  let fromEnd = 0;
  let targetPos = 0;
  for (let i = 0; i <= doc.childCount; i++) {
    if (i === toBeforeIdx) targetPos = curPos;
    if (i === doc.childCount) break;
    const ch = doc.child(i);
    if (i === fromIdx) {
      fromStart = curPos;
      fromEnd = curPos + ch.nodeSize;
    }
    curPos += ch.nodeSize;
  }

  const movedNode = doc.child(fromIdx);
  const tr = view.state.tr;
  if (toBeforeIdx > fromIdx) {
    tr.insert(targetPos, movedNode);
    tr.delete(fromStart, fromEnd);
  } else {
    tr.delete(fromStart, fromEnd);
    tr.insert(targetPos, movedNode);
  }
  view.dispatch(tr.scrollIntoView());
  return true;
}

export function duplicateTopLevelBlock(view: EditorView, idx: number): boolean {
  const doc = view.state.doc;
  if (idx < 0 || idx >= doc.childCount) return false;
  let pos = 0;
  for (let i = 0; i <= idx; i++) pos += doc.child(i).nodeSize;
  const clone = doc.child(idx).copy(doc.child(idx).content);
  view.dispatch(view.state.tr.insert(pos, clone).scrollIntoView());
  return true;
}

export function deleteTopLevelBlock(view: EditorView, idx: number): boolean {
  const doc = view.state.doc;
  if (idx < 0 || idx >= doc.childCount) return false;
  let start = 0;
  for (let i = 0; i < idx; i++) start += doc.child(i).nodeSize;
  const end = start + doc.child(idx).nodeSize;
  const tr = view.state.tr.delete(start, end);
  if (tr.doc.childCount === 0) tr.insert(0, S.nodes.paragraph.create());
  view.dispatch(tr);
  return true;
}

export function insertBlockAfterIndex(view: EditorView, idx: number, node: PMNode): void {
  const doc = view.state.doc;
  const clamped = Math.max(0, Math.min(idx, doc.childCount - 1));
  let afterPos = 0;
  for (let i = 0; i <= clamped; i++) afterPos += doc.child(i).nodeSize;
  const tr = view.state.tr.insert(afterPos, node);
  if (node.isAtom && afterPos + node.nodeSize === tr.doc.content.size) {
    tr.insert(afterPos + node.nodeSize, S.nodes.paragraph.create());
    tr.setSelection(TextSelection.create(tr.doc, afterPos + node.nodeSize + 1));
  } else if (!node.isAtom) {
    tr.setSelection(TextSelection.create(tr.doc, Math.min(afterPos + 1, tr.doc.content.size)));
  }
  view.dispatch(tr.scrollIntoView());
  view.focus();
}

export function detectSlashOrMentionAtCaret(
  state: EditorState,
  allowedSymbols: readonly ("/" | "@")[]
): { kind: "/" | "@"; from: number; to: number; query: string } | null {
  const { $from, empty } = state.selection;
  if (!empty) return null;
  if ($from.parent.type === S.nodes.code_block) return null;
  const textBefore = $from.parent.textBetween(0, $from.parentOffset, "\0", "\0");
  const m = /(?:^|[\s\u00a0])([/@])([^\s\u00a0]*)$/.exec(textBefore);
  if (!m) return null;
  const sym = m[1] as "/" | "@";
  if (!allowedSymbols.includes(sym)) return null;
  const query = m[2] || "";
  const to = $from.pos;
  const from = to - query.length - 1;
  return { kind: sym, from, to, query };
}

export function toggleLinkMark(view: EditorView, href: string): boolean {
  const { state, dispatch } = view;
  const clean = href.trim();
  if (!clean) {
    return toggleMark(S.marks.link)(state, dispatch);
  }
  const url = /^(https?:|mailto:|\/|#|block:\/\/|vfs:\/\/)/i.test(clean)
    ? clean
    : `https://${clean}`;
  return toggleMark(S.marks.link, { href: url })(state, dispatch);
}

export type BlockNodeType = NodeType;
