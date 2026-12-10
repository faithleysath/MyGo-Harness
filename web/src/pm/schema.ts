import { Schema, type MarkSpec, type NodeSpec } from "prosemirror-model";

const nodes: Record<string, NodeSpec> = {
  doc: {
    content: "block+",
  },

  paragraph: {
    attrs: { blockId: { default: null } },
    content: "inline*",
    group: "block",
    parseDOM: [{ tag: "p" }],
    toDOM(node) {
      return node.attrs.blockId ? ["p", { "data-block-id": node.attrs.blockId }, 0] : ["p", 0];
    },
  },

  heading: {
    attrs: { level: { default: 2 }, blockId: { default: null } },
    content: "inline*",
    group: "block",
    defining: true,
    parseDOM: [
      { tag: "h1", attrs: { level: 1 } },
      { tag: "h2", attrs: { level: 2 } },
      { tag: "h3", attrs: { level: 3 } },
      { tag: "h4", attrs: { level: 3 } },
    ],
    toDOM(node) {
      const lvl = Math.min(3, Math.max(1, Number(node.attrs.level) || 2));
      return node.attrs.blockId
        ? [`h${lvl}`, { "data-block-id": node.attrs.blockId }, 0]
        : [`h${lvl}`, 0];
    },
  },

  bullet_list: {
    content: "list_item+",
    group: "block",
    parseDOM: [{ tag: "ul:not([data-type='taskList'])" }],
    toDOM() {
      return ["ul", 0];
    },
  },

  ordered_list: {
    attrs: { order: { default: 1 } },
    content: "list_item+",
    group: "block",
    parseDOM: [
      {
        tag: "ol",
        getAttrs(dom) {
          const start = (dom as HTMLElement).getAttribute("start");
          return { order: start ? Math.max(1, Number(start) || 1) : 1 };
        },
      },
    ],
    toDOM(node) {
      return node.attrs.order === 1 ? ["ol", 0] : ["ol", { start: node.attrs.order }, 0];
    },
  },

  list_item: {
    attrs: { blockId: { default: null } },
    content: "paragraph block*",
    defining: true,
    parseDOM: [{ tag: "li:not([data-type='taskItem'])" }],
    toDOM(node) {
      return node.attrs.blockId ? ["li", { "data-block-id": node.attrs.blockId }, 0] : ["li", 0];
    },
  },

  task_list: {
    content: "task_item+",
    group: "block",
    parseDOM: [{ tag: "ul[data-type='taskList']" }],
    toDOM() {
      return ["ul", { "data-type": "taskList", class: "pm-task-list" }, 0];
    },
  },

  task_item: {
    attrs: { checked: { default: false }, blockId: { default: null } },
    content: "paragraph block*",
    defining: true,
    parseDOM: [
      {
        tag: "li[data-type='taskItem']",
        getAttrs(dom) {
          return { checked: (dom as HTMLElement).getAttribute("data-checked") === "true" };
        },
      },
    ],
    toDOM(node) {
      return [
        "li",
        {
          "data-type": "taskItem",
          "data-checked": node.attrs.checked ? "true" : "false",
          ...(node.attrs.blockId ? { "data-block-id": node.attrs.blockId } : {}),
          class: `pm-task-item${node.attrs.checked ? " is-checked" : ""}`,
        },
        0,
      ];
    },
  },

  blockquote: {
    attrs: { blockId: { default: null } },
    content: "block+",
    group: "block",
    defining: true,
    parseDOM: [{ tag: "blockquote:not([data-type='callout'])" }],
    toDOM(node) {
      return node.attrs.blockId
        ? ["blockquote", { "data-block-id": node.attrs.blockId }, 0]
        : ["blockquote", 0];
    },
  },

  callout: {
    attrs: { icon: { default: "💡" }, blockId: { default: null } },
    content: "block+",
    group: "block",
    defining: true,
    parseDOM: [
      {
        tag: "div[data-type='callout']",
        getAttrs(dom) {
          return { icon: (dom as HTMLElement).getAttribute("data-icon") || "💡" };
        },
      },
    ],
    toDOM(node) {
      return [
        "div",
        {
          "data-type": "callout",
          "data-icon": node.attrs.icon || "💡",
          ...(node.attrs.blockId ? { "data-block-id": node.attrs.blockId } : {}),
          class: "pm-callout",
        },
        0,
      ];
    },
  },

  code_block: {
    attrs: { language: { default: "" }, blockId: { default: null } },
    content: "text*",
    marks: "",
    group: "block",
    code: true,
    defining: true,
    parseDOM: [
      {
        tag: "pre",
        preserveWhitespace: "full",
        getAttrs(dom) {
          const el = dom as HTMLElement;
          const code = el.querySelector("code");
          const cls = code?.className || "";
          const m = /language-([\w+-]+)/.exec(cls);
          return { language: el.getAttribute("data-language") || (m ? m[1] : "") };
        },
      },
    ],
    toDOM(node) {
      return [
        "pre",
        {
          "data-language": node.attrs.language || "",
          ...(node.attrs.blockId ? { "data-block-id": node.attrs.blockId } : {}),
          class: "pm-code-block",
        },
        ["code", 0],
      ];
    },
  },

  horizontal_rule: {
    attrs: { blockId: { default: null } },
    group: "block",
    atom: true,
    selectable: true,
    parseDOM: [{ tag: "hr" }],
    toDOM(node) {
      return [
        "hr",
        {
          ...(node.attrs.blockId ? { "data-block-id": node.attrs.blockId } : {}),
          class: "pm-hr",
        },
      ];
    },
  },

  embed: {
    attrs: {
      uri: { default: "" },
      caption: { default: "" },
      vfsPath: { default: null },
      blobHash: { default: null },
      blockId: { default: null },
    },
    group: "block",
    atom: true,
    draggable: true,
    selectable: true,
    parseDOM: [
      {
        tag: "div[data-type='embed']",
        getAttrs(dom) {
          const el = dom as HTMLElement;
          return {
            uri: el.getAttribute("data-uri") || "",
            caption: el.getAttribute("data-caption") || "",
            vfsPath: el.getAttribute("data-vfs-path") || null,
            blobHash: el.getAttribute("data-blob-hash") || null,
          };
        },
      },
    ],
    toDOM(node) {
      return [
        "div",
        {
          "data-type": "embed",
          "data-uri": node.attrs.uri || "",
          "data-caption": node.attrs.caption || "",
          ...(node.attrs.vfsPath ? { "data-vfs-path": node.attrs.vfsPath } : {}),
          ...(node.attrs.blobHash ? { "data-blob-hash": node.attrs.blobHash } : {}),
          ...(node.attrs.blockId ? { "data-block-id": node.attrs.blockId } : {}),
          class: "pm-embed-block",
        },
      ];
    },
  },

  text: {
    group: "inline",
  },

  hard_break: {
    inline: true,
    group: "inline",
    selectable: false,
    parseDOM: [{ tag: "br" }],
    toDOM() {
      return ["br"];
    },
  },
};

const marks: Record<string, MarkSpec> = {
  link: {
    attrs: {
      href: {},
      title: { default: null },
    },
    inclusive: false,
    parseDOM: [
      {
        tag: "a[href]",
        getAttrs(dom) {
          const el = dom as HTMLElement;
          return { href: el.getAttribute("href"), title: el.getAttribute("title") };
        },
      },
    ],
    toDOM(node) {
      return [
        "a",
        {
          href: node.attrs.href,
          title: node.attrs.title,
          rel: "noopener noreferrer",
          target: "_blank",
        },
        0,
      ];
    },
  },

  em: {
    parseDOM: [
      { tag: "i" },
      { tag: "em" },
      { style: "font-style=italic" },
    ],
    toDOM() {
      return ["em", 0];
    },
  },

  strong: {
    parseDOM: [
      { tag: "strong" },
      {
        tag: "b",
        getAttrs(dom) {
          return (dom as HTMLElement).style.fontWeight !== "normal" && null;
        },
      },
      {
        style: "font-weight=400",
        clearMark: (m) => m.type.name === "strong",
      },
      {
        style: "font-weight",
        getAttrs(val) {
          return /^(bold(er)?|[5-9]\d{2,})$/.test(String(val)) && null;
        },
      },
    ],
    toDOM() {
      return ["strong", 0];
    },
  },

  strike: {
    parseDOM: [
      { tag: "s" },
      { tag: "del" },
      { tag: "strike" },
      { style: "text-decoration=line-through" },
    ],
    toDOM() {
      return ["del", 0];
    },
  },

  code: {
    excludes: "_",
    parseDOM: [{ tag: "code" }],
    toDOM() {
      return ["code", { class: "pm-inline-code" }, 0];
    },
  },
};

export const notionSchema = new Schema({ nodes, marks });
