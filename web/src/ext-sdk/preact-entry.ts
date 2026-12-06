export {
  Component,
  Fragment,
  cloneElement,
  createContext,
  createElement,
  createRef,
  h,
  isValidElement,
  options,
  render,
  toChildArray,
} from "preact";
export {
  useCallback,
  useContext,
  useDebugValue,
  useEffect,
  useErrorBoundary,
  useId,
  useImperativeHandle,
  useLayoutEffect,
  useMemo,
  useReducer,
  useRef,
  useState,
} from "preact/hooks";

import { Fragment, h } from "preact";
import type { ComponentChildren, VNode } from "preact";

// Zero-dependency lightweight tagged-template JSX parser (`html\`<div class="a">${x}</div>\``)
// for zero-build offline Preact extensions (~1 KB minified).
const MODE_TEXT = 0;
const MODE_TAG_NAME = 1;
const MODE_ATTR = 2;
const MODE_ATTR_VAL = 3;
const MODE_COMMENT = 4;

type TreeNode = {
  tag: unknown;
  props: Record<string, unknown> | null;
  children: unknown[];
};

const TEMPLATE_CACHE = new WeakMap<TemplateStringsArray, Array<[number, unknown]>>();

export function html(statics: TemplateStringsArray, ...fields: unknown[]): VNode | VNode[] | null {
  // Compile once per call-site template array into a flat instruction stream?
  // Even simpler & rock-solid: direct single-pass recursive-descent stack parser (~0.02ms per render).
  const root: TreeNode = { tag: Fragment, props: null, children: [] };
  const stack: TreeNode[] = [root];

  let mode = MODE_TEXT;
  let buf = "";
  let quote = "";
  let propName = "";
  let closingTag = false;

  const current = () => stack[stack.length - 1];

  const pushChild = (val: unknown) => {
    if (val === false || val === true || val === null || val === undefined) return;
    if (typeof val === "string" && val.length === 0) return;
    current().children.push(val);
  };

  const flushText = () => {
    if (!buf) return;
    // Collapse pure inter-tag whitespace containing newlines
    const text = buf;
    buf = "";
    if (/^\s*\n\s*$/.test(text)) return;
    pushChild(text);
  };

  const setProp = (name: string, val: unknown) => {
    const node = current();
    if (!node.props) node.props = {};
    node.props[name] = val;
  };

  const commitAttr = (val: unknown) => {
    if (propName) {
      setProp(propName, val);
      propName = "";
    }
  };

  const finalizeNode = (node: TreeNode): VNode => {
    const kids = node.children as ComponentChildren[];
    return h(node.tag as never, node.props as never, ...(kids as never[]));
  };

  const closeCurrent = () => {
    if (stack.length <= 1) return;
    const finished = stack.pop()!;
    pushChild(finalizeNode(finished));
  };

  for (let i = 0; i < statics.length; i++) {
    const chunk = statics[i];
    for (let j = 0; j < chunk.length; j++) {
      const ch = chunk[j];

      if (mode === MODE_COMMENT) {
        if (ch === "-" && chunk[j + 1] === "-" && chunk[j + 2] === ">") {
          j += 2;
          mode = MODE_TEXT;
        }
        continue;
      }

      if (mode === MODE_TEXT) {
        if (ch === "<") {
          if (chunk.slice(j, j + 4) === "<!--") {
            flushText();
            j += 3;
            mode = MODE_COMMENT;
            continue;
          }
          flushText();
          closingTag = false;
          buf = "";
          if (chunk[j + 1] === "/") {
            closingTag = true;
            j += 1;
          }
          mode = MODE_TAG_NAME;
        } else {
          buf += ch;
        }
        continue;
      }

      if (mode === MODE_TAG_NAME) {
        if (ch === ">") {
          const name = buf.trim();
          buf = "";
          if (closingTag) {
            closeCurrent();
          } else {
            stack.push({ tag: name || Fragment, props: null, children: [] });
          }
          mode = MODE_TEXT;
        } else if (ch === "/" && chunk[j + 1] === ">") {
          const name = buf.trim();
          buf = "";
          j += 1;
          if (!closingTag) {
            stack.push({ tag: name || Fragment, props: null, children: [] });
            closeCurrent();
          }
          mode = MODE_TEXT;
        } else if (/\s/.test(ch)) {
          const name = buf.trim();
          buf = "";
          if (!closingTag && name) {
            stack.push({ tag: name, props: null, children: [] });
          }
          mode = MODE_ATTR;
        } else {
          buf += ch;
        }
        continue;
      }

      if (mode === MODE_ATTR) {
        if (ch === ">") {
          if (buf.trim()) setProp(buf.trim(), true);
          buf = "";
          if (closingTag) closeCurrent();
          mode = MODE_TEXT;
        } else if (ch === "/" && chunk[j + 1] === ">") {
          if (buf.trim()) setProp(buf.trim(), true);
          buf = "";
          j += 1;
          closeCurrent();
          mode = MODE_TEXT;
        } else if (ch === "=") {
          propName = buf.trim();
          buf = "";
          quote = "";
          mode = MODE_ATTR_VAL;
        } else if (/\s/.test(ch)) {
          if (buf.trim()) {
            setProp(buf.trim(), true);
            buf = "";
          }
        } else {
          buf += ch;
        }
        continue;
      }

      if (mode === MODE_ATTR_VAL) {
        if (!quote) {
          if (ch === '"' || ch === "'") {
            quote = ch;
          } else if (/\s/.test(ch)) {
            if (buf) {
              commitAttr(buf);
              buf = "";
              mode = MODE_ATTR;
            }
          } else if (ch === ">") {
            commitAttr(buf);
            buf = "";
            mode = MODE_TEXT;
          } else if (ch === "/" && chunk[j + 1] === ">") {
            commitAttr(buf);
            buf = "";
            j += 1;
            closeCurrent();
            mode = MODE_TEXT;
          } else {
            buf += ch;
          }
        } else if (ch === quote) {
          commitAttr(buf);
          buf = "";
          quote = "";
          mode = MODE_ATTR;
        } else {
          buf += ch;
        }
      }
    }

    // Handle interpolated value `${fields[i]}`
    if (i < fields.length) {
      const val = fields[i];
      if (mode === MODE_TEXT) {
        flushText();
        if (Array.isArray(val)) {
          for (const item of val) pushChild(item);
        } else {
          pushChild(val);
        }
      } else if (mode === MODE_TAG_NAME) {
        if (!closingTag) {
          stack.push({ tag: val || Fragment, props: null, children: [] });
          buf = "";
          mode = MODE_ATTR;
        }
      } else if (mode === MODE_ATTR) {
        // Support spread `...${obj}`
        if (buf.trim() === "..." && val && typeof val === "object") {
          const node = current();
          if (!node.props) node.props = {};
          Object.assign(node.props, val as Record<string, unknown>);
          buf = "";
        }
      } else if (mode === MODE_ATTR_VAL) {
        if (!quote && !buf) {
          commitAttr(val);
          mode = MODE_ATTR;
        } else {
          buf += val == null ? "" : String(val);
        }
      }
    }
  }

  flushText();
  void TEMPLATE_CACHE;
  if (root.children.length === 0) return null;
  if (root.children.length === 1) return root.children[0] as VNode;
  return root.children as VNode[];
}
