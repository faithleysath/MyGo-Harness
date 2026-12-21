import { useEffect, useState } from "preact/hooks";
import { api, query, card, type Entry, type Extension } from "../api";
import { Icon } from "../ui/Icons";
export type TreeProps = {
  extensions: Extension[];
  path: string;
  folder: string;
  version: number;
  open: (e: Entry) => void;
  select: (p: string) => void;
  current?: Entry;
  warn: (s: string) => void;
};
export function SidebarTree(props: TreeProps) {
  const { path, version, current } = props;
  const [list, set] = useState<Entry[]>([]),
    [expanded, toggle] = useState<string[]>([]);
  useEffect(() => {
    let live = true;
    api("fs/list" + query(path))
      .then((v) => live && set(v))
      .catch((e) => props.warn(e.message));
    return () => {
      live = false;
    };
  }, [path, version]);
  return (
    <div class="tree">
      {list.map((e) => {
        const uri = (path === "/" ? "" : path) + "/" + e.name,
          dir = e.kind === "dir",
          custom = e.extType && !e.extType.startsWith("mygo/"),
          show = expanded.includes(uri);
        return (
          <div key={e.entryId}>
            <button
              aria-current={
                dir ? props.folder === uri : current?.entryId === e.entryId
              }
              draggable
              onDragStart={(ev) =>
                ev.dataTransfer?.setData("application/mygo", e.entryId)
              }
              title={custom ? "双击打开扩展详情" : undefined}
              onDblClick={() => {
                if (custom) {
                  props.select(dir ? uri : path);
                  props.open(e);
                }
              }}
              onClick={(event) => {
                if (custom && event.detail === 0) {
                  props.select(dir ? uri : path);
                  return props.open(e);
                }
                if (custom && !dir) return;
                if (!dir) {
                  props.select(path);
                  props.open(e);
                  return;
                }
                props.select(uri);
                toggle(
                  show ? expanded.filter((x) => x !== uri) : [...expanded, uri],
                );
              }}
            >
              {dir && <Icon n={show ? "chevronDown" : "chevron"} s={12} />}
              <Icon
                n={
                  dir
                    ? show
                      ? "folderOpen"
                      : "folder"
                    : e.extType === "mygo/canvas"
                      ? "layout"
                      : e.kind === "file"
                        ? "fileText"
                        : "chat"
                }
              />
              <span class="truncate">{e.name}</span>
              {e.extType && !e.extType.startsWith("mygo/") && (
                <small>{card(e, props.extensions).summary}</small>
              )}
            </button>
            {dir && show && <SidebarTree {...props} path={uri} />}
          </div>
        );
      })}
    </div>
  );
}
