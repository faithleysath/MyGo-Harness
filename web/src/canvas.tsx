import { useEffect, useState, useRef } from "preact/hooks";
import {
  api,
  card,
  check,
  query,
  type Extension,
  type Entry,
  type Pane,
} from "./api";

type Card = { x: number; y: number; w: number; h: number; target: string };
type Board = {
  placements: Record<string, Card>;
  links: Record<string, { from: string; to: string; label: string }>;
};
type View = { x: number; y: number; z: number };
type Props = Pane & {
  open: (e: Entry) => void;
  extensions: Extension[];
  created: (e: Entry) => void;
};
export function Canvas({
  entry,
  run,
  focus,
  open,
  extensions,
  created,
}: Props) {
  const [data, set] = useState<Board>({ placements: {}, links: {} }),
    [revision, base] = useState<string | null>(),
    [cards, cache] = useState<Record<string, Entry>>({});
  const key = "mygo.camera." + entry.entryId;
  const [view, pan] = useState<View>(
    () =>
      JSON.parse(localStorage.getItem(key) || "null") || { x: 0, y: 0, z: 1 },
  );
  const [picked, pick] = useState(""),
    [link, wire] = useState(""),
    [busy, lock] = useState(false),
    [target, type] = useState("");
  const drag = useRef<
    { x: number; y: number; id: string; start: View | Card } | undefined
  >(undefined);
  const area = useRef<HTMLDivElement>(null);
  const { placements, links } = data;
  async function load() {
    if (entry.owner) {
      base(null);
      return;
    }
    const doc = await api("fs" + query("mygo://" + entry.entryId));
    const board = JSON.parse(doc.text) as Board;
    board.placements ??= {};
    board.links ??= {};
    set(board);
    base(doc.revision);
    const todo = [
      ...new Set(Object.values(board.placements).map((p) => p.target)),
    ].filter((id) => !cards[id]);
    const next = { ...cards };
    await Promise.all(
      Array.from({ length: 6 }, async () => {
        while (todo.length) {
          const id = todo.pop()!;
          try {
            next[id] = await api("entries/" + id);
          } catch {
            /* missing source */
          }
        }
      }),
    );
    cache(next);
  }
  useEffect(() => run(load), [entry.entryId]);
  useEffect(() => {
    const t = setTimeout(
      () => localStorage.setItem(key, JSON.stringify(view)),
      200,
    );
    return () => clearTimeout(t);
  }, [key, view]);
  function change(action: string, args: object) {
    if (busy || revision === undefined) return;
    run(async () => {
      lock(true);
      try {
        const r = await api(
          "entries/" + (entry.owner || entry.entryId) + "/call",
          { action, ...args, baseRevision: revision },
        );
        check(r);
        wire("");
        pick("");
        focus();
        if (entry.owner) {
          localStorage.setItem(
            "mygo.camera." + r.entryId,
            JSON.stringify(view),
          );
          created(await api("entries/" + r.entryId));
        } else await load();
      } catch (e) {
        await load();
        throw e;
      } finally {
        lock(false);
      }
    });
  }
  function place(uri: string, x: number, y: number) {
    change("place", {
      target: uri,
      x: (x - view.x) / view.z,
      y: (y - view.y) / view.z,
    });
  }
  function zoom(ratio: number, x: number, y: number) {
    const z = Math.min(4, Math.max(0.15, view.z * ratio));
    pan({
      x: x - ((x - view.x) * z) / view.z,
      y: y - ((y - view.y) * z) / view.z,
      z,
    });
  }
  const selected = placements[picked];
  return (
    <>
      <div class="row toolbar">
        <input
          aria-label="摆放路径"
          value={target}
          onInput={(e) => type(e.currentTarget.value)}
          placeholder="从左侧拖入，或填写 /路径"
        />
        <button
          disabled={!target || busy}
          onClick={() => place(target, 48, 48)}
        >
          摆放
        </button>
        <button onClick={() => zoom(0.8, 0, 0)}>−</button>
        <button onClick={() => pan({ x: 0, y: 0, z: 1 })}>
          {Math.round(view.z * 100)}%
        </button>
        <button onClick={() => zoom(1.25, 0, 0)}>＋</button>
        {selected && (
          <>
            <button onClick={() => wire(link ? "" : picked)}>
              {link ? "取消连线" : "连线"}
            </button>
            <button
              onClick={() =>
                focus({
                  label: "画布卡片",
                  anchor: { kind: "placement_id", placement_id: picked },
                  targetRevision: revision!,
                })
              }
            >
              批注卡片
            </button>
            <button onClick={() => change("remove", { placementId: picked })}>
              移除卡片
            </button>
          </>
        )}
      </div>
      <div
        class="board"
        ref={area}
        aria-label="无限画布"
        style={{
          backgroundPosition: view.x + "px " + view.y + "px",
          backgroundSize: 24 * view.z + "px " + 24 * view.z + "px",
        }}
        onDragOver={(e) => e.preventDefault()}
        onDrop={(e) => {
          e.preventDefault();
          const r = e.currentTarget.getBoundingClientRect(),
            id = e.dataTransfer?.getData("application/mygo");
          if (id) place(id, e.clientX - r.left, e.clientY - r.top);
        }}
        onWheel={(e) => {
          e.preventDefault();
          const r = e.currentTarget.getBoundingClientRect();
          zoom(
            Math.exp(-e.deltaY * 0.001),
            e.clientX - r.left,
            e.clientY - r.top,
          );
        }}
        onPointerDown={(e) => {
          if (busy || e.button !== 0 || (e.target as Element).closest("line"))
            return;
          const el = (e.target as Element).closest<HTMLElement>("[data-card]");
          const id = el?.dataset.card || "";
          if (link && id && id !== link) {
            change("link", { from: link, to: id });
            return;
          }
          pick(id);
          if (!id) wire("");
          drag.current = {
            id,
            x: e.clientX,
            y: e.clientY,
            start: placements[id] || view,
          };
          (el || e.currentTarget).setPointerCapture(e.pointerId);
        }}
        onPointerMove={(e) => {
          const d = drag.current;
          if (!d) return;
          const ratio = d.id ? view.z : 1,
            x = d.start.x + (e.clientX - d.x) / ratio,
            y = d.start.y + (e.clientY - d.y) / ratio;
          if (!d.id) pan({ ...view, x, y });
          else
            set({
              ...data,
              placements: {
                ...placements,
                [d.id]: { ...placements[d.id], x, y },
              },
            });
        }}
        onPointerCancel={() => {
          drag.current = undefined;
          run(load);
        }}
        onPointerUp={(e) => {
          const d = drag.current;
          drag.current = undefined;
          if (d?.id && (d.x !== e.clientX || d.y !== e.clientY))
            change("move", {
              placementId: d.id,
              x: d.start.x + (e.clientX - d.x) / view.z,
              y: d.start.y + (e.clientY - d.y) / view.z,
            });
        }}
      >
        {!Object.keys(placements).length && (
          <p>把对象拖到这里 · 原件留在原处</p>
        )}
        <div
          class="world"
          style={{
            transform:
              "translate(" +
              view.x +
              "px," +
              view.y +
              "px) scale(" +
              view.z +
              ")",
          }}
        >
          <svg width="1" height="1">
            {Object.entries(links).map(([id, l]) => {
              const a = placements[l.from],
                b = placements[l.to];
              return (
                a &&
                b && (
                  <line
                    key={id}
                    x1={a.x + a.w / 2}
                    y1={a.y + a.h / 2}
                    x2={b.x + b.w / 2}
                    y2={b.y + b.h / 2}
                    onDblClick={() => change("unlink", { linkId: id })}
                  >
                    <title>{l.label || "双击删除连线"}</title>
                  </line>
                )
              );
            })}
          </svg>
          {Object.entries(placements).map(([id, p]) => {
            const source = cards[p.target],
              info = source
                ? card(source, extensions)
                : { title: "原件不可用", summary: p.target };
            return (
              <button
                key={id}
                data-card={id}
                aria-current={picked === id}
                class="card"
                style={{
                  left: p.x + "px",
                  top: p.y + "px",
                  width: p.w + "px",
                  height: p.h + "px",
                }}
                onDblClick={() => source && open(source)}
                onKeyDown={(e) => {
                  if (e.key === "Enter" && source) open(source);
                }}
              >
                <b>{info.title}</b>
                <small>{info.summary}</small>
              </button>
            );
          })}
        </div>
      </div>
    </>
  );
}
