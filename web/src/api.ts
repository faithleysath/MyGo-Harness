export type Entry = {
  entryId: string;
  name: string;
  kind: string;
  extType?: string;
  meta?: Record<string, unknown>;
  owner?: string;
  structural?: boolean;
};
export type Run = (f: () => Promise<void>) => void;
export type Focus = {
  anchor: Record<string, unknown>;
  targetRevision?: string;
  label: string;
};
export type Pane = { entry: Entry; run: Run; focus: (f?: Focus) => void };
export type Extension = {
  id: string;
  enabled: boolean;
  revision: string;
  files?: Record<string, string>;
  entryState?: unknown;
  notesState?: unknown;
  ui?: { entry: string; assets?: string[] };
  backend?: string;
  error?: string;
  drivers?: { id: string }[];
  types?: {
    local_type: string;
    actions?: { name: string }[];
    kind: string;
    card?: { title?: string; summary?: string };
  }[];
};
export function card(e: Entry, extensions: Extension[]) {
  const type = e.extType;
  if (!type || type.startsWith("mygo/"))
    return { title: e.name, summary: type || e.kind };
  const [id, name] = type.split("/"),
    ext = extensions.find((x) => x.id === id);
  const registered =
    ext?.enabled &&
    ext.types?.find((t) => t.local_type === name && t.kind === e.kind);
  if (!registered)
    return {
      title: e.name,
      summary: ext && !ext.enabled ? "扩展未启用" : "扩展未注册",
    };
  const field = (path?: string) => {
    const value = path?.startsWith("meta.")
      ? e.meta?.[path.slice(5)]
      : undefined;
    return typeof value === "string" ? value.slice(0, 120) : "";
  };
  return {
    title: field(registered.card?.title) || e.name,
    summary: field(registered.card?.summary) || type,
  };
}
let bearer = "";
export function authorize(token: string) {
  bearer = token;
}
export const headers = () => ({
  Authorization: "Bearer " + bearer,
  "Idempotency-Key": crypto.randomUUID(),
  "Content-Type": "application/json",
});
export async function api(
  path: string,
  data?: object,
  method = data ? "POST" : "GET",
) {
  const response = await fetch("/v1/" + path, {
    method,
    headers: headers(),
    body: JSON.stringify(data),
  });
  if (!response.ok)
    throw Error(
      response.status === 409
        ? "内容已变更，请重新打开"
        : response.status === 403
          ? "访问令牌无效"
          : "请求失败 · " + response.status,
    );
  return response.json();
}
export const query = (uri: string) => "?uri=" + encodeURIComponent(uri);

export function check(r: { conflict?: boolean }) {
  if (r.conflict) throw Error("并发修改已保留为多个版本，请合并后继续");
}
