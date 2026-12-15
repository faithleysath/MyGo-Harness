import type { CanvasLink, CanvasPage, Placement, EntryComment } from "../shared/types.ts";
import { apiFetch } from "./http.ts";

export function updateResourceComment(
  id: string,
  body: {
    body?: string | null;
    status?: string | null;
    reply?: string | null;
    resolved_by_message_id?: string | null;
  },
) {
  return apiFetch<EntryComment>(`/comments/${encodeURIComponent(id)}`, { method: "PATCH", body });
}

export function createResourceCanvasLink(body: {
  directory_id?: string | null;
  from_placement_id: string;
  to_placement_id: string;
  label?: string;
}) {
  return apiFetch<CanvasLink>("/canvas/links", { method: "POST", body });
}

export function deleteResourcePlacement(id: string) {
  return apiFetch<void>(`/placements/${encodeURIComponent(id)}`, { method: "DELETE" });
}

export function getCanvas(query: URLSearchParams, signal: AbortSignal) {
  return apiFetch<CanvasPage>(`/canvas?${query}`, { signal });
}

type Layout = Partial<Pick<Placement, "x" | "y" | "w" | "h" | "collapsed" | "color">>;
export function patchPlacement(id: string, body: Layout) {
  return apiFetch<Placement>(`/placements/${encodeURIComponent(id)}`, { method: "PATCH", body });
}

export function createPlacement(
  body: Layout & Pick<Placement, "target_kind" | "target_id"> & { directory_id: string | null },
) {
  return apiFetch<Placement>("/placements", { method: "POST", body });
}

export function entryComments(id: string, after: string, signal: AbortSignal) {
  const query = new URLSearchParams({ limit: "64" });
  if (after) query.set("after", after);
  return apiFetch<{ comments: EntryComment[]; next: string | null }>(
    `/entries/${encodeURIComponent(id)}/comments?${query}`,
    { signal },
  );
}

export function createComment(id: string, revision: string | null | undefined, text: string) {
  return apiFetch<EntryComment>(`/entries/${encodeURIComponent(id)}/comments`, {
    method: "POST",
    body: { revision_id: revision, body: text },
  });
}

export function updateLink(id: string, label: string | null) {
  return apiFetch<CanvasLink | null>(
    `/canvas/links/${encodeURIComponent(id)}`,
    label === null ? { method: "DELETE" } : { method: "PATCH", body: { label } },
  );
}
