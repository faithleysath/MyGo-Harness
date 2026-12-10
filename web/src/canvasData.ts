import { apiFetch } from "./api.ts";
import type { BranchInfo, VfsEntryInfo } from "./types.ts";

export interface Placement {
  id: string;
  directory_id: string;
  target_kind: "entry" | "branch" | "revision" | "run";
  target_id: string;
  x: number;
  y: number;
  w: number;
  h: number;
  collapsed: boolean;
  color: string;
  hlc_ts: string;
}

export interface CanvasLink {
  id: string;
  directory_id: string;
  from_placement_id: string;
  to_placement_id: string;
  label: string;
}

type Branch = Pick<BranchInfo, "id" | "title" | "heads"> & { heads_truncated: boolean };
interface CanvasPage {
  commit_cursor: number;
  branches: Branch[];
  placements: Placement[];
  links: CanvasLink[];
  next: Record<"after_entry" | "after_branch" | "after_placement" | "after_link", string | null>;
}

export interface CanvasData {
  cursor: number;
  next: CanvasPage["next"];
  directory: VfsEntryInfo | null;
  entries: VfsEntryInfo[];
  branches: Branch[];
  placements: Placement[];
  links: CanvasLink[];
}

export interface CanvasCard {
  key: string;
  kind: Placement["target_kind"];
  target: string;
  title: string;
  heads: string[];
  headsTruncated?: boolean;
  entry?: VfsEntryInfo;
  placement?: Placement;
  x: number;
  y: number;
  w: number;
  h: number;
}

function layoutPage(id: string | null, signal: AbortSignal, after?: CanvasPage["next"]) {
  const params = new URLSearchParams({ limit: "128" });
  if (id) params.set("directory_id", id);
  if (after) for (const [key, value] of Object.entries(after)) if (value) params.set(key, value);
  return apiFetch<CanvasPage>(`/canvas?${params}`, { signal });
}

export function moreLayout(data: CanvasData): boolean {
  return Boolean(data.next.after_branch || data.next.after_placement || data.next.after_link);
}

export async function extendCanvas(data: CanvasData, signal: AbortSignal): Promise<CanvasData> {
  const after = data.next;
  const page = await layoutPage(data.directory?.entry_id || null, signal, after);
  // Each index pages independently. Ignore the first page repeated by an exhausted index.
  return {
    ...data,
    branches: after.after_branch ? data.branches.concat(page.branches) : data.branches,
    placements: after.after_placement ? data.placements.concat(page.placements) : data.placements,
    links: after.after_link ? data.links.concat(page.links) : data.links,
    next: {
      after_entry: page.next.after_entry,
      after_branch: after.after_branch && page.next.after_branch,
      after_placement: after.after_placement && page.next.after_placement,
      after_link: after.after_link && page.next.after_link,
    },
  };
}

export async function readCanvas(id: string | null, signal: AbortSignal, pages: number): Promise<CanvasData> {
  const [directory, listing, first] = await Promise.all([
    id ? apiFetch<VfsEntryInfo>(`/entries/${encodeURIComponent(id)}`, { signal }) : null,
    apiFetch<{ entries: VfsEntryInfo[]; commit_cursor: number }>(id ? `/vfs?directory_id=${encodeURIComponent(id)}` : "/vfs?path=/", { signal }),
    layoutPage(id, signal),
  ]);
  // The VFS listing owns projected names (including conflicts and the virtual recovery folder).
  let data: CanvasData = { directory, entries: listing.entries, branches: first.branches,
    placements: first.placements, links: first.links, next: first.next, cursor: Math.min(first.commit_cursor, listing.commit_cursor) };
  for (let n = 1; n < pages && moreLayout(data); n++) data = await extendCanvas(data, signal);
  return data;
}

export function canvasCards(data: CanvasData, allBranches: BranchInfo[]): CanvasCard[] {
  const members = new Map<string, Omit<CanvasCard, "key" | "x" | "y" | "w" | "h">>();
  for (const entry of data.entries) {
    const target = entry.entry_id || entry.path;
    members.set(target, { kind: "entry", target, title: entry.name, heads: entry.heads, entry });
  }
  for (const branch of data.branches) {
    members.set(branch.id, { kind: "branch", target: branch.id, title: branch.title, heads: branch.heads, headsTruncated: branch.heads_truncated });
  }
  const branches = new Map(allBranches.map(b => [b.id, b]));
  const placed = new Set<string>();
  const cards: CanvasCard[] = data.placements.map(p => {
    placed.add(p.target_id);
    const branch = p.target_kind === "branch" ? branches.get(p.target_id) : undefined;
    const member = members.get(p.target_id) || { kind: p.target_kind, target: p.target_id, title: branch?.title || p.target_id, heads: branch?.heads || [] };
    return { ...member, key: p.id, placement: p, x: p.x, y: p.y, w: p.w, h: p.collapsed ? 44 : p.h };
  });
  let index = 0;
  for (const member of members.values()) {
    const slot = index++;
    if (!placed.has(member.target)) {
      cards.push({ ...member, key: member.target, x: (slot % 3) * 312, y: Math.floor(slot / 3) * 218, w: 280, h: 180 });
    }
  }
  return cards;
}
