import type { VfsEntryInfo } from "../shared/types.ts";

export const INTERNAL_DND_MIME = "application/x-mygo-vfs-paths";
export const VIEW_STORAGE_KEY = "mygo_vfs_view";
export const INSPECTOR_WIDTH_KEY = "mygo_vfs_inspector_w";
export const TREE_OPEN_KEY = "mygo_vfs_tree_open";
export const COLLATOR = new Intl.Collator(undefined, { numeric: true, sensitivity: "base" });

export type SortKey = "name" | "kind" | "size" | "modified";
export type SortDir = "asc" | "desc";
export type ViewMode = "list" | "grid";

export interface VfsClipboard {
  mode: "copy" | "cut";
  entries: VfsEntryInfo[];
}

export interface UploadProgress {
  done: number;
  total: number;
  currentName: string;
  cancelled: boolean;
}

export interface PendingConfirm {
  title: string;
  description: string;
  confirmLabel: string;
  danger?: boolean;
  onConfirm: () => Promise<void> | void;
}

export interface FolderNode {
  path: string;
  name: string;
  children: FolderNode[];
}

export interface VfsExplorerProps {
  onOpenDoc?: (id: string) => void;
  onOpenCanvas?: (id: string | null) => void;
  initialFile?: VfsEntryInfo | null;
  jumpPath?: string | null;
  onJumpHandled?: () => void;
  onDirtyChange?: (dirty: boolean) => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}

export function readStoredView(): ViewMode {
  try {
    return localStorage.getItem(VIEW_STORAGE_KEY) === "grid" ? "grid" : "list";
  } catch {
    return "list";
  }
}

export function readStoredInspectorWidth(): number {
  try {
    const n = Number(localStorage.getItem(INSPECTOR_WIDTH_KEY));
    if (Number.isFinite(n) && n >= 320 && n <= 760) return n;
  } catch {}
  return 440;
}

export function readStoredTreeOpen(): boolean {
  try {
    const v = localStorage.getItem(TREE_OPEN_KEY);
    if (v === "0") return false;
    if (v === "1") return true;
  } catch {}
  return typeof window !== "undefined" ? window.innerWidth >= 1024 : true;
}

export function isInteractiveTarget(target: EventTarget | null): boolean {
  const el = target instanceof HTMLElement ? target : null;
  if (!el) return false;
  return Boolean(el.closest('button, a, input, textarea, select, [role="menuitem"]'));
}

export function isEditableFocus(target: EventTarget | null): boolean {
  const el = target instanceof HTMLElement ? target : null;
  if (!el) return false;
  if (el.isContentEditable) return true;
  const tag = el.tagName;
  return tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT";
}
