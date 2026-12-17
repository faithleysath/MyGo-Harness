import type { VfsEntryInfo } from "../shared/types.ts";

export interface FolderStats {
  directCount: number;
  totalFiles: number;
  totalDirs: number;
  totalBytes: number;
}

export interface VfsPreviewPaneProps {
  selectedEntries: VfsEntryInfo[];
  activeEntry: VfsEntryInfo | null;
  folderStatsByPath: Map<string, FolderStats>;
  initialEditMode?: boolean;
  expanded: boolean;
  width: number;
  onToggleExpand: () => void;
  onStartResize: (e: PointerEvent) => void;
  onClose: () => void;
  onOpenFolder: (path: string) => void;
  onOpenDoc?: (entryId: string) => void;
  onNewFileInFolder: (dirPath: string) => void;
  onRename: (entry: VfsEntryInfo) => void;
  onDuplicate: (entry: VfsEntryInfo) => void;
  onMoveEntries: (entries: VfsEntryInfo[]) => void;
  onDeleteEntries: (entries: VfsEntryInfo[]) => void;
  onSaved: (entry: VfsEntryInfo) => void;
  onDirtyChange: (entry: VfsEntryInfo | null) => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
}
