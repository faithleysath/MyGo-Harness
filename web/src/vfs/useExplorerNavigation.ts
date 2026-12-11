import { useState } from "preact/hooks";
import { readStoredView, readStoredTreeOpen } from "./explorerTypes.ts";
import type { SortKey, SortDir, ViewMode, VfsExplorerProps } from "./explorerTypes.ts";

export function useExplorerNavigation(props: VfsExplorerProps) {
  const {
    initialFile, jumpPath
  } = props;
  // Navigation & history stack
  const [currentDir, setCurrentDir] = useState(jumpPath || initialFile?.parent_dir || "/");
  const [history, setHistory] = useState<string[]>(["/"]);
  const [historyIdx, setHistoryIdx] = useState(0);

  // View, tree, search, sorting
  const [treeOpen, setTreeOpen] = useState<boolean>(readStoredTreeOpen);
  const [expandedDirs, setExpandedDirs] = useState<Set<string>>(() => new Set(["/"]));
  const [viewMode, setViewMode] = useState<ViewMode>(readStoredView);
  const [sortKey, setSortKey] = useState<SortKey>("name");
  const [sortDir, setSortDir] = useState<SortDir>("asc");
  const [searchQuery, setSearchQuery] = useState("");
  const [searchGlobal, setSearchGlobal] = useState(false);

  // Direct path bar editing
  const [editingPathBar, setEditingPathBar] = useState(false);
  const [pathBarDraft, setPathBarDraft] = useState("/");

  return {
    currentDir, setCurrentDir, history, setHistory, historyIdx, setHistoryIdx, treeOpen, setTreeOpen,
    expandedDirs, setExpandedDirs, viewMode, setViewMode, sortKey, setSortKey, sortDir, setSortDir,
    searchQuery, setSearchQuery, searchGlobal, setSearchGlobal, editingPathBar, setEditingPathBar,
    pathBarDraft, setPathBarDraft
  };
}

export type ExplorerNavigation = ReturnType<typeof useExplorerNavigation>;
