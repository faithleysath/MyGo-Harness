import { useRef, useState } from "preact/hooks";
import { readStoredInspectorWidth } from "./explorerTypes.ts";

export function useInspectorSelection() {
  // Selection, focus cursor, inline rename
  const [selectedPaths, setSelectedPaths] = useState<Set<string>>(() => new Set());
  const [anchorPath, setAnchorPath] = useState<string | null>(null);
  const [focusedPath, setFocusedPath] = useState<string | null>(null);
  const [renamingPath, setRenamingPath] = useState<string | null>(null);
  const [renameDraft, setRenameDraft] = useState("");
  const renameInputRef = useRef<HTMLInputElement>(null);
  const renameSession = useRef<string | null>(null);
  const resizeCleanup = useRef<(() => void) | null>(null);

  // Right preview/editor inspector pane
  const [inspectorOpen, setInspectorOpen] = useState(false);
  const [inspectorEditInit, setInspectorEditInit] = useState(false);
  const [inspectorExpanded, setInspectorExpanded] = useState(false);
  const [inspectorWidth, setInspectorWidth] = useState<number>(readStoredInspectorWidth);
  const [previewDirty, setPreviewDirty] = useState(false);
  return {
    selectedPaths, setSelectedPaths, anchorPath, setAnchorPath, focusedPath, setFocusedPath, renamingPath,
    setRenamingPath, renameDraft, setRenameDraft, renameInputRef, renameSession, resizeCleanup,
    inspectorOpen, setInspectorOpen, inspectorEditInit, setInspectorEditInit, inspectorExpanded,
    setInspectorExpanded, inspectorWidth, setInspectorWidth, previewDirty, setPreviewDirty
  };
}

export type InspectorSelection = ReturnType<typeof useInspectorSelection>;
