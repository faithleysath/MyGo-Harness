import type { VfsExplorerProps } from "./explorerTypes.ts";
import { useExplorerNavigation } from "./useExplorerNavigation.ts";
import { useInspectorSelection } from "./useInspectorSelection.ts";
import { useTransferState } from "./useTransferState.ts";
import { useDirectoryView } from "./useDirectoryView.ts";
import { useFileOperations } from "./useFileOperations.ts";
import { useExplorerInteractions } from "./useExplorerInteractions.ts";

export function useExplorer(props: VfsExplorerProps) {
  const explorerNavigation = useExplorerNavigation(props);
  const inspectorSelection = useInspectorSelection();
  const transferState = useTransferState();
  const directoryView = useDirectoryView(props, explorerNavigation, inspectorSelection, transferState);
  const fileOperations = useFileOperations(props, explorerNavigation, inspectorSelection, transferState, directoryView);
  const explorerInteractions = useExplorerInteractions(props, explorerNavigation, inspectorSelection, transferState, directoryView, fileOperations);
  return {
    props, explorerNavigation, inspectorSelection, transferState, directoryView, fileOperations,
    explorerInteractions
  };
}

export type Explorer = ReturnType<typeof useExplorer>;
