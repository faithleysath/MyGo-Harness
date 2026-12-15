import { useRef, useState } from "preact/hooks";
import type { VfsEntryInfo } from "../shared/types.ts";
import type { ContextMenuState } from "../ui/ui.tsx";
import type { VfsClipboard, UploadProgress, PendingConfirm } from "./explorerTypes.ts";

export function useTransferState() {
  // Virtual clipboard & Drag-and-Drop
  const [clipboard, setClipboard] = useState<VfsClipboard | null>(null);
  const [dragTargetPath, setDragTargetPath] = useState<string | null>(null);
  const draggingPathsRef = useRef<string[]>([]);
  const [externalDragOver, setExternalDragOver] = useState(false);
  const externalDragDepthRef = useRef(0);

  // Upload queue progress
  const [uploadProgress, setUploadProgress] = useState<UploadProgress | null>(null);
  const uploadAbortRef = useRef(false);
  const uploadFileInputRef = useRef<HTMLInputElement>(null);
  const uploadFolderInputRef = useRef<HTMLInputElement>(null);

  // Modals & menus
  const [createModal, setCreateModal] = useState<{ kind: "file" | "dir"; dir: string } | null>(null);
  const [createDraft, setCreateDraft] = useState("");
  const [createBusy, setCreateBusy] = useState(false);

  const [transferModal, setTransferModal] = useState<{
    mode: "move" | "copy";
    entries: VfsEntryInfo[];
    targetDir: string;
    addingFolder: boolean;
    newFolderDraft: string;
    busy: boolean;
  } | null>(null);

  const [ctxMenu, setCtxMenu] = useState<ContextMenuState | null>(null);
  const [confirmState, setConfirmState] = useState<PendingConfirm | null>(null);
  const [liveStatus, setLiveStatus] = useState("");
  return {
    clipboard, setClipboard, dragTargetPath, setDragTargetPath, draggingPathsRef, externalDragOver,
    setExternalDragOver, externalDragDepthRef, uploadProgress, setUploadProgress, uploadAbortRef,
    uploadFileInputRef, uploadFolderInputRef, createModal, setCreateModal, createDraft, setCreateDraft,
    createBusy, setCreateBusy, transferModal, setTransferModal, ctxMenu, setCtxMenu, confirmState,
    setConfirmState, liveStatus, setLiveStatus
  };
}

export type TransferState = ReturnType<typeof useTransferState>;
