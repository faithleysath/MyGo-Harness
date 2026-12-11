import type { VfsPreviewPaneProps } from "./previewTypes.ts";
import { useEntryInspector } from "./useEntryInspector.ts";
import type { EntryInspector } from "./useEntryInspector.ts";
import { SelectionPreview } from "./SelectionPreview.tsx";
import { FilePreview } from "./FilePreview.tsx";

export function VfsPreviewPane(props: VfsPreviewPaneProps) {
  const single = props.selectedEntries.length > 1 ? null : props.activeEntry || props.selectedEntries[0];
  return <EntryInspector key={single?.entry_id || single?.path || "selection"} {...props} />;
}

function EntryInspector(props: VfsPreviewPaneProps) {
  const inspector = useEntryInspector(props);
  return inspector.isMulti || inspector.isSingleDir
    ? <SelectionPreview props={props} inspector={inspector} />
    : <FilePreview props={props} inspector={inspector} />;
}
