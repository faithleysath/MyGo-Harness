import { copyText } from "../shared/clipboard.ts";
import { formatAbsTime, formatBytesCompact } from "../shared/format.ts";
import { Icon } from "../ui/Icons.tsx";
import { formatVfsTime } from "./vfsUtils.ts";
import type { VfsPreviewPaneProps } from "./previewTypes.ts";
import type { EntryInspector } from "./useEntryInspector.ts";

export function SelectionPreview({ props, inspector }: { props: VfsPreviewPaneProps; inspector: EntryInspector }) {
  const {
    selectedEntries, folderStatsByPath, expanded, onStartResize, onClose, onOpenFolder, onNewFileInFolder,
    onRename, onMoveEntries, onDeleteEntries, onToast
  } = props;
  const {
    locale, t, zh, snapshots, snapBusy, isMulti, singleEntry, isSingleDir, snapError,
    changeSnapshot, handleDownload, paneStyle
  } = inspector;
  // Multi-selection inspector
  if (isMulti) {
    let dirCount = 0;
    let fileCount = 0;
    let totalBytes = 0;
    for (const ent of selectedEntries) {
      if (ent.entry_type === "dir") {
        dirCount += 1;
        totalBytes += folderStatsByPath.get(ent.path)?.totalBytes ?? 0;
      } else {
        fileCount += 1;
        totalBytes += ent.byte_len;
      }
    }
    return (
      <aside class={`vfs-inspector ${expanded ? "is-expanded" : ""}`} style={paneStyle}>
        {!expanded && (
          <div
            class="vfs-resizer"
            role="separator"
            aria-orientation="vertical"
            aria-label={t("Resize preview panel")}
            onPointerDown={onStartResize}
          />
        )}
        <div class="vfs-insp-head">
          <div class="vfs-insp-title-wrap">
            <span class="vfs-insp-title">
              {zh ? `已选 ${selectedEntries.length} 项` : `${selectedEntries.length} items selected`}
            </span>
          </div>
          <button
            type="button"
            class="btn-icon btn-xs"
            title={t("Close")}
            aria-label={t("Close")}
            onClick={onClose}
          >
            <Icon n="x" s={14} />
          </button>
        </div>
        <div class="vfs-insp-summary">
          <div class="vfs-insp-hero-icon cat-dir" aria-hidden="true">
            <Icon n="layers" s={24} />
          </div>
          <div class="vfs-insp-hero-name">
            {zh ? `${selectedEntries.length} 个项目` : `${selectedEntries.length} items`}
          </div>
          <div class="vfs-meta-grid">
            <div class="vfs-meta-row">
              <span class="muted">{t("Contents")}</span>
              <span class="mono tnum">
                {[
                  dirCount > 0 ? (zh ? `${dirCount} 个文件夹` : `${dirCount} folders`) : "",
                  fileCount > 0 ? (zh ? `${fileCount} 个文件` : `${fileCount} files`) : "",
                ]
                  .filter(Boolean)
                  .join(" · ")}
              </span>
            </div>
            <div class="vfs-meta-row">
              <span class="muted">{t("Total size")}</span>
              <span class="mono tnum">{formatBytesCompact(totalBytes)}</span>
            </div>
          </div>
          <div class="vfs-insp-actions-stack">
            <button
              type="button"
              class="btn-ghost btn-sm"
              onClick={() => onMoveEntries(selectedEntries)}
            >
              <Icon n="folderInput" s={13} />
              <span>{t("Move to…")}</span>
            </button>
            {fileCount > 0 && (
              <button
                type="button"
                class="btn-ghost btn-sm"
                onClick={() => {
                  const files = selectedEntries.filter((e) => e.entry_type === "file");
                  void Promise.all(files.map((f) => handleDownload(f)));
                }}
              >
                <Icon n="download" s={13} />
                <span>{zh ? `下载 ${fileCount} 个文件` : `Download ${fileCount} files`}</span>
              </button>
            )}
            <button
              type="button"
              class="btn-danger-muted btn-sm"
              onClick={() => onDeleteEntries(selectedEntries)}
            >
              <Icon n="trash" s={13} />
              <span>{t("Delete")}</span>
            </button>
          </div>
        </div>
      </aside>
    );
  }

  // Single folder inspector
  if (isSingleDir && singleEntry) {
    const stats = folderStatsByPath.get(singleEntry.path) || {
      directCount: 0,
      totalFiles: 0,
      totalDirs: 0,
      totalBytes: 0,
    };
    return (
      <aside class={`vfs-inspector ${expanded ? "is-expanded" : ""}`} style={paneStyle}>
        {!expanded && (
          <div
            class="vfs-resizer"
            role="separator"
            aria-orientation="vertical"
            aria-label={t("Resize preview panel")}
            onPointerDown={onStartResize}
          />
        )}
        <div class="vfs-insp-head">
          <div class="vfs-insp-title-wrap">
            <span class="vfs-type-badge cat-dir" aria-hidden="true">
              <Icon n="folder" s={13} />
            </span>
            <span class="vfs-insp-title truncate">{singleEntry.name}</span>
          </div>
          <button
            type="button"
            class="btn-icon btn-xs"
            title={t("Close")}
            aria-label={t("Close")}
            onClick={onClose}
          >
            <Icon n="x" s={14} />
          </button>
        </div>
        <div class="vfs-insp-summary">
          <div class="vfs-insp-hero-icon cat-dir" aria-hidden="true">
            <Icon n="folderOpen" s={26} />
          </div>
          <div class="vfs-insp-hero-name truncate" title={singleEntry.name}>
            {singleEntry.name}
          </div>
          <button
            type="button"
            class="vfs-insp-path-pill mono xs"
            title={t("Copy path")}
            onClick={() =>
              void copyText(singleEntry.path).then((ok) => {
                if (ok) onToast(t("Copied to clipboard"), "ok");
              })
            }
          >
            <span class="truncate">{singleEntry.path}</span>
            <Icon n="copy" s={11} />
          </button>

          <div class="vfs-meta-grid">
            <div class="vfs-meta-row">
              <span class="muted">{t("Kind")}</span>
              <span>{zh ? "文件夹" : "Folder"}</span>
            </div>
            <div class="vfs-meta-row">
              <span class="muted">{t("Direct items")}</span>
              <span class="mono tnum">{stats.directCount}</span>
            </div>
            <div class="vfs-meta-row">
              <span class="muted">{t("Total files")}</span>
              <span class="mono tnum">{stats.totalFiles}</span>
            </div>
            <div class="vfs-meta-row">
              <span class="muted">{t("Total size")}</span>
              <span class="mono tnum">{formatBytesCompact(stats.totalBytes)}</span>
            </div>
            <div class="vfs-meta-row">
              <span class="muted">{t("Modified")}</span>
              <span class="mono tnum" title={formatAbsTime(singleEntry.updated_at)}>
                {formatVfsTime(singleEntry.updated_at, locale)}
              </span>
            </div>
          </div>

          <div class="vfs-insp-actions-stack">
            <button
              type="button"
              class="btn-primary btn-sm"
              onClick={() => onOpenFolder(singleEntry.path)}
            >
              <Icon n="folderOpen" s={13} />
              <span>{t("Open folder")}</span>
            </button>
            <div class="row gap-2">
              <button
                type="button"
                class="btn-ghost btn-sm"
                style="flex:1"
                onClick={() => onNewFileInFolder(singleEntry.path)}
              >
                <Icon n="filePlus" s={13} />
                <span>{t("New file")}</span>
              </button>
              <button
                type="button"
                class="btn-ghost btn-sm"
                style="flex:1"
                onClick={() => onRename(singleEntry)}
              >
                <Icon n="pencil" s={13} />
                <span>{t("Rename")}</span>
              </button>
            </div>
            <button
              type="button"
              class="btn-ghost btn-sm"
              disabled={snapBusy || !singleEntry.entry_id}
              onClick={() => void changeSnapshot()}
            >
              <Icon n="history" s={13} />
              <span>{zh ? `打目录快照 (${snapshots.length})` : `Snapshot folder (${snapshots.length})`}</span>
            </button>
            {snapError && <p class="xs muted" role="status">{snapError}</p>}
            {snapshots.length > 0 && (
              <div class="vfs-snap-list">
                {snapshots.slice(0, 6).map((s) => (
                  <div key={s.id} class="vfs-snap-row">
                    <div class="truncate" style="min-width:0;flex:1">
                      <div class="xs truncate">{s.label || s.id.slice(0, 12)}</div>
                      <div class="xs muted mono">{formatAbsTime(s.created_at)} · {s.file_count} files</div>
                    </div>
                    <button
                      type="button"
                      class="btn-ghost btn-xs"
                      disabled={snapBusy}
                      onClick={() => void changeSnapshot(s)}
                    >
                      {zh ? "恢复" : "Restore"}
                    </button>
                  </div>
                ))}
              </div>
            )}
            <button
              type="button"
              class="btn-danger-muted btn-sm"
              onClick={() => onDeleteEntries([singleEntry])}
            >
              <Icon n="trash" s={13} />
              <span>{t("Delete")}</span>
            </button>
          </div>
        </div>
      </aside>
    );
  }

  return null;
}
