import { copyText } from "../shared/clipboard.ts";
import { formatAbsTime, formatBytesCompact } from "../shared/format.ts";
import { SafePdfPreview } from "../preview/SafePdfPreview.tsx";
import { applyEditorInput, editorText } from "../documents/documentText.ts";
import { HighlightedCode } from "../preview/highlight.tsx";
import { Icon } from "../ui/Icons.tsx";
import { Markdown } from "../preview/markdown.tsx";
import { ActionMenu, EmptyState, SkeletonLines, Spinner } from "../ui/ui.tsx";
import type { ActionMenuItem } from "../ui/ui.tsx";
import { formatVfsTime } from "./vfsUtils.ts";
import type { VfsPreviewPaneProps } from "./previewTypes.ts";
import type { EntryInspector } from "./useEntryInspector.ts";

export function FilePreview({ props, inspector }: { props: VfsPreviewPaneProps; inspector: EntryInspector }) {
  const {
    expanded, onToggleExpand, onStartResize, onClose, onRename, onDuplicate, onMoveEntries, onDeleteEntries,
    onToast
  } = props;
  const {
    locale, t, zh, ime, loading, loadError, tooLarge, setForceLoadLarge, isBinary, content, setContent,
    fileMeta, media, truncated, imgSize, setImgSize, imgZoomFull, setImgZoomFull, mode, setMode, wrapLines,
    setWrapLines, saving, replacing, snapshots, snapBusy, snapsOpen, setSnapsOpen, replaceInputRef,
    editorRef, singleEntry, info, isDoc, blobUrl, canTextEdit, isDirty, snapError, changeSnapshot,
    handleSave, handleReplaceFile, handleDownload, onEditorKeyDown, openEditor, lineCount, table, paneStyle
  } = inspector;
  // Empty inspector state
  if (!singleEntry || !info) {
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
          <span class="vfs-insp-title">{t("Preview")}</span>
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
        <EmptyState
          compact
          icon="info"
          title={t("No file selected")}
          description={t("Select any file or folder to inspect details, or press Space to quick preview.")}
        />
      </aside>
    );
  }

  // Single file preview & editor
  const meta = isDirty ? singleEntry : fileMeta || singleEntry;
  const showModeTabs =
    !tooLarge &&
    !loadError && !loading &&
    (info.category === "markdown" ||
      info.category === "html" ||
      (!info.isMedia && !isBinary));

  const menuItems: ActionMenuItem[] = [
    {
      label: t("Copy path"),
      icon: "copy",
      onClick: () =>
        void copyText(meta.path).then((ok) => {
          if (ok) onToast(t("Copied to clipboard"), "ok");
        }),
    },
    ...(mode !== "edit" && !isBinary && content
      ? [
          {
            label: t("Copy content"),
            icon: "fileText" as const,
            onClick: () =>
              void copyText(content).then((ok) => {
                if (ok) onToast(t("Copied to clipboard"), "ok");
              }),
          },
        ]
      : []),
    {
      label: t("Replace file…"),
      icon: "upload",
      disabled: replacing || isDirty || !singleEntry.revision_id,
      onClick: () => replaceInputRef.current?.click(),
    },
    { type: "separator" },
    {
      label: t("Rename"),
      icon: "pencil",
      shortcut: "F2",
      disabled: isDirty,
      onClick: () => onRename(singleEntry),
    },
    {
      label: t("Duplicate"),
      icon: "copy",
      shortcut: "⌘D",
      disabled: isDirty,
      onClick: () => onDuplicate(singleEntry),
    },
    {
      label: t("Move to…"),
      icon: "folderInput",
      disabled: isDirty,
      onClick: () => onMoveEntries([singleEntry]),
    },
    { type: "separator" },
    {
      label: t("Delete"),
      icon: "trash",
      danger: true,
      disabled: isDirty,
      onClick: () => onDeleteEntries([singleEntry]),
    },
  ];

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
      <input
        ref={replaceInputRef}
        type="file"
        style="display:none"
        onChange={(e) => {
          const f = e.currentTarget.files?.[0];
          e.currentTarget.value = "";
          if (f) void handleReplaceFile(f);
        }}
      />

      <div class="vfs-insp-head">
        <div class="vfs-insp-title-wrap">
          <span class={`vfs-type-badge cat-${info.category}`} aria-hidden="true">
            <Icon n={info.icon} s={13} />
          </span>
          <span class="vfs-insp-title mono truncate" title={meta.name}>
            {meta.name}
          </span>
          {isDirty && <span class="editor-dirty-dot" title={t("Unsaved")} />}
        </div>

        <div class="row gap-1" style="flex-shrink:0">
          {isDirty && (
            <button
              type="button"
              class="btn-primary btn-xs"
              disabled={saving}
              onClick={() => void handleSave()}
            >
              {saving && <Spinner size={11} />}
              <span>{saving ? t("Saving…") : `${t("Save")} (⌘S)`}</span>
            </button>
          )}
          <button
            type="button"
            class={`btn-icon btn-xs ${snapsOpen ? "is-active-toggle" : ""}`}
            title={zh ? `快照 (${snapshots.length})` : `Snapshots (${snapshots.length})`}
            aria-label={zh ? "快照" : "Snapshots"}
            onClick={() => setSnapsOpen((v) => !v)}
          >
            <Icon n="history" s={13} />
          </button>
          <button
            type="button"
            class="btn-icon btn-xs"
            title={t("Download")}
            aria-label={t("Download")}
            onClick={() => void handleDownload(meta)}
          >
            <Icon n="download" s={13} />
          </button>
          <button
            type="button"
            class="btn-icon btn-xs"
            title={expanded ? t("Restore panel") : t("Expand editor")}
            aria-label={expanded ? t("Restore panel") : t("Expand editor")}
            onClick={onToggleExpand}
          >
            <Icon n={expanded ? "minimize" : "expand"} s={13} />
          </button>
          <ActionMenu items={menuItems} ariaLabel={t("File actions")} align="right" iconSize={13} />
          <button
            type="button"
            class="btn-icon btn-xs"
            title={`${t("Close")} (Esc)`}
            aria-label={t("Close")}
            onClick={onClose}
          >
            <Icon n="x" s={14} />
          </button>
        </div>
      </div>

      {showModeTabs && (
        <div class="vfs-insp-subbar">
          <div class="segmented" role="tablist" aria-label={t("View mode")}>
            <button
              type="button"
              role="tab"
              aria-selected={mode === "preview"}
              class={`seg-btn ${mode === "preview" ? "active" : ""}`}
              onClick={() => setMode("preview")}
            >
              {info.category === "markdown" ? t("Preview") : t("Code")}
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={mode === "edit"}
              disabled={!isDoc && !canTextEdit}
              class={`seg-btn ${mode === "edit" ? "active" : ""}`}
              onClick={openEditor}
            >
              {t("Edit")}
            </button>
            {info.category === "html" && (
              <button
                type="button"
                role="tab"
                aria-selected={mode === "web"}
                class={`seg-btn ${mode === "web" ? "active" : ""}`}
                onClick={() => setMode("web")}
              >
                {t("Web preview")}
              </button>
            )}
          </div>
          <div class="row gap-1">
            {mode !== "web" && info.category !== "markdown" && (
              <button
                type="button"
                class={`btn-icon btn-xs ${wrapLines ? "is-active-toggle" : ""}`}
                title={t("Toggle line wrap")}
                aria-label={t("Toggle line wrap")}
                aria-pressed={wrapLines}
                onClick={() => setWrapLines((v) => !v)}
              >
                <Icon n="wrap" s={13} />
              </button>
            )}
            <span class="xs muted mono tnum">
              {formatBytesCompact(meta.byte_len)}
              {meta.content_hash ? ` · ${meta.content_hash.slice(0, 8)}` : ""}
            </span>
          </div>
        </div>
      )}

      {snapsOpen && (
        <div class="vfs-snap-drawer">
          <div class="row" style="justify-content:space-between;align-items:center;margin-bottom:6px">
            <span class="xs muted">{zh ? `手动快照 (${snapshots.length})` : `Manual Snapshots (${snapshots.length})`}</span>
            <button
              type="button"
              class="btn-primary btn-xs"
              disabled={snapBusy}
              onClick={() => void changeSnapshot()}
            >
              <Icon n="plus" s={11} />
              <span>{zh ? "打快照" : "Save Snapshot"}</span>
            </button>
          </div>
          {snapshots.length === 0 ? (
            <div class="xs muted">{zh ? "暂无快照，点击右上角创建不可变快照。" : "No snapshots yet."}</div>
          ) : (
            <div class="vfs-snap-list">
              {snapshots.slice(0, 8).map((s) => (
                <div key={s.id} class="vfs-snap-row">
                  <div class="truncate" style="min-width:0;flex:1">
                    <div class="xs truncate">{s.label || s.id.slice(0, 12)}</div>
                    <div class="xs muted mono">{formatAbsTime(s.created_at)}</div>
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
        </div>
      )}

      <div class="vfs-insp-body">
        {snapError && <p class="xs muted" role="status">{snapError}</p>}
        {truncated && <div class="row gap-2" style="padding:8px">
          <span class="xs muted">{zh ? "仅显示文件前缀" : "Showing a file prefix"}</span>
          {!isDoc && meta.byte_len <= 8 * 1024 * 1024 && <button class="btn-ghost btn-xs" onClick={() => setForceLoadLarge(true)}>{t("Load anyway")}</button>}
        </div>}
        {loading ? (
          <div style="padding:16px">
            <SkeletonLines rows={6} />
          </div>
        ) : loadError ? (
          <EmptyState
            compact
            icon="alert"
            title={t("Failed to load file")}
            description={loadError}
          />
        ) : tooLarge ? (
          <EmptyState
            compact
            icon="fileText"
            title={t("Large file preview paused")}
            description={
              zh
                ? `当前文件大小 ${formatBytesCompact(meta.byte_len)}，直接打开可能影响流畅度。`
                : `This file is ${formatBytesCompact(meta.byte_len)}. Download it or load anyway.`
            }
            actions={
              <div class="row gap-2">
                <button
                  type="button"
                  class="btn-primary btn-xs"
                  onClick={() => void handleDownload(meta)}
                >
                  <Icon n="download" s={12} />
                  <span>{t("Download")}</span>
                </button>
                <button
                  type="button"
                  class="btn-ghost btn-xs"
                  onClick={() => setForceLoadLarge(true)}
                >
                  <span>{t("Load anyway")}</span>
                </button>
              </div>
            }
          />
        ) : info.isImage && mode !== "edit" && blobUrl ? (
          <div class="vfs-media-stage">
            <div class={`vfs-img-frame ${imgZoomFull ? "is-zoom-full" : ""}`}>
              <img
                src={blobUrl}
                alt={meta.name}
                class="media-img"
                onClick={() => setImgZoomFull((v) => !v)}
                onLoad={(e) => {
                  const el = e.currentTarget;
                  if (el.naturalWidth && el.naturalHeight) {
                    setImgSize({ w: el.naturalWidth, h: el.naturalHeight });
                  }
                }}
              />
            </div>
            <div class="vfs-media-meta xs muted mono tnum">
              <span>{zh ? info.labelZh : info.labelEn}</span>
              {imgSize && (
                <span>
                  {imgSize.w} × {imgSize.h}
                </span>
              )}
              <span>{formatBytesCompact(meta.byte_len)}</span>
              <button
                type="button"
                class="btn-ghost btn-xs"
                onClick={() => setImgZoomFull((v) => !v)}
              >
                {imgZoomFull ? t("Fit") : "100%"}
              </button>
            </div>
          </div>
        ) : info.category === "video" && blobUrl ? (
          <div class="vfs-media-stage">
            <video class="vfs-video" controls src={blobUrl} />
            <div class="vfs-media-meta xs muted mono tnum">
              <span>{zh ? info.labelZh : info.labelEn}</span>
              <span>{formatBytesCompact(meta.byte_len)}</span>
            </div>
          </div>
        ) : info.category === "audio" && blobUrl ? (
          <div class="vfs-insp-summary">
            <div class="vfs-insp-hero-icon cat-audio" aria-hidden="true">
              <Icon n="music" s={26} />
            </div>
            <div class="vfs-insp-hero-name truncate">{meta.name}</div>
            <audio class="vfs-audio" controls src={blobUrl} />
            <div class="xs muted mono tnum">{formatBytesCompact(meta.byte_len)}</div>
          </div>
        ) : info.category === "pdf" && blobUrl ? (
          <div class="vfs-pdf-stage">
            <SafePdfPreview url={blobUrl} mimeType={media!.mimeType} title={meta.name} className="vfs-pdf-frame" />
          </div>
        ) : isBinary ? (
          <div class="vfs-insp-summary">
            <div class={`vfs-insp-hero-icon cat-${info.category}`} aria-hidden="true">
              <Icon n={info.icon} s={26} />
            </div>
            <div class="vfs-insp-hero-name truncate">{meta.name}</div>
            <div class="vfs-meta-grid">
              <div class="vfs-meta-row">
                <span class="muted">{t("Kind")}</span>
                <span>{zh ? info.labelZh : info.labelEn}</span>
              </div>
              <div class="vfs-meta-row">
                <span class="muted">MIME</span>
                <span class="mono xs truncate">{meta.mime_type}</span>
              </div>
              <div class="vfs-meta-row">
                <span class="muted">{t("Size")}</span>
                <span class="mono tnum">{formatBytesCompact(meta.byte_len)}</span>
              </div>
              {meta.content_hash && (
                <div class="vfs-meta-row">
                  <span class="muted">BLAKE3</span>
                  <span class="mono xs">{meta.content_hash.slice(0, 12)}</span>
                </div>
              )}
              <div class="vfs-meta-row">
                <span class="muted">{t("Modified")}</span>
                <span class="mono tnum" title={formatAbsTime(meta.updated_at)}>
                  {formatVfsTime(meta.updated_at, locale)}
                </span>
              </div>
            </div>
            <div class="vfs-insp-actions-stack">
              <button
                type="button"
                class="btn-primary btn-sm"
                onClick={() => void handleDownload(meta)}
              >
                <Icon n="download" s={13} />
                <span>{t("Download")}</span>
              </button>
              <button
                type="button"
                class="btn-ghost btn-sm"
                disabled={replacing || isDirty || !singleEntry.revision_id}
                onClick={() => replaceInputRef.current?.click()}
              >
                {replacing ? <Spinner size={12} /> : <Icon n="upload" s={13} />}
                <span>{t("Replace file…")}</span>
              </button>
            </div>
          </div>
        ) : mode === "web" && info.category === "html" ? (
          <iframe
            class="vfs-html-frame"
            sandbox=""
            srcDoc={content}
            title={meta.name}
          />
        ) : mode === "edit" && canTextEdit ? (
          <textarea
            ref={editorRef}
            class={`wb-code-textarea mono vfs-editor ${wrapLines ? "" : "is-nowrap"}`}
            spellcheck={false}
            value={editorText(content)}
            onCompositionStart={ime.onCompositionStart}
            onCompositionEnd={ime.onCompositionEnd}
            onInput={(e) => setContent(applyEditorInput(content, e.currentTarget.value))}
            onKeyDown={onEditorKeyDown}
          />
        ) : info.category === "markdown" ? (
          <div class="vfs-md-preview">
            {content.trim() ? (
              <Markdown text={content} />
            ) : (
              <EmptyState
                compact
                icon="bookOpen"
                title={t("Empty file")}
                actions={
                  <button
                    type="button"
                    class="btn-primary btn-xs"
                    onClick={openEditor}
                  >
                    <Icon n="pencil" s={12} />
                    <span>{t("Start editing")}</span>
                  </button>
                }
              />
            )}
          </div>
        ) : table ? (
          <div class="vfs-md-preview">
            <div class="md-table-wrap"><table>
              <thead><tr>{table.headers.map((h, i) => <th key={i}>{h}</th>)}</tr></thead>
              <tbody>{table.rows.map((row, i) => <tr key={i}>{table.headers.map((_, j) => <td key={j}>{row[j] ?? ""}</td>)}</tr>)}</tbody>
            </table></div>
            {table.truncated && <p class="xs muted">{zh ? "表格预览已截取，源码保留全部行和列。" : "Table preview shortened. Open the source to see every row and column."}</p>}
          </div>
        ) : (
          <div class="vfs-code-preview">
            {content ? (
              <pre class={`vfs-code-pre mono ${wrapLines ? "is-wrap" : ""}`}>
                <code>
                  {content.length <= 64 * 1024 ? <HighlightedCode code={content} lang={info.lang} /> : content}
                </code>
              </pre>
            ) : (
              <EmptyState
                compact
                icon="fileText"
                title={t("Empty file")}
                actions={
                  <button
                    type="button"
                    class="btn-primary btn-xs"
                    onClick={() => setMode("edit")}
                  >
                    <Icon n="pencil" s={12} />
                    <span>{t("Start editing")}</span>
                  </button>
                }
              />
            )}
          </div>
        )}
      </div>

      <div class="vfs-insp-foot xs muted">
        <button
          type="button"
          class="vfs-foot-path mono truncate"
          title={`${meta.path} (${t("Copy path")})`}
          onClick={() =>
            void copyText(meta.path).then((ok) => {
              if (ok) onToast(t("Copied to clipboard"), "ok");
            })
          }
        >
          {meta.path}
        </button>
        <span class="mono tnum" style="flex-shrink:0">
          {!isBinary && !info.isMedia
            ? `${lineCount} ${zh ? "行" : "ln"} · ${isDirty ? t("Unsaved") : t("Saved")}`
            : formatVfsTime(meta.updated_at, locale)}
        </span>
      </div>
    </aside>
  );
}
