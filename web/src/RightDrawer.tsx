import type { ComponentChildren } from "preact";
import { useEffect, useRef, useState } from "preact/hooks";
import { apiFetch, downloadAuthPath, entryRawPath, errorMessage, formatBytesCompact } from "./api.ts";
import { ArtifactPreview } from "./ArtifactPreview.tsx";
import { formatRelTimeLoc, useI18n } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import { Markdown } from "./markdown.tsx";
import type { BranchInfo, ComposerNodeRef, VfsEntryInfo, VfsReadResp } from "./types.ts";
import { ContextMenu, EmptyState, SkeletonLines, shouldAllowNativeContextMenu } from "./ui.tsx";
import type { ContextMenuItem, ContextMenuState } from "./ui.tsx";
import { useDirectoryEntries } from "./useDirectoryEntries.ts";
import { classifyVfsEntry } from "./vfsUtils.ts";

export const RIGHT_DRAWER_DEFAULT_WIDTH = 420;
export const RIGHT_DRAWER_MIN_WIDTH = 320;
export const RIGHT_DRAWER_MAX_WIDTH = 680;

export function clampRightDrawerWidth(w: number): number {
  return Math.max(RIGHT_DRAWER_MIN_WIDTH, Math.min(RIGHT_DRAWER_MAX_WIDTH, Math.round(w)));
}

export interface RightDrawerProps {
  mode: "canvas_companion" | "chat_companion";
  width: number;
  theme: "light" | "dark";
  activeBranch: BranchInfo | null;
  directoryPath: string;
  onChangeWidth: (w: number) => void;
  onClose: () => void;
  onOpenCanvas: () => void;
  onOpenChat: () => void;
  onCreateBranch: () => void;
  onReferenceNode?: (node: ComposerNodeRef) => void;
  onOpenDoc: (entryId: string) => void;
  onOpenVfsPath: (path: string) => void;
  onLocateNode?: (entryId: string) => void;
  onDeleteNode?: (entry: VfsEntryInfo) => void;
  chatContent?: ComponentChildren;
}

function DrawerEntryPreview({ entry, theme, onOpenVfsPath }: {
  entry: VfsEntryInfo;
  theme: "light" | "dark";
  onOpenVfsPath: (path: string) => void;
}) {
  const { locale, t } = useI18n();
  const info = classifyVfsEntry(entry);
  const [textPreview, setTextPreview] = useState<VfsReadResp | null>(null);
  const [extension, setExtension] = useState<{ title: string; props: unknown } | null>(null);
  const [error, setError] = useState("");
  const directory = entry.entry_type === "dir";
  const listing = useDirectoryEntries(directory ? entry.path : null);
  const multiHead = entry.heads.length > 1;
  useEffect(() => {
    const ctrl = new AbortController();
    setError("");
    const path = encodeURIComponent(entry.path);
    const read = async () => {
      if (entry.entry_type === "ext" && entry.entry_id && entry.revision_id) {
        const node = await apiFetch<{ title: string; props: unknown }>(
          `/entries/${encodeURIComponent(entry.entry_id)}/ext?rev=${encodeURIComponent(entry.revision_id)}`, { signal: ctrl.signal }
        );
        if (!ctrl.signal.aborted) setExtension(node);
      } else if (entry.entry_type === "file" && info.isTextPreferred && !multiHead) {
        const result = await apiFetch<VfsReadResp>(`/vfs/file?path=${path}&max_bytes=65536`, { signal: ctrl.signal });
        if (ctrl.signal.aborted) return;
        if (result.entry.entry_id !== entry.entry_id || result.entry.revision_id !== entry.revision_id) {
          setError(locale === "zh" ? "文件已变更。请在文件中查看当前版本。" : "The file changed. Open it in Files to see its current revision.");
        } else setTextPreview(result);
      }
    };
    void read().catch((e) => { if (!ctrl.signal.aborted) setError(errorMessage(e)); });
    return () => ctrl.abort();
  }, [entry.entry_type, entry.entry_id, entry.path, entry.revision_id, info.isTextPreferred, multiHead, locale]);

  if (error || listing.error) return <div class="err-inline small" role="status">{error || listing.error}</div>;
  if (multiHead) {
    const count = `${entry.heads.length}${entry.heads_truncated ? "+" : ""}`;
    return <p class="muted small">{locale === "zh" ? `有 ${count} 个版本头。打开文件可查看冲突。` : `This file has ${count} revision heads. Open it to review the conflict.`}</p>;
  }
  if (directory) {
    if (listing.loading) return <SkeletonLines rows={3} compact />;
    const children = listing.entries;
    const metaEntry = entry.meta_json?.entry_file;
    const entryFile = typeof metaEntry === "string" && metaEntry ||
      children.find((child) => child.entry_type === "file" && child.name.toLowerCase() === "index.html")?.name ||
      children.find((child) => child.entry_type === "file" && child.name === "deck.json")?.name;
    const kind = entryFile && /\.svg$/i.test(entryFile) ? "svg"
      : entryFile && /(?:^|\/)deck\.json$/i.test(entryFile) ? "slides"
      : entryFile && /\.(md|markdown)$/i.test(entryFile) ? "markdown" : "html";
    return <>
      {entryFile && <div class="drawer-artifact-frame"><ArtifactPreview vfsDir={entry.path} artifactType={kind} entryFile={entryFile} revKey={listing.cursor} theme={theme} /></div>}
      <div class="drawer-note-body">
        {!children.length && <p class="muted small">{locale === "zh" ? "空目录" : "Empty folder"}</p>}
        {children.slice(0, 50).map((child) => (
          <button type="button" class="drawer-node-main" key={child.entry_id || child.path} onClick={() => onOpenVfsPath(child.path)}>
            <Icon n={classifyVfsEntry(child).icon} s={14} /><span class="truncate">{child.name}</span>
          </button>
        ))}
        {children.length > 50 && <button type="button" class="btn-ghost btn-xs" onClick={() => onOpenVfsPath(entry.path)}>{t("Open in Files")} ({children.length})</button>}
      </div>
    </>;
  }
  if (entry.entry_type === "ext") {
    return extension ? <div class="drawer-note-body"><strong>{extension.title}</strong><pre class="code-box">{JSON.stringify(extension.props, null, 2)}</pre></div> : <SkeletonLines rows={3} compact />;
  }
  const download = entry.entry_id && entry.revision_id ? entryRawPath(entry.entry_id, entry.revision_id) : null;
  if (info.isTextPreferred && !textPreview) return <SkeletonLines rows={3} compact />;
  return <div class="drawer-note-body">
    {typeof textPreview?.content === "string" ? <>
      {info.category === "markdown" ? <Markdown text={textPreview.content} /> : <pre class="code-box">{textPreview.content}</pre>}
      {textPreview.truncated && <p class="muted xs">{locale === "zh" ? "仅显示文件开头" : "Showing the beginning of this file"}</p>}
    </> : <p class="muted small">{locale === "zh" ? info.labelZh : info.labelEn} · {formatBytesCompact(entry.byte_len)}</p>}
    {download && <button type="button" class="btn-ghost btn-xs" onClick={() => {
      void downloadAuthPath(download, entry.name)
        .catch((e) => setError(errorMessage(e)));
    }}><Icon n="download" s={12} />{t("Download")}</button>}
  </div>;
}

function WorkspaceCompanion({ directoryPath, theme, activeBranch, onOpenDoc, onOpenVfsPath,
  onReferenceNode, onLocateNode, onDeleteNode, onOpenCanvas, onClose }: RightDrawerProps) {
  const { locale, t } = useI18n();
  const { entries, loading, error } = useDirectoryEntries(directoryPath);
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const [limit, setLimit] = useState(100);
  const [menu, setMenu] = useState<ContextMenuState | null>(null);
  useEffect(() => setMenu(null), [entries]);
  const identity = (entry: VfsEntryInfo) => entry.entry_id || entry.path;
  const selected = selectedId ? entries.find((entry) => identity(entry) === selectedId) : null;
  const openEntry = (entry: VfsEntryInfo) => {
    if (entry.entry_type === "file" && entry.entry_id && classifyVfsEntry(entry).category === "markdown") onOpenDoc(entry.entry_id);
    else onOpenVfsPath(entry.path);
  };
  const reference = (entry: VfsEntryInfo) => {
    if (entry.entry_id) onReferenceNode?.({ id: entry.entry_id, title: entry.name, kind: entry.entry_type });
  };
  const menuFor = (entry: VfsEntryInfo): ContextMenuItem[] => {
    const id = entry.entry_id;
    const items: ContextMenuItem[] = [
      { key: "preview", label: t("Preview"), icon: "eye", onSelect: () => setSelectedId(identity(entry)) },
      { key: "files", label: t("Open in Files"), icon: "folderOpen", onSelect: () => onOpenVfsPath(entry.path) },
    ];
    if (id && activeBranch && onReferenceNode) items.push({ key: "ref", label: t("Reference in chat"), icon: "atSign", onSelect: () => reference(entry) });
    if (id && onLocateNode) items.push({ key: "locate", label: t("Locate on Canvas"), icon: "crosshair", onSelect: () => onLocateNode(id) });
    if (id && onDeleteNode) items.push({ key: "delete", label: t("Delete"), icon: "trash", danger: true, onSelect: () => onDeleteNode(entry) });
    return items;
  };
  return <div class="right-drawer-inner">
    <div class="right-drawer-head">
      <div class="row gap-1 truncate" style="flex:1;min-width:0">
        {selected && <button type="button" class="btn-icon btn-xs" aria-label={t("Back to list")} onClick={() => setSelectedId(null)}><Icon n="chevron" s={14} cls="icon-flip-left" /></button>}
        <Icon n={selected ? classifyVfsEntry(selected).icon : "folderOpen"} s={14} />
        <span class="right-drawer-title truncate" title={selected?.path || directoryPath}>{selected?.name || directoryPath}</span>
      </div>
      {selected?.entry_type === "file" && classifyVfsEntry(selected).category === "markdown" && <button type="button" class="btn-primary btn-xs" onClick={() => openEntry(selected)}>{t("Edit")}</button>}
      <button type="button" class="btn-icon btn-xs" title={t("Open in Files")} aria-label={t("Open in Files")} onClick={() => onOpenVfsPath(selected?.path || directoryPath)}><Icon n="folderOpen" s={14} /></button>
      {!selected && <button type="button" class="btn-icon btn-xs" title={t("Open Canvas")} aria-label={t("Open Canvas")} onClick={onOpenCanvas}><Icon n="network" s={14} /></button>}
      <button type="button" class="btn-icon btn-xs" aria-label={t("Close")} onClick={onClose}><Icon n="x" s={14} /></button>
    </div>
    {selected ? <div class="right-drawer-preview no-scrollbar">
      <DrawerEntryPreview key={JSON.stringify([selected.entry_id, selected.path, selected.heads])} entry={selected} theme={theme} onOpenVfsPath={onOpenVfsPath} />
    </div> : <div class="right-drawer-list no-scrollbar">
      {error && <div class="err-inline small" role="status">{error}</div>}
      {loading && !entries.length && <SkeletonLines rows={4} compact />}
      {!loading && !error && !entries.length && <EmptyState compact icon="folder" title={locale === "zh" ? "空目录" : "Empty folder"} />}
      {entries.slice(0, limit).map((entry) => <div key={entry.entry_id || entry.path} class="drawer-node-row" onContextMenu={(e) => {
        if (shouldAllowNativeContextMenu(e)) return;
        e.preventDefault();
        setMenu({ x: e.clientX, y: e.clientY, ariaLabel: entry.name, items: menuFor(entry) });
      }}>
        <button type="button" class="drawer-node-main" onClick={() => setSelectedId(identity(entry))}>
          <span class="drawer-node-ic"><Icon n={classifyVfsEntry(entry).icon} s={14} /></span>
          <span class="drawer-node-meta"><span class="drawer-node-title truncate">{entry.name}</span><span class="drawer-node-sub">{formatRelTimeLoc(entry.updated_at, locale)}</span></span>
        </button>
        {onReferenceNode && activeBranch && entry.entry_id && <button type="button" class="btn-icon btn-xs drawer-node-ref" title={t("Reference in chat")} aria-label={t("Reference in chat")} onClick={() => reference(entry)}><Icon n="atSign" s={13} /></button>}
        <button type="button" class="btn-icon btn-xs" aria-label={t("More actions")} aria-haspopup="menu" onClick={(e) => {
          const rect = e.currentTarget.getBoundingClientRect();
          setMenu({ x: rect.left, y: rect.bottom, ariaLabel: entry.name, items: menuFor(entry) });
        }}><Icon n="more" s={14} /></button>
      </div>)}
      {entries.length > limit && <button type="button" class="btn-ghost btn-sm" onClick={() => setLimit((count) => count + 100)}>{locale === "zh" ? "显示更多" : "Show more"}</button>}
    </div>}
    <ContextMenu menu={menu} onClose={() => setMenu(null)} />
  </div>;
}

export function RightDrawer(props: RightDrawerProps) {
  const { mode, activeBranch, width, chatContent, onChangeWidth, onClose, onOpenChat, onCreateBranch } = props;
  const { t } = useI18n();
  const [resizing, setResizing] = useState(false);
  const dragRef = useRef<{ pointerId: number; startX: number; startWidth: number } | null>(null);

  useEffect(() => {
    if (!resizing) return;
    document.body.classList.add("is-col-resizing");
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape" && dragRef.current) {
        const restore = dragRef.current.startWidth;
        dragRef.current = null;
        setResizing(false);
        onChangeWidth(restore);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => {
      document.body.classList.remove("is-col-resizing");
      window.removeEventListener("keydown", onKeyDown);
    };
  }, [resizing, onChangeWidth]);

  const onResizeStart = (e: PointerEvent) => {
    if (e.button !== 0) return;
    e.preventDefault();
    (e.currentTarget as HTMLElement).setPointerCapture?.(e.pointerId);
    dragRef.current = { pointerId: e.pointerId, startX: e.clientX, startWidth: width };
    setResizing(true);
  };

  const onResizeMove = (e: PointerEvent) => {
    const drag = dragRef.current;
    if (!drag || drag.pointerId !== e.pointerId) return;
    onChangeWidth(clampRightDrawerWidth(drag.startWidth - (e.clientX - drag.startX)));
  };

  const onResizeEnd = (e: PointerEvent) => {
    const drag = dragRef.current;
    if (!drag || drag.pointerId !== e.pointerId) return;
    dragRef.current = null;
    setResizing(false);
    const el = e.currentTarget as HTMLElement;
    if (el.hasPointerCapture?.(e.pointerId)) el.releasePointerCapture(e.pointerId);
  };

  const onResizeKeyDown = (e: KeyboardEvent) => {
    if (e.key === "ArrowLeft") {
      e.preventDefault();
      onChangeWidth(clampRightDrawerWidth(width + 20));
    } else if (e.key === "ArrowRight") {
      e.preventDefault();
      onChangeWidth(clampRightDrawerWidth(width - 20));
    } else if (e.key === "Home" || e.key === "Enter") {
      e.preventDefault();
      onChangeWidth(RIGHT_DRAWER_DEFAULT_WIDTH);
    }
  };

  return (
    <aside
      class={`right-drawer ${resizing ? "is-resizing" : ""}`}
      style={`--drawer-w:${width}px`}
      aria-label={mode === "chat_companion" ? t("Chat Companion") : t("Workspace Files")}
    >
      <div
        class={`right-drawer-resizer desktop-only ${resizing ? "is-active" : ""}`}
        role="separator"
        aria-orientation="vertical"
        aria-label={t("Resize panel")}
        aria-valuemin={RIGHT_DRAWER_MIN_WIDTH}
        aria-valuemax={RIGHT_DRAWER_MAX_WIDTH}
        aria-valuenow={width}
        tabIndex={0}
        onPointerDown={onResizeStart}
        onPointerMove={onResizeMove}
        onPointerUp={onResizeEnd}
        onPointerCancel={onResizeEnd}
        onDblClick={() => onChangeWidth(RIGHT_DRAWER_DEFAULT_WIDTH)}
        onKeyDown={onResizeKeyDown}
      />

      {mode === "chat_companion" ? (
        <div class="right-drawer-inner">
          <div class="right-drawer-head">
            <div class="row gap-1 truncate" style="min-width:0">
              <Icon n="chat" s={14} />
              <span class="right-drawer-title truncate">
                {activeBranch ? activeBranch.title || t("Untitled branch") : t("Chat Companion")}
              </span>
            </div>
            <div class="row gap-1">
              {activeBranch && (
                <button
                  type="button"
                  class="btn-icon btn-xs"
                  title={t("Chat")}
                  aria-label={t("Chat")}
                  onClick={onOpenChat}
                >
                  <Icon n="expand" s={13} />
                </button>
              )}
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
          </div>
          {activeBranch ? (
            <div class="right-drawer-chat">{chatContent}</div>
          ) : (
            <EmptyState
              compact
              icon="chat"
              title={t("Chat Companion")}
              description={t("Start a chat to collaborate alongside your workspace.")}
              actions={
                <button type="button" class="btn-primary btn-sm" onClick={onCreateBranch}>
                  <Icon n="plus" s={13} />
                  <span>{t("New Chat")}</span>
                </button>
              }
            />
          )}
        </div>
      ) : (
        <WorkspaceCompanion key={props.directoryPath} {...props} />
      )}
    </aside>
  );
}
