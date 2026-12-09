import type { TargetedKeyboardEvent } from "preact";
import { useCallback, useEffect, useMemo, useRef, useState } from "preact/hooks";
import { apiFetch, errorMessage, formatAbsTime, makeIdempotencyKey } from "./api.ts";
import { ArtifactPreview } from "./ArtifactPreview.tsx";
import { useI18n } from "./i18n.ts";
import type { Locale } from "./i18n.ts";
import { Icon } from "./Icons.tsx";
import type {
  BlockCommentAnchor,
  BlockCommentView,
  BlockDetailResp,
  BlockView,
  BranchInfo,
  VfsReadResp,
  VfsSnapshotDetailResp,
  VfsSnapshotView,
} from "./types.ts";
import { ModalDialog, useImeGuard } from "./ui.tsx";

export interface ArtifactWorkbenchProps {
  nodeId: string | null;
  activeBranch: BranchInfo | null;
  hasModels: boolean;
  runNode: string;
  theme: "light" | "dark";
  refreshNonce: number;
  onSelectBranch: (bid: string) => void;
  onCreateBranch: (opts?: { title?: string; select?: boolean }) => Promise<BranchInfo | null>;
  onOpenModels: () => void;
  onRefreshGraph: () => void;
  onForked?: (forked: BlockView) => void;
  onToast: (text: string, tone?: "default" | "ok" | "danger") => void;
  onClose: () => void;
}

type ViewMode = "preview" | "split" | "code";
type ViewportPreset = "desktop" | "tablet" | "mobile";

function formatAnchorLabel(anchor: BlockCommentAnchor | undefined, locale: Locale): string {
  const zh = locale === "zh";
  if (!anchor || typeof anchor !== "object") return zh ? "全局批注" : "General";
  if (typeof anchor.slide === "number") return zh ? `第 ${anchor.slide} 页` : `Slide ${anchor.slide}`;
  if (typeof anchor.line === "number") return zh ? `段落 ${anchor.line}` : `Section ${anchor.line}`;
  if (anchor.quote) {
    const q = anchor.quote.slice(0, 36);
    return `"${q}${anchor.quote.length > 36 ? "…" : ""}"`;
  }
  if (anchor.selector) return anchor.selector;
  if (typeof anchor.xPct === "number" && typeof anchor.yPct === "number") {
    return zh ? "选中区域" : "Pinned spot";
  }
  return zh ? "全局批注" : "General";
}

export function ArtifactWorkbench({
  nodeId,
  activeBranch,
  hasModels,
  runNode,
  theme,
  refreshNonce,
  onSelectBranch,
  onCreateBranch,
  onOpenModels,
  onRefreshGraph,
  onForked,
  onToast,
  onClose,
}: ArtifactWorkbenchProps) {
  const { locale, t } = useI18n();
  const ime = useImeGuard();

  const [detail, setDetail] = useState<BlockDetailResp | null>(null);
  const [titleDraft, setTitleDraft] = useState("");
  const [filesMap, setFilesMap] = useState<Record<string, string>>({});
  const [origFilesMap, setOrigFilesMap] = useState<Record<string, string>>({});
  const [activeFile, setActiveFile] = useState<string>("");
  const [loading, setLoading] = useState(false);
  const [savingCode, setSavingCode] = useState(false);

  const [viewMode, setViewMode] = useState<ViewMode>("preview");
  const [viewport, setViewport] = useState<ViewportPreset>("desktop");
  const [pinMode, setPinMode] = useState(false);
  const [commentsOpen, setCommentsOpen] = useState(true);
  const [commentTab, setCommentTab] = useState<"open" | "resolved">("open");
  const [activeCommentId, setActiveCommentId] = useState<string | null>(null);

  // Pending comment composer
  const [pendingAnchor, setPendingAnchor] = useState<BlockCommentAnchor | null>(null);
  const [commentBody, setCommentBody] = useState("");
  const [submittingComment, setSubmittingComment] = useState(false);
  const commentInputRef = useRef<HTMLTextAreaElement>(null);

  // Historical snapshot preview
  const [selectedSnapId, setSelectedSnapId] = useState<string>("live");
  const [snapDetail, setSnapDetail] = useState<VfsSnapshotDetailResp | null>(null);
  const [snapLoading, setSnapLoading] = useState(false);

  // New file inline input
  const [addingFile, setAddingFile] = useState(false);
  const [newFilePath, setNewFilePath] = useState("");

  // Agent dispatch
  const [agentExtra, setAgentExtra] = useState("");
  const [sendingAgent, setSendingAgent] = useState(false);
  const [forking, setForking] = useState(false);
  const [snapshotting, setSnapshotting] = useState(false);
  const [replyingId, setReplyingId] = useState<string | null>(null);
  const [replyDraft, setReplyDraft] = useState("");
  const [savingReply, setSavingReply] = useState(false);

  const node = detail?.block ?? null;
  const vfsDir =
    node?.vfs_path ||
    (typeof node?.props?.vfs_dir === "string" && node.props.vfs_dir) ||
    (nodeId ? `/artifacts/${nodeId}` : "");
  const artifactType = (typeof node?.props?.artifact_type === "string" && node.props.artifact_type) || "html";
  const entryFile = (typeof node?.props?.entry === "string" && node.props.entry) || "index.html";

  const loadAll = useCallback(
    async (signal?: AbortSignal) => {
      if (!nodeId) return;
      setLoading(true);
      try {
        const res = await apiFetch<BlockDetailResp>(`/blocks/${encodeURIComponent(nodeId)}`, {
          signal,
        });
        if (signal?.aborted) return;
        setDetail(res);
        setTitleDraft(res.block.title || "");
        const dir =
          res.block.vfs_path ||
          (typeof res.block.props?.vfs_dir === "string" && res.block.props.vfs_dir) ||
          `/artifacts/${res.block.id}`;
        const prefix = `${dir.replace(/\/+$/, "")}/`;
        const fileEntries = (res.files || []).filter((f) => f.entry_type === "file");
        const nextFiles: Record<string, string> = {};
        await Promise.all(
          fileEntries.map(async (f) => {
            try {
              const r = await apiFetch<VfsReadResp>(`/vfs/file?path=${encodeURIComponent(f.path)}`, {
                signal,
              });
              const rel = f.path.startsWith(prefix) ? f.path.slice(prefix.length) : f.name;
              if (!r.is_binary && typeof r.content === "string") {
                nextFiles[rel] = r.content;
              }
            } catch {}
          })
        );
        if (signal?.aborted) return;
        setFilesMap(nextFiles);
        setOrigFilesMap(nextFiles);
        const keys = Object.keys(nextFiles).sort();
        const ent = typeof res.block.props?.entry === "string" ? res.block.props.entry : "index.html";
        setActiveFile((cur) => (cur && cur in nextFiles ? cur : ent in nextFiles ? ent : keys[0] || ""));
      } catch (e) {
        if (!signal?.aborted) onToast(errorMessage(e), "danger");
      } finally {
        if (!signal?.aborted) setLoading(false);
      }
    },
    [nodeId, onToast]
  );

  useEffect(() => {
    if (!nodeId) {
      setDetail(null);
      setFilesMap({});
      setOrigFilesMap({});
      setSelectedSnapId("live");
      setSnapDetail(null);
      setPendingAnchor(null);
      setPinMode(false);
      return;
    }
    const ctrl = new AbortController();
    void loadAll(ctrl.signal);
    return () => ctrl.abort();
  }, [nodeId, refreshNonce, loadAll]);

  // Fetch VFS snapshot contents when switching version dropdown
  useEffect(() => {
    if (!nodeId || selectedSnapId === "live") {
      setSnapDetail(null);
      return;
    }
    const ctrl = new AbortController();
    setSnapLoading(true);
    apiFetch<VfsSnapshotDetailResp>(
      `/vfs/snapshots/${encodeURIComponent(selectedSnapId)}`,
      { signal: ctrl.signal }
    )
      .then((res) => {
        if (!ctrl.signal.aborted) {
          setSnapDetail(res);
          setSnapLoading(false);
        }
      })
      .catch((e) => {
        if (!ctrl.signal.aborted) {
          onToast(errorMessage(e), "danger");
          setSelectedSnapId("live");
          setSnapLoading(false);
        }
      });
    return () => ctrl.abort();
  }, [nodeId, selectedSnapId, onToast]);

  const fileNames = useMemo(() => Object.keys(filesMap).sort(), [filesMap]);
  const isCodeDirty = useMemo(() => {
    const a = Object.keys(filesMap).sort();
    const b = Object.keys(origFilesMap).sort();
    if (a.length !== b.length) return true;
    return a.some((k, i) => k !== b[i] || filesMap[k] !== origFilesMap[k]);
  }, [filesMap, origFilesMap]);

  const comments = detail?.comments ?? [];
  const openComments = useMemo(() => comments.filter((c) => c.status === "open"), [comments]);
  const resolvedComments = useMemo(() => comments.filter((c) => c.status !== "open"), [comments]);
  const shownComments = commentTab === "open" ? openComments : resolvedComments;
  const snapshots: VfsSnapshotView[] = detail?.snapshots ?? [];

  const handleSaveTitle = async () => {
    if (!node) return;
    const trimmed = titleDraft.trim();
    if (!trimmed || trimmed === node.title) {
      setTitleDraft(node.title);
      return;
    }
    try {
      await apiFetch(`/blocks/${encodeURIComponent(node.id)}`, {
        method: "PATCH",
        body: { title: trimmed },
      });
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const handleSaveCode = async () => {
    if (!node || !vfsDir || savingCode || !isCodeDirty) return;
    setSavingCode(true);
    try {
      const prefix = vfsDir.replace(/\/+$/, "");
      for (const [rel, content] of Object.entries(filesMap)) {
        if (origFilesMap[rel] !== content) {
          await apiFetch("/vfs/file", {
            method: "PUT",
            body: { path: `${prefix}/${rel}`, content },
          });
        }
      }
      for (const rel of Object.keys(origFilesMap)) {
        if (!(rel in filesMap)) {
          await apiFetch(`/vfs/file?path=${encodeURIComponent(`${prefix}/${rel}`)}`, {
            method: "DELETE",
          });
        }
      }
      setOrigFilesMap({ ...filesMap });
      onToast(t("Artifact files saved"), "ok");
      onRefreshGraph();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setSavingCode(false);
    }
  };

  const handleCreateSnapshot = async () => {
    if (!node || !vfsDir || snapshotting) return;
    setSnapshotting(true);
    try {
      if (isCodeDirty) await handleSaveCode();
      const label = `Snapshot #${snapshots.length + 1}`;
      await apiFetch<VfsSnapshotView>("/vfs/snapshots", {
        method: "POST",
        body: { path: vfsDir, label, branch_id: activeBranch?.id },
      });
      onToast(`${t("Saved snapshot")}: ${label}`, "ok");
      onRefreshGraph();
      await loadAll();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setSnapshotting(false);
    }
  };

  const handleRestoreSnapshot = async () => {
    if (!node || !snapDetail) return;
    try {
      await apiFetch<VfsSnapshotView>(
        `/vfs/snapshots/${encodeURIComponent(snapDetail.snapshot.id)}/restore`,
        { method: "POST", body: { path: vfsDir } }
      );
      setSelectedSnapId("live");
      setSnapDetail(null);
      onToast(t("Restored snapshot"), "ok");
      onRefreshGraph();
      await loadAll();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const handleForkNode = async (andRun = false) => {
    if (!node || forking) return;
    setForking(true);
    try {
      if (isCodeDirty) await handleSaveCode();
      const forked = await apiFetch<BlockView>(
        `/blocks/${encodeURIComponent(node.id)}/fork`,
        {
          method: "POST",
          body: {
            title: `${node.title} (B)`,
            copy_comments: true,
          },
        }
      );
      onRefreshGraph();
      if (andRun) {
        if (!hasModels) {
          onToast(t("Forked artifact variant — configure an AI model to run"), "default");
          onOpenModels();
          return;
        }
        const created = await onCreateBranch({ title: `${forked.title}`, select: true });
        if (created) {
          const prompt = buildAgentReviewPrompt(forked, openComments, agentExtra);
          await apiFetch(`/branches/${encodeURIComponent(created.id)}/turns`, {
            method: "POST",
            headers: { "Idempotency-Key": makeIdempotencyKey() },
            body: {
              content: [{ type: "text", text: prompt }],
              block_ids: [forked.id],
              auto_run: true,
              ...(runNode ? { node: runNode } : {}),
            },
          });
          setAgentExtra("");
          onRefreshGraph();
          onToast(t("Forked A/B variant and started parallel branch"), "ok");
          onForked?.(forked);
        }
      } else {
        onToast(t("Forked CoW variant side-by-side on canvas"), "ok");
        onForked?.(forked);
      }
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setForking(false);
    }
  };

  const handleSubmitComment = async () => {
    if (!node || !commentBody.trim() || submittingComment) return;
    setSubmittingComment(true);
    try {
      const created = await apiFetch<BlockCommentView>(
        `/blocks/${encodeURIComponent(node.id)}/comments`,
        {
          method: "POST",
          body: {
            body: commentBody.trim(),
            anchor: pendingAnchor || {},
            author: "user",
          },
        }
      );
      setCommentBody("");
      setPendingAnchor(null);
      setCommentTab("open");
      setActiveCommentId(created.id);
      onRefreshGraph();
      await loadAll();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setSubmittingComment(false);
    }
  };

  const handleToggleCommentStatus = async (c: BlockCommentView) => {
    try {
      await apiFetch(`/blocks/comments/${encodeURIComponent(c.id)}`, {
        method: "PATCH",
        body: { status: c.status === "open" ? "resolved" : "open" },
      });
      onRefreshGraph();
      await loadAll();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const handleDeleteComment = async (cid: string) => {
    try {
      await apiFetch(`/blocks/comments/${encodeURIComponent(cid)}`, { method: "DELETE" });
      if (activeCommentId === cid) setActiveCommentId(null);
      onRefreshGraph();
      await loadAll();
    } catch (e) {
      onToast(errorMessage(e), "danger");
    }
  };

  const buildAgentReviewPrompt = (
    targetNode: BlockView,
    cmts: BlockCommentView[],
    extra: string
  ): string => {
    const dir = targetNode.vfs_path || `/artifacts/${targetNode.id}`;
    const lines: string[] = [];
    if (cmts.length > 0) {
      lines.push(
        `Please address the ${cmts.length} open anchored comment(s) on Artifact "${targetNode.title}" (block://${targetNode.id}, VFS dir: ${dir}):`
      );
      cmts.forEach((c, i) => {
        lines.push(`${i + 1}. [${formatAnchorLabel(c.anchor, "en")}] (comment_id=${c.id}): ${c.body}`);
      });
      lines.push(
        `\nUpdate the files under ${dir} via vfs.write, optionally save a milestone snapshot via vfs.snapshot("${dir}", "<short label>"), and resolve each addressed comment with a concise reply via blocks.resolveComment(commentId, reply).`
      );
    } else {
      lines.push(
        `Please refine Artifact "${targetNode.title}" (block://${targetNode.id}, VFS dir: ${dir}). Save changes via vfs.write and optionally record a milestone snapshot via vfs.snapshot("${dir}", "<short label>").`
      );
    }
    if (extra.trim()) {
      lines.push(`\nAdditional user instruction:\n${extra.trim()}`);
    }
    return lines.join("\n");
  };

  const handleSendToAgent = async () => {
    if (!node || sendingAgent) return;
    if (!hasModels) {
      onToast(t("Add an AI model in Settings to run the Agent"), "default");
      onOpenModels();
      return;
    }
    if (openComments.length === 0 && !agentExtra.trim()) {
      onToast(t("Add a comment or instruction first"), "danger");
      return;
    }
    setSendingAgent(true);
    try {
      if (isCodeDirty) await handleSaveCode();
      let bid = activeBranch?.id;
      if (!bid) {
        const created = await onCreateBranch({ title: node.title || t("Artifact review"), select: true });
        if (!created) return;
        bid = created.id;
      } else {
        onSelectBranch(bid);
      }
      const prompt = buildAgentReviewPrompt(node, openComments, agentExtra);
      await apiFetch(`/branches/${encodeURIComponent(bid)}/turns`, {
        method: "POST",
        headers: { "Idempotency-Key": makeIdempotencyKey() },
        body: {
          content: [{ type: "text", text: prompt }],
          block_ids: [node.id],
          auto_run: true,
          ...(runNode ? { node: runNode } : {}),
        },
      });
      setAgentExtra("");
      onRefreshGraph();
      onToast(t("Sent artifact & comments to Agent"), "ok");
    } catch (e) {
      onToast(errorMessage(e), "danger");
    } finally {
      setSendingAgent(false);
    }
  };

  const handleAddFile = () => {
    const clean = newFilePath.trim().replace(/^\/+/, "");
    if (!clean || clean.includes("..")) {
      onToast(t("Enter a valid relative filename (e.g. style.css)"), "danger");
      return;
    }
    if (!(clean in filesMap)) {
      setFilesMap((prev) => ({ ...prev, [clean]: "" }));
    }
    setActiveFile(clean);
    setAddingFile(false);
    setNewFilePath("");
  };

  const handleCodeKeyDown = (e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
    if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "s") {
      e.preventDefault();
      if (isCodeDirty) void handleSaveCode();
    } else if (e.key === "Tab") {
      e.preventDefault();
      const ta = e.currentTarget;
      const start = ta.selectionStart;
      const end = ta.selectionEnd;
      const val = ta.value;
      const next = `${val.slice(0, start)}  ${val.slice(end)}`;
      setFilesMap((prev) => ({ ...prev, [activeFile]: next }));
      requestAnimationFrame(() => {
        ta.selectionStart = ta.selectionEnd = start + 2;
      });
    }
  };

  const isViewingHistory = selectedSnapId !== "live" && snapDetail !== null;
  const previewFiles = useMemo(() => {
    if (!isViewingHistory || !snapDetail) return filesMap;
    const prefix = `${vfsDir.replace(/\/+$/, "")}/`;
    const mapped: Record<string, string> = {};
    for (const [k, v] of Object.entries(snapDetail.contents || {})) {
      const rel = k.startsWith(prefix) ? k.slice(prefix.length) : k.replace(/^\/+/, "");
      mapped[rel] = v;
    }
    return mapped;
  }, [isViewingHistory, snapDetail, filesMap, vfsDir]);
  const artifactTypeLabel =
    artifactType === "slides"
      ? t("Slides")
      : artifactType === "markdown"
        ? t("Doc")
        : artifactType === "svg"
          ? t("SVG")
          : t("Web");
  const showViewportToggle = viewMode !== "code" && artifactType === "html";

  return (
    <ModalDialog
      open={Boolean(nodeId)}
      onClose={onClose}
      ariaLabel={node?.title || t("Artifact Workbench")}
      className="modal artifact-workbench-modal"
    >
      {/* Top Studio Toolbar */}
      <div class="wb-head">
        <div class="wb-head-left">
          <span class="canvas-kind-tag tag-artifact">{artifactTypeLabel}</span>
          <input
            type="text"
            class="wb-title-input"
            value={titleDraft}
            placeholder={t("Untitled Artifact")}
            onInput={(e) => setTitleDraft(e.currentTarget.value)}
            onBlur={() => void handleSaveTitle()}
            onKeyDown={(e) => {
              if (e.key === "Enter" && !ime.isImeEnter(e)) e.currentTarget.blur();
            }}
          />
        </div>

        <div class="wb-head-center">
          <div class="wb-seg" role="tablist" aria-label={t("View mode")}>
            <button
              type="button"
              class={`wb-seg-btn ${viewMode === "preview" ? "active" : ""}`}
              onClick={() => setViewMode("preview")}
            >
              <Icon n="eye" s={13} />
              <span>{t("Preview")}</span>
            </button>
            <button
              type="button"
              class={`wb-seg-btn ${viewMode === "split" ? "active" : ""}`}
              onClick={() => setViewMode("split")}
            >
              <Icon n="split" s={13} />
              <span>{t("Split")}</span>
            </button>
            <button
              type="button"
              class={`wb-seg-btn ${viewMode === "code" ? "active" : ""}`}
              onClick={() => setViewMode("code")}
            >
              <Icon n="code" s={13} />
              <span>{t("Code")}</span>
            </button>
          </div>
          {showViewportToggle && (
            <div class="wb-seg" role="group" aria-label={t("Desktop")}>
              <button
                type="button"
                class={`wb-seg-btn ${viewport === "desktop" ? "active" : ""}`}
                title={t("Desktop")}
                aria-label={t("Desktop")}
                onClick={() => setViewport("desktop")}
              >
                <Icon n="monitor" s={13} />
              </button>
              <button
                type="button"
                class={`wb-seg-btn ${viewport === "tablet" ? "active" : ""}`}
                title={t("Tablet")}
                aria-label={t("Tablet")}
                onClick={() => setViewport("tablet")}
              >
                <Icon n="tablet" s={13} />
              </button>
              <button
                type="button"
                class={`wb-seg-btn ${viewport === "mobile" ? "active" : ""}`}
                title={t("Mobile")}
                aria-label={t("Mobile")}
                onClick={() => setViewport("mobile")}
              >
                <Icon n="smartphone" s={13} />
              </button>
            </div>
          )}
        </div>

        <div class="wb-head-right">
          {/* Version Timeline Dropdown */}
          <div class="wb-ver-wrap">
            <Icon n="history" s={13} />
            <select
              class="wb-ver-select"
              value={selectedSnapId}
              aria-label={t("Version history")}
              onChange={(e) => setSelectedSnapId(e.currentTarget.value)}
            >
              <option value="live">
                {snapshots.length > 0 ? `${t("Live")} (${snapshots.length})` : t("Live")}
              </option>
              {snapshots.map((s, idx) => (
                <option key={s.id} value={s.id}>
                  #{snapshots.length - idx} — {s.label || formatAbsTime(s.created_at)}
                </option>
              ))}
            </select>
            <span class="tb-sep-v" aria-hidden="true" />
            <button
              type="button"
              class="btn-ghost btn-xs"
              style="border:none"
              disabled={snapshotting || isViewingHistory}
              title={t("Save immutable version snapshot")}
              onClick={() => void handleCreateSnapshot()}
            >
              {t("Save snapshot")}
            </button>
          </div>

          <button
            type="button"
            class={`btn-xs ${pinMode ? "btn-primary" : "btn-ghost"}`}
            disabled={isViewingHistory || viewMode === "code"}
            title={t("Click any element in preview to pin an anchored comment")}
            onClick={() => {
              setPinMode((v) => !v);
              setCommentsOpen(true);
            }}
          >
            <Icon n="pin" s={13} />
            <span>{pinMode ? t("Pinning…") : t("Pin Comment")}</span>
          </button>

          <button
            type="button"
            class="btn-ghost btn-xs"
            disabled={forking}
            title={t("Copy-on-Write Fork side-by-side variant on canvas")}
            onClick={() => void handleForkNode(false)}
          >
            <Icon n="gitBranch" s={13} />
            <span>{t("Fork A/B")}</span>
          </button>

          <button
            type="button"
            class={`btn-ghost btn-xs ${commentsOpen ? "is-active-btn" : ""}`}
            aria-label={t("Comments")}
            onClick={() => setCommentsOpen((v) => !v)}
          >
            <Icon n="message" s={13} />
            <span class="mono">{openComments.length}</span>
          </button>

          <button type="button" class="btn-icon btn-xs" aria-label={t("Close")} onClick={onClose}>
            <Icon n="x" s={15} />
          </button>
        </div>
      </div>

      {/* Historical Snapshot Banner */}
      {isViewingHistory && snapDetail && (
        <div class="wb-history-bar">
          <div class="row gap-1">
            <Icon n="history" s={14} />
            <span>
              {t("Viewing snapshot")} <strong>{snapDetail.snapshot.label || snapDetail.snapshot.id.slice(0, 12)}</strong>
              {" "}({formatAbsTime(snapDetail.snapshot.created_at)})
            </span>
          </div>
          <div class="row gap-1">
            <button type="button" class="btn-primary btn-xs" onClick={() => void handleRestoreSnapshot()}>
              {t("Restore this version")}
            </button>
            <button type="button" class="btn-ghost btn-xs" onClick={() => setSelectedSnapId("live")}>
              {t("Back to Live")}
            </button>
          </div>
        </div>
      )}

      {/* Main Studio Body */}
      <div class="wb-body">
        {/* Left/Center Workspace (Preview +/or Multi-file VFS Code Editor) */}
        <div class={`wb-stage mode-${viewMode}`}>
          {viewMode !== "code" && (
            <div class="wb-preview-pane">
              {pinMode && !isViewingHistory && (
                <div class="wb-pin-banner">
                  <Icon n="pin" s={12} />
                  <span>{t("Click any element or select text in the live preview to pin a comment")}</span>
                  <button type="button" class="btn-ghost btn-xs" onClick={() => setPinMode(false)}>
                    {t("Done")}
                  </button>
                </div>
              )}
              {loading || snapLoading ? (
                <div class="art-preview-empty muted small">{t("Loading…")}</div>
              ) : (
                <div class={`wb-preview-viewport-wrap ${showViewportToggle && viewport !== "desktop" ? "is-framed" : ""}`}>
                  <div class={`wb-preview-frame ${showViewportToggle ? `vp-${viewport}` : "vp-desktop"}`}>
                    <ArtifactPreview
                      vfsDir={vfsDir}
                      artifactType={artifactType}
                      entryFile={entryFile}
                      revKey={`${node?.content_hash ?? ""}:${selectedSnapId}`}
                      filesMap={previewFiles}
                      pinMode={pinMode && !isViewingHistory}
                      comments={comments}
                      activeCommentId={activeCommentId}
                      theme={theme}
                      onPickAnchor={(anchor) => {
                        setPendingAnchor(anchor);
                        setCommentsOpen(true);
                        setCommentTab("open");
                        requestAnimationFrame(() => commentInputRef.current?.focus());
                      }}
                      onClickPin={(cid) => {
                        setActiveCommentId(cid);
                        setCommentsOpen(true);
                        setCommentTab("open");
                      }}
                    />
                  </div>
                </div>
              )}
            </div>
          )}

          {viewMode !== "preview" && (
            <div class="wb-code-pane">
              <div class="wb-code-bar">
                <div class="ext-file-tabs no-scrollbar">
                  {fileNames.map((fn) => (
                    <button
                      key={fn}
                      type="button"
                      class={`ext-file-tab mono ${activeFile === fn ? "active" : ""}`}
                      onClick={() => setActiveFile(fn)}
                    >
                      <span>{fn}</span>
                      {filesMap[fn] !== origFilesMap[fn] && <span class="ext-dirty-dot" />}
                    </button>
                  ))}
                  {addingFile ? (
                    <div class="ext-new-file-inline">
                      <input
                        type="text"
                        class="mono xs"
                        placeholder="style.css"
                        value={newFilePath}
                        autoFocus
                        onInput={(e) => setNewFilePath(e.currentTarget.value)}
                        onKeyDown={(e) => {
                          if (e.key === "Enter") handleAddFile();
                          else if (e.key === "Escape") {
                            setAddingFile(false);
                            setNewFilePath("");
                          }
                        }}
                      />
                      <button type="button" class="btn-primary btn-xs" onClick={handleAddFile}>
                        {t("Add")}
                      </button>
                    </div>
                  ) : (
                    !isViewingHistory && (
                      <button
                        type="button"
                        class="btn-ghost btn-xs"
                        title={t("New file in artifact VFS")}
                        onClick={() => setAddingFile(true)}
                      >
                        <Icon n="plus" s={12} />
                      </button>
                    )
                  )}
                </div>
                <div class="row gap-1">
                  {!isViewingHistory && activeFile && activeFile !== entryFile && (
                    <button
                      type="button"
                      class="btn-ghost btn-xs"
                      title={t("Delete file")}
                      onClick={() => {
                        setFilesMap((prev) => {
                          const next = { ...prev };
                          delete next[activeFile];
                          const rem = Object.keys(next).sort();
                          setActiveFile(rem[0] || "");
                          return next;
                        });
                      }}
                    >
                      <Icon n="trash" s={12} />
                    </button>
                  )}
                  {!isViewingHistory && (
                    <button
                      type="button"
                      class="btn-primary btn-xs"
                      disabled={!isCodeDirty || savingCode}
                      onClick={() => void handleSaveCode()}
                    >
                      {savingCode ? t("Saving…") : `${t("Save")} (⌘S)`}
                    </button>
                  )}
                </div>
              </div>
              <textarea
                class="wb-code-textarea mono"
                readOnly={isViewingHistory}
                spellcheck={false}
                value={isViewingHistory ? previewFiles[activeFile] ?? "" : filesMap[activeFile] ?? ""}
                onInput={(e) => {
                  if (isViewingHistory || !activeFile) return;
                  const val = e.currentTarget.value;
                  setFilesMap((prev) => ({ ...prev, [activeFile]: val }));
                }}
                onKeyDown={handleCodeKeyDown}
              />
              <div class="wb-code-foot xs muted">
                <span class="mono">{activeFile}</span>
                <span>{isCodeDirty ? t("Unsaved") : t("Saved")}</span>
              </div>
            </div>
          )}
        </div>

        {/* Right Collaborative Comments & Agent Panel */}
        {commentsOpen && (
          <aside class="wb-comments-pane">
            <div class="wb-comments-head">
              <div class="wb-seg">
                <button
                  type="button"
                  class={`wb-seg-btn ${commentTab === "open" ? "active" : ""}`}
                  onClick={() => setCommentTab("open")}
                >
                  {t("Open")} ({openComments.length})
                </button>
                <button
                  type="button"
                  class={`wb-seg-btn ${commentTab === "resolved" ? "active" : ""}`}
                  onClick={() => setCommentTab("resolved")}
                >
                  {t("Resolved")} ({resolvedComments.length})
                </button>
              </div>
              <button
                type="button"
                class="btn-ghost btn-xs"
                onClick={() => {
                  setPendingAnchor({});
                  requestAnimationFrame(() => commentInputRef.current?.focus());
                }}
              >
                <Icon n="plus" s={12} />
                <span>{t("Comment")}</span>
              </button>
            </div>

            {/* New Anchored Comment Composer */}
            {pendingAnchor !== null && (
              <div class="wb-comment-composer">
                <div class="row" style="justify-content:space-between;gap:6px">
                  <span class="wb-anchor-pill xs truncate" title={formatAnchorLabel(pendingAnchor, locale)}>
                    <Icon n="pin" s={11} />
                    <span class="truncate">{formatAnchorLabel(pendingAnchor, locale)}</span>
                  </span>
                  <button
                    type="button"
                    class="btn-icon btn-xs"
                    aria-label={t("Cancel")}
                    onClick={() => {
                      setPendingAnchor(null);
                      setCommentBody("");
                    }}
                  >
                    <Icon n="x" s={12} />
                  </button>
                </div>
                <textarea
                  ref={commentInputRef}
                  class="canvas-inline-textarea"
                  rows={3}
                  placeholder={t("Write review feedback… (⌘Enter to post)")}
                  value={commentBody}
                  onCompositionStart={ime.onCompositionStart}
                  onCompositionEnd={ime.onCompositionEnd}
                  onInput={(e) => setCommentBody(e.currentTarget.value)}
                  onKeyDown={(e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
                    if ((e.metaKey || e.ctrlKey) && e.key === "Enter" && !ime.isImeEnter(e)) {
                      e.preventDefault();
                      void handleSubmitComment();
                    }
                  }}
                />
                <div class="row" style="justify-content:flex-end;gap:6px">
                  <button
                    type="button"
                    class="btn-primary btn-xs"
                    disabled={submittingComment || !commentBody.trim()}
                    onClick={() => void handleSubmitComment()}
                  >
                    {submittingComment ? t("Posting…") : t("Post comment")}
                  </button>
                </div>
              </div>
            )}

            {/* Comment Threads List */}
            <div class="wb-comments-list no-scrollbar">
              {shownComments.length === 0 ? (
                <div class="wb-comments-empty muted small">
                  {commentTab === "open"
                    ? t("No open comments yet. Toggle Pin Comment and click anywhere on the preview to annotate.")
                    : t("No resolved comments yet.")}
                </div>
              ) : (
                shownComments.map((c, idx) => {
                  const isAct = c.id === activeCommentId;
                  const anchorLbl = formatAnchorLabel(c.anchor, locale);
                  return (
                    <div
                      key={c.id}
                      class={`wb-comment-card ${isAct ? "is-active" : ""} ${c.status !== "open" ? "is-resolved" : ""}`}
                      onClick={() => setActiveCommentId(c.id)}
                    >
                      <div class="wb-comment-top">
                        <div class="row gap-1 truncate" style="min-width:0">
                          {c.status === "open" && <span class="wb-pin-num">{idx + 1}</span>}
                          <span class="wb-anchor-pill xs truncate" title={anchorLbl}>
                            {anchorLbl}
                          </span>
                        </div>
                        <div class="wb-comment-actions">
                          <button
                            type="button"
                            class="btn-icon btn-xs"
                            title={locale === "zh" ? "回复批注" : "Reply"}
                            aria-label={locale === "zh" ? "回复批注" : "Reply"}
                            onClick={(e) => {
                              e.stopPropagation();
                              if (replyingId === c.id) {
                                setReplyingId(null);
                                setReplyDraft("");
                              } else {
                                setReplyingId(c.id);
                                setReplyDraft(c.reply || "");
                              }
                            }}
                          >
                            <Icon n="message" s={12} />
                          </button>
                          <button
                            type="button"
                            class="btn-icon btn-xs"
                            title={c.status === "open" ? t("Resolve") : t("Reopen")}
                            aria-label={c.status === "open" ? t("Resolve") : t("Reopen")}
                            onClick={(e) => {
                              e.stopPropagation();
                              void handleToggleCommentStatus(c);
                            }}
                          >
                            <Icon n="check" s={12} />
                          </button>
                          <button
                            type="button"
                            class="btn-icon btn-xs"
                            title={t("Delete")}
                            aria-label={t("Delete")}
                            onClick={(e) => {
                              e.stopPropagation();
                              void handleDeleteComment(c.id);
                            }}
                          >
                            <Icon n="trash" s={12} />
                          </button>
                        </div>
                      </div>
                      <p class="wb-comment-body">{c.body}</p>
                      {c.reply && (
                        <div class="wb-comment-reply">
                          <span class="xs" style="font-weight:600;color:var(--accent)">
                            {locale === "zh" ? "回复" : "Reply"}:
                          </span>{" "}
                          <span>{c.reply}</span>
                        </div>
                      )}
                      {c.resolved_by_commit_id && (
                        <div class="xs muted mono" style="margin-top:4px">
                          ✓ {locale === "zh" ? "由提交解决" : "Resolved by"} {c.resolved_by_commit_id}
                        </div>
                      )}
                      {replyingId === c.id && (
                        <div class="doc-comment-reply-box" onClick={(e) => e.stopPropagation()}>
                          <input
                            type="text"
                            class="canvas-inline-input"
                            autoFocus
                            value={replyDraft}
                            placeholder={locale === "zh" ? "输入回复内容…" : "Write a reply…"}
                            onInput={(e) => setReplyDraft(e.currentTarget.value)}
                            onKeyDown={async (e) => {
                              if (e.key === "Enter" && !ime.isImeEnter(e) && replyDraft.trim() && !savingReply) {
                                e.preventDefault();
                                setSavingReply(true);
                                try {
                                  await apiFetch(`/blocks/comments/${encodeURIComponent(c.id)}`, {
                                    method: "PATCH",
                                    body: { reply: replyDraft.trim() },
                                  });
                                  setReplyingId(null);
                                  setReplyDraft("");
                                  onRefreshGraph();
                                  await loadAll();
                                } catch (err) {
                                  onToast(errorMessage(err), "danger");
                                } finally {
                                  setSavingReply(false);
                                }
                              } else if (e.key === "Escape") {
                                setReplyingId(null);
                                setReplyDraft("");
                              }
                            }}
                          />
                          <div class="row gap-1" style="justify-content:flex-end">
                            <button
                              type="button"
                              class="btn-ghost btn-xs"
                              onClick={() => {
                                setReplyingId(null);
                                setReplyDraft("");
                              }}
                            >
                              {locale === "zh" ? "取消" : "Cancel"}
                            </button>
                            <button
                              type="button"
                              class="btn-primary btn-xs"
                              disabled={savingReply || !replyDraft.trim()}
                              onClick={async () => {
                                setSavingReply(true);
                                try {
                                  await apiFetch(`/blocks/comments/${encodeURIComponent(c.id)}`, {
                                    method: "PATCH",
                                    body: { reply: replyDraft.trim() },
                                  });
                                  setReplyingId(null);
                                  setReplyDraft("");
                                  onRefreshGraph();
                                  await loadAll();
                                } catch (err) {
                                  onToast(errorMessage(err), "danger");
                                } finally {
                                  setSavingReply(false);
                                }
                              }}
                            >
                              {locale === "zh" ? "保存回复" : "Save"}
                            </button>
                          </div>
                        </div>
                      )}
                      <div class="wb-comment-meta xs muted">
                        <span>{c.author === "agent" ? t("AI") : t("You")}</span>
                        <span class="mono">{formatAbsTime(c.created_at)}</span>
                      </div>
                    </div>
                  );
                })
              )}
            </div>

            {/* Agent Collaboration Footer */}
            <div class="wb-agent-footer">
              {hasModels ? (
                <>
                  <textarea
                    class="canvas-inline-textarea"
                    rows={2}
                    placeholder={t("Optional extra instruction for Agent…")}
                    value={agentExtra}
                    onCompositionStart={ime.onCompositionStart}
                    onCompositionEnd={ime.onCompositionEnd}
                    onInput={(e) => setAgentExtra(e.currentTarget.value)}
                    onKeyDown={(e: TargetedKeyboardEvent<HTMLTextAreaElement>) => {
                      if ((e.metaKey || e.ctrlKey) && e.key === "Enter" && !ime.isImeEnter(e)) {
                        e.preventDefault();
                        void handleSendToAgent();
                      }
                    }}
                  />
                  <div class="wb-agent-actions">
                    <button
                      type="button"
                      class="btn-primary btn-sm"
                      style="flex:1"
                      disabled={sendingAgent || (openComments.length === 0 && !agentExtra.trim())}
                      onClick={() => void handleSendToAgent()}
                    >
                      <Icon n="spark" s={13} />
                      <span>
                        {sendingAgent
                          ? t("Sending…")
                          : openComments.length > 0
                            ? `${t("Send")} ${openComments.length} ${t("comments to Agent")}`
                            : t("Ask Agent to refine")}
                      </span>
                    </button>
                    <button
                      type="button"
                      class="btn-ghost btn-sm"
                      disabled={forking}
                      title={t("Fork CoW variant & run on a parallel branch")}
                      onClick={() => void handleForkNode(true)}
                    >
                      <Icon n="gitBranch" s={13} />
                    </button>
                  </div>
                </>
              ) : (
                <div class="wb-zero-ai-hint">
                  <span class="xs muted">{t("No AI model configured — you can edit, annotate, version & fork locally.")}</span>
                  <button type="button" class="btn-primary btn-xs" onClick={onOpenModels}>
                    <Icon n="sliders" s={12} />
                    <span>{t("Add AI Model")}</span>
                  </button>
                </div>
              )}
            </div>
          </aside>
        )}
      </div>
    </ModalDialog>
  );
}
