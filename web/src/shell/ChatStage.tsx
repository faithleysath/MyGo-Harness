import {
  selectHostCluster,
  EMPTY_ITEMS,
  killTask,
  loadMore,
  onAttachNodeRef,
  onChangeRunNode,
  onChangeText,
  onRemoveAttachment,
  onRemoveNodeRef,
  onSubmitComposer,
  onToggleTasksOpen,
  onUploadFiles,
  patchBranch,
  pauseBranch,
  showToast,
  withdrawActiveMsg,
  useAppSelector,
} from "../appStore.ts";
import { useNodeNames } from "./useNodeNames.ts";
import { useMemo } from "preact/hooks";
import { PROXIED_NODE_ID } from "../api.ts";
import { Composer } from "../Composer.tsx";
import type { ClusterNodeOption } from "../Composer.tsx";
import { emptyComposer } from "../state.ts";
import { Timeline } from "../Timeline.tsx";
import { useShellControls } from "./context.ts";

export function ChatStage({ isDrawer }: { isDrawer: boolean }) {
  const {
    openLiveXRay, highlightItem, openModelsSettings, openUsageForBranch, handleForkFromItem,
    handlePinToCanvas, handleOpenEntry, activeBranch
  } = useShellControls();
  const nodeNameById = useNodeNames();
  const itemsState = useAppSelector(s => s.itemsState);
  const activeId = useAppSelector(s => s.activeId);
  const clusterStatus = useAppSelector(s => s.clusterStatus);
  const models = useAppSelector(s => s.models);
  const hasDraft = useAppSelector(s => s.hasDraft);
  const hasMore = useAppSelector(s => s.hasMore);
  const loadingMore = useAppSelector(s => s.loadingMore);
  const retryNotice = useAppSelector(s => s.retryNotice);
  const runNodeByBid = useAppSelector(s => s.runNodeByBid);
  const queuedIds = useAppSelector(s => s.queuedIds);
  const callsById = useAppSelector(s => s.callsById);
  const providers = useAppSelector(s => s.providers);
  const composers = useAppSelector(s => s.composers);
  const uploadingByBid = useAppSelector(s => s.uploadingByBid);
  const sendingByBid = useAppSelector(s => s.sendingByBid);
  const tasks = useAppSelector(s => s.tasks);
  const tasksOpen = useAppSelector(s => s.tasksOpen);
  const summary = useAppSelector(s => s.summary);
  const hostClusterStatus = useAppSelector(selectHostCluster);
  const items = itemsState.bid === activeId ? itemsState.list : EMPTY_ITEMS;
  const clusterNodes = useMemo<ClusterNodeOption[]>(() => {
    if (!clusterStatus) return [];
    return [
      {
        id: clusterStatus.self.node_id,
        name: clusterStatus.self.name,
        online: true,
        isSelf: true,
      },
      ...clusterStatus.peers
        .filter((p) => !p.revoked && !p.expired && p.acl.exec.run)
        .map((p) => ({
          id: p.node_id,
          name: p.name,
          online: p.online,
          isSelf: false,
        })),
    ];
  }, [clusterStatus]);

  const modelsById = useMemo(() => new Map(models.map((m) => [m.id, m])), [models]);
  const activeModel = activeBranch?.model_id ? modelsById.get(activeBranch.model_id) : undefined;
  const activeIsBusy =
    activeBranch?.status === "running" || activeBranch?.status === "pausing";
  const isChatEmpty =
    Boolean(activeBranch) &&
    items.length === 0 &&
    !hasDraft &&
    !activeIsBusy &&
    !hasMore &&
    !loadingMore &&
    !retryNotice;

  const activeRunNodeName = useMemo(() => {
    if (!activeBranch) return null;
    const chosenId = activeBranch.runner_node_id || runNodeByBid[activeBranch.id];
    if (chosenId) return nodeNameById.get(chosenId) || chosenId.slice(0, 8);
    return clusterStatus?.self.name || null;
  }, [activeBranch, runNodeByBid, nodeNameById, clusterStatus]);

  if (!activeBranch) return null;
  return (
    <div class={`chat-stage ${isDrawer ? "is-drawer" : ""} ${isChatEmpty ? "is-empty" : ""}`}>
      <Timeline
        branch={activeBranch}
        items={items}
        hasMore={hasMore}
        loadingMore={loadingMore}
        queuedIds={queuedIds}
        retryNotice={retryNotice}
        callsById={callsById}
        liveDraft={hasDraft}
        highlightItem={highlightItem}
        activeModel={activeModel}
        effortLabel={activeBranch.reasoning_effort}
        runNodeName={activeRunNodeName}
        nodeNameById={nodeNameById}
        multiNode={clusterNodes.length > 1}
        onLoadMore={loadMore}
        onWithdraw={withdrawActiveMsg}
        onOpenSettings={openModelsSettings}
        onOpenContextXRay={openLiveXRay}
        onOpenBlock={handleOpenEntry}
        onForkFromItem={handleForkFromItem}
        onPinToCanvas={handlePinToCanvas}
        onToast={showToast}
      />
      <Composer
        branch={activeBranch}
        providers={providers}
        models={models}
        draft={composers[activeBranch.id] || emptyComposer()}
        uploading={Boolean(uploadingByBid[activeBranch.id])}
        sending={Boolean(sendingByBid[activeBranch.id])}
        tasks={tasks}
        tasksOpen={tasksOpen}
        onToggleTasksOpen={onToggleTasksOpen}
        queuedCount={queuedIds.size}
        summary={summary}
        items={items}
        callsById={callsById}
        clusterNodes={clusterNodes}
        hostNodeId={PROXIED_NODE_ID ? hostClusterStatus?.self.node_id : undefined}
        nodeNameById={nodeNameById}
        runNode={runNodeByBid[activeBranch.id] || ""}
        onChangeRunNode={onChangeRunNode}
        onChangeText={onChangeText}
        onUploadFiles={onUploadFiles}
        onRemoveAttachment={onRemoveAttachment}
        onAttachNodeRef={onAttachNodeRef}
        onRemoveNodeRef={onRemoveNodeRef}
        onSubmit={onSubmitComposer}
        onPause={(mode) => pauseBranch(activeBranch.id, mode)}
        onKillTask={(tid) => killTask(activeBranch.id, tid)}
        onPatchBranch={patchBranch}
        onOpenUsage={openUsageForBranch}
        onOpenContextXRay={openLiveXRay}
        onOpenModels={openModelsSettings}
      />
    </div>
  );
}
