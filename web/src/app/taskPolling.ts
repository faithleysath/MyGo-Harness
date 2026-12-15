import * as branchesApi from "../api/branches.ts";
import type { AppState } from "./appStore.ts";

export function createTaskPolling(
  getState: () => AppState,
  getEpoch: () => number,
  patchState: (changes: Partial<AppState>) => void
) {
  let taskPollTimer: ReturnType<typeof setInterval> | null = null;
  let taskPollKey = "";
  let taskRequest = 0;
  let pendingTasks: { bid: string; epoch: number; output: boolean } | null = null;

  async function refreshTasks(bid: string, signal?: AbortSignal): Promise<void> {
    const epoch = getEpoch();
    const output = getState().tasksOpen;
    const id = ++taskRequest;
    pendingTasks = { bid, epoch, output };
    try {
      const tasks = await branchesApi.listBranchTasks(bid, output, { signal });
      const state = getState();
      if (id !== taskRequest || getEpoch() !== epoch || state.activeId !== bid || state.tasksOpen !== output) return;
      patchState({ tasks });
      syncTaskPolling();
    } catch {
      // Background refresh keeps the last successful result.
    } finally {
      if (id === taskRequest) pendingTasks = null;
    }
  }

  function syncTaskPolling(): void {
    const state = getState();
    const bid = state.activeId;
    const activeBranch = bid ? state.branches.find((b) => b.id === bid) : undefined;
    const shouldPoll =
      Boolean(state.authed && bid) &&
      (state.tasks.length > 0 ||
        activeBranch?.status === "running" ||
        activeBranch?.status === "pausing" ||
        Boolean(activeBranch?.runner_node_id));

    const nextKey = shouldPoll && bid ? `${bid}:${state.tasksOpen ? 1 : 0}` : "";
    if (nextKey === taskPollKey) return;
    if (taskPollTimer !== null) {
      clearInterval(taskPollTimer);
      taskPollTimer = null;
    }
    taskPollKey = nextKey;
    if (!shouldPoll || !bid) return;

    const includeOutput = state.tasksOpen;
    taskPollTimer = setInterval(() => {
      if (pendingTasks?.bid === bid && pendingTasks.epoch === getEpoch() && pendingTasks.output === includeOutput) return;
      void refreshTasks(bid);
    }, 2000);
  }

  function stopTaskPolling() {
    taskRequest++;
    pendingTasks = null;
    if (taskPollTimer !== null) {
      clearInterval(taskPollTimer);
      taskPollTimer = null;
    }
    taskPollKey = "";
  }

  function onToggleTasksOpen(open: boolean): void {
    patchState({ tasksOpen: open });
    syncTaskPolling();
    const bid = getState().activeId;
    if (open && bid) void refreshTasks(bid);
  }

  return { syncTaskPolling, refreshTasks, stopTaskPolling, onToggleTasksOpen };
}
