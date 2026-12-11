import type { CommandReceipt } from "./types.ts";

export const SSE = {
  ready: "ready",
  streamSnapshot: "stream.snapshot",
  messageStarted: "message.started",
  messageDelta: "message.delta",
  streamClear: "stream.clear",
  attemptRetry: "attempt.retry",
  messageSaved: "message.saved",
  inboxSaved: "inbox.saved",
  inboxWithdrawn: "inbox.withdrawn",
  branchStatus: "branch.status",
  branchUpdated: "branch.updated",
  branchReset: "branch.reset",
  resync: "resync",
  commandCommitted: "command.committed",
  workspaceChanged: "workspace.changed",
  branchCreated: "branch.created",
  branchDeleted: "branch.deleted",
  skillsUpdated: "skills.updated",
  extensionUpdated: "extension.updated",
  extensionDeleted: "extension.deleted",
  catalogUpdated: "catalog.updated",
  clusterUpdated: "cluster.updated",
  mcpUpdated: "mcp.updated",
  systemUpdate: "system.update",
} as const;
export type SseEventName = typeof SSE[keyof typeof SSE];

const eventNames = new Set<string>(Object.values(SSE));
export function isSseEventName(name: string): name is SseEventName { return eventNames.has(name); }

export interface WorkspaceChange {
  commit_cursor: number;
  comment_entry_ids: string[];
  entry_ids: string[];
  directory_ids: string[];
  canvas_directory_ids: string[];
  branch_ids: string[];
  snapshot_entry_ids: string[];
  snapshot_paths: string[];
}

type WorkspacePayloads = {
  "workspace.changed": WorkspaceChange;
  "command.committed": CommandReceipt;
  "branch.input": { branch_id: string };
  ready: { commit_cursor?: number };
  resync: { commit_cursor?: number };
  "skills.updated": unknown;
  "extension.updated": unknown;
  "extension.deleted": unknown;
  "catalog.updated": unknown;
  "cluster.updated": unknown;
};
type WorkspaceEvent = { [K in keyof WorkspacePayloads]: [name: K, data: WorkspacePayloads[K]] }[keyof WorkspacePayloads];
type Listener = (...event: WorkspaceEvent) => void;
const listeners = new Set<Listener>();

export function listenWorkspace(handler: Listener): () => void {
  listeners.add(handler);
  return () => { listeners.delete(handler); };
}

export function publishWorkspace(...event: WorkspaceEvent): void {
  for (const handler of listeners) {
    try { handler(...event); } catch (error) { reportError(error); }
  }
}
