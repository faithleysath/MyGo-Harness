async function prepare(opts = {}) {
  const target = opts.target_node || opts.targetNode;
  if (!target || typeof target !== "string") {
    throw new Error("target_node is required");
  }
  const reason = opts.reason || "Source node going offline; migrate active workspace to target node.";
  const migrationId = `mig_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
  const state = {
    migration_id: migrationId,
    source_node: ext.node.name || ext.node.node_id,
    source_node_id: ext.node.node_id,
    target_node: target,
    reason,
    status: "preparing",
  };
  await ext.scratch.set("pending_migration", state);
  await ext.session.emitEvent({
    source: "graceful-migration",
    event_type: "prepare",
    group_key: migrationId,
    content: `[Graceful Migration ${migrationId}] Please transfer your active workspace/state from "${state.source_node}" to target node "${target}". Reason: ${reason}. When transfer is finished, call await cluster.node("${state.source_node_id}").ext.graceful_migration.complete("${migrationId}", { target_node: "${target}", summary: "..." }) inside codemode and conclude your response so the harness automatically resumes execution on "${target}".`,
    metadata: state,
    wake: opts.wake !== false,
  });
  return state;
}

async function complete(migrationId, opts = {}) {
  const prev = (await ext.scratch.get("pending_migration")) || {};
  const target = opts.target_node || opts.targetNode || prev.target_node;
  if (!target || typeof target !== "string") {
    throw new Error("target_node is required to complete migration");
  }
  const handoff = {
    migration_id: migrationId || prev.migration_id || `mig_${Date.now()}`,
    source_node_id: prev.source_node_id || ext.node.node_id,
    target_node: target,
    summary: opts.summary || "Workspace transferred.",
    ready_to_handoff: true,
    completed_at: Date.now(),
  };
  await ext.scratch.set("pending_migration", handoff);
  return handoff;
}

async function status() {
  return (await ext.scratch.get("pending_migration")) || { status: "idle" };
}

module.exports = {
  prepare,
  complete,
  status,
};
