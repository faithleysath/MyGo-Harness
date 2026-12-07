async function on_event(ev) {
  if (!ev || ev.type !== "migrate" || !ev.branch_id || !ev.target_node) return {};
  const migrationId = ev.migration_id || `mig_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
  const reason = ev.reason || "User requested graceful migration to target node.";
  await ext.branch.emitEvent({
    branch_id: ev.branch_id,
    source: "graceful-migration",
    event_type: "prepare",
    group_key: migrationId,
    content: `[Graceful Migration ${migrationId}] Please transfer your active workspace/state from "${ext.node.name || ext.node.node_id}" to target node "${ev.target_node}". Reason: ${reason}. Once transferred, call await cluster.node("${ext.node.node_id}").ext.graceful_migration.complete("${migrationId}", { target_node: "${ev.target_node}", summary: "..." }) inside codemode so this branch resumes on "${ev.target_node}".`,
    metadata: {
      migration_id: migrationId,
      source_node_id: ext.node.node_id,
      target_node: ev.target_node,
      reason,
    },
    wake: ev.wake !== false,
  });
  return { migration_id: migrationId, branch_id: ev.branch_id, target_node: ev.target_node };
}

async function before_settle(ctx) {
  const pending = await ext.scratch.get("pending_migration");
  if (!pending || !pending.ready_to_handoff || !pending.target_node) return {};
  await ext.scratch.delete("pending_migration");

  const target = pending.target_node;
  const bid = ctx.branch?.id;
  if (!bid) return {};

  await ext.branch.emitEvent({
    source: "graceful-migration",
    event_type: "handoff_ready",
    group_key: pending.migration_id,
    content: `[Graceful Migration ${pending.migration_id}] Handoff ready: ${pending.summary || "transfer complete"}. Resuming on target node "${target}".`,
    metadata: pending,
    wake: false,
  });

  return {
    handoff_node: target,
    migration_id: pending.migration_id,
  };
}

module.exports = {
  on_event,
  before_settle,
};
