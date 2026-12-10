async function before_step(ctx) {
  const cur = ctx.execution_node || ext.node;
  if (!cur || !cur.node_id) return {};

  const cached = await ext.scratch.get("last_node");
  if (cached?.node_id === cur.node_id) return {};
  const page = await ext.branch.readCustomMessages("node-awareness", { latest: true });
  const marker = page.messages[0];
  const body = marker?.kind === "merge_import" ? marker.payload.payload : marker?.payload;
  const prev = body?.metadata?.data;
  const switched = !!prev && prev.node_id !== cur.node_id;
  if (switched) {
    await ext.branch.emitEvent({
      source: "node-awareness", event_type: "node_switched",
      group_key: `${prev.node_id}->${cur.node_id}`,
      idempotency_key: `node-switch:${marker.id}:${cur.node_id}`,
      content: `Branch execution moved from node "${prev.name || prev.node_id}" (${prev.os || ""}/${prev.arch || ""}) to "${cur.name || cur.node_id}" (${cur.os || ""}/${cur.arch || ""}).`,
      metadata: { from_node_id: prev.node_id, from_name: prev.name, to_node_id: cur.node_id,
        to_name: cur.name, os: cur.os, arch: cur.arch }, wake: false,
    });
  }
  if (!prev || switched) {
    await ext.branch.writeCustom({ head_message_id: page.head_message_id, custom_type: "node-awareness",
      data: { node_id: cur.node_id, name: cur.name, os: cur.os, arch: cur.arch } });
  }
  await ext.scratch.set("last_node", cur);
  if (switched) return { switched: true, from: prev.node_id, to: cur.node_id };
  return {};
}

async function transform_context(ctx) {
  const cur = ctx.execution_node || ext.node;
  if (!cur || !cur.node_id) return {};
  return {
    ephemeral_tail: [
      {
        type: "text",
        text: `[Runtime] Executing on node "${cur.name}" (${cur.node_id}, ${cur.os}/${cur.arch}).`,
      },
    ],
  };
}

module.exports = {
  before_step,
  transform_context,
};
