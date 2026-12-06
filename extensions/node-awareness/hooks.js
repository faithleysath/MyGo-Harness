async function before_step(ctx) {
  const cur = ctx.execution_node || ext.node;
  if (!cur || !cur.node_id) return {};

  let prev = await ext.scratch.get("last_node");
  if (!prev) {
    const customs = await ext.session.readCustomNodes("node-awareness");
    if (customs && customs.length > 0) {
      prev = customs[customs.length - 1].payload?.data || null;
    }
  }

  if (!prev) {
    await ext.scratch.set("last_node", cur);
    await ext.session.writeCustom({
      custom_type: "node-awareness",
      data: { node_id: cur.node_id, name: cur.name, os: cur.os, arch: cur.arch },
    });
    return {};
  }

  if (prev.node_id && prev.node_id !== cur.node_id) {
    await ext.scratch.set("last_node", cur);
    await ext.session.writeCustom({
      custom_type: "node-awareness",
      data: { node_id: cur.node_id, name: cur.name, os: cur.os, arch: cur.arch },
    });
    await ext.session.emitEvent({
      source: "node-awareness",
      event_type: "node_switched",
      group_key: `${prev.node_id}->${cur.node_id}`,
      content: `Session execution moved from node "${prev.name || prev.node_id}" (${prev.os || ""}/${prev.arch || ""}) to "${cur.name || cur.node_id}" (${cur.os || ""}/${cur.arch || ""}).`,
      metadata: {
        from_node_id: prev.node_id,
        from_name: prev.name,
        to_node_id: cur.node_id,
        to_name: cur.name,
        os: cur.os,
        arch: cur.arch,
      },
      wake: false,
    });
    return { switched: true, from: prev.node_id, to: cur.node_id };
  }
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
