async function handle(req) {
  if (req.method === "GET" && req.path === "/nodes") {
    const r = await ext.mygo.request("/cluster", { method: "GET" });
    if (!r.ok) return { status: r.status, body: r.body };
    const self = r.body.self;
    const peers = (r.body.peers || [])
      .filter((p) => !p.revoked && !p.expired && p.acl?.exec?.run)
      .map((p) => ({
        node_id: p.node_id,
        name: p.name,
        online: Boolean(p.online),
        os: p.os,
        arch: p.arch,
        is_self: false,
      }));
    return {
      status: 200,
      body: {
        self: {
          node_id: self.node_id,
          name: self.name,
          online: true,
          os: self.os,
          arch: self.arch,
          is_self: true,
        },
        peers,
      },
    };
  }

  if (req.method === "POST" && req.path === "/start") {
    const body = req.body || {};
    if (!body.session_id || !body.target_node) {
      return { status: 400, body: { error: "session_id and target_node are required" } };
    }
    const migrationId = `mig_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
    const reason = body.reason || "User requested graceful node handoff from WebUI.";
    await ext.session.emitEvent({
      session_id: body.session_id,
      source: "graceful-migration",
      event_type: "prepare",
      group_key: migrationId,
      content: `[Graceful Migration ${migrationId}] Please transfer your active workspace/state from "${ext.node.name || ext.node.node_id}" to target node "${body.target_node}". Reason: ${reason}. Once transferred, call await cluster.node("${ext.node.node_id}").ext.graceful_migration.complete("${migrationId}", { target_node: "${body.target_node}", summary: "..." }) inside codemode and finish your reply so execution automatically resumes on "${body.target_node}".`,
      metadata: {
        migration_id: migrationId,
        source_node_id: ext.node.node_id,
        target_node: body.target_node,
        reason,
      },
      wake: true,
    });
    return { status: 200, body: { started: true, migration_id: migrationId, target_node: body.target_node } };
  }

  return { status: 404, body: { error: "route not found" } };
}

module.exports = { handle };
