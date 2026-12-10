use serde_json::Value;

use super::{Host, HostError, Reply, io};

/// Compile-time registry of host-native capabilities exposed via `cluster.node(target)`.
///
/// Platform-specific capabilities (e.g. desktop or future mobile bridges) attach here via
/// conditional compilation so unsupported targets never pull dead platform dependencies or options.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NativeCapability {
    Fs,
    Http,
    Proc,
    Mcp,
    Mygo,
    Ext,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct NativeCapMeta {
    pub cap: NativeCapability,
    pub namespace: &'static str,
    pub acl_key: &'static str,
    pub supported: bool,
}

pub(crate) const NATIVE_CAPABILITIES: &[NativeCapMeta] = &[
    NativeCapMeta {
        cap: NativeCapability::Fs,
        namespace: "fs",
        acl_key: "fs",
        supported: true,
    },
    NativeCapMeta {
        cap: NativeCapability::Http,
        namespace: "http",
        acl_key: "http",
        supported: true,
    },
    NativeCapMeta {
        cap: NativeCapability::Proc,
        namespace: "proc",
        acl_key: "proc",
        supported: cfg!(any(unix, windows)),
    },
    NativeCapMeta {
        cap: NativeCapability::Mcp,
        namespace: "mcp",
        acl_key: "mcp",
        supported: true,
    },
    NativeCapMeta {
        cap: NativeCapability::Mygo,
        namespace: "mygo",
        acl_key: "mygo",
        supported: true,
    },
    NativeCapMeta {
        cap: NativeCapability::Ext,
        namespace: "ext",
        acl_key: "ext",
        supported: true,
    },
];

pub(crate) fn resolve_op(op: &str) -> Option<NativeCapability> {
    if op.starts_with("fs.") {
        Some(NativeCapability::Fs)
    } else if op == "http.request" {
        Some(NativeCapability::Http)
    } else if op == "proc.exec" {
        Some(NativeCapability::Proc)
    } else if op.starts_with("mcp.") {
        Some(NativeCapability::Mcp)
    } else if op == "mygo.request" {
        Some(NativeCapability::Mygo)
    } else if op.starts_with("ext.") {
        Some(NativeCapability::Ext)
    } else {
        None
    }
}

pub(crate) fn is_supported(cap: NativeCapability) -> bool {
    NATIVE_CAPABILITIES
        .iter()
        .find(|meta| meta.cap == cap)
        .is_some_and(|meta| meta.supported)
}

#[allow(
    dead_code,
    reason = "retained for capability introspection and diagnostics across platform builds"
)]
pub(crate) fn supported_capabilities() -> Vec<(&'static str, &'static str)> {
    NATIVE_CAPABILITIES
        .iter()
        .filter(|meta| meta.supported)
        .map(|meta| (meta.namespace, meta.acl_key))
        .collect()
}

pub(crate) async fn dispatch_local(
    host: &Host,
    node_name: &str,
    cap: NativeCapability,
    op: &str,
    args: Value,
    data: Option<Vec<u8>>,
) -> Result<Reply, HostError> {
    if !is_supported(cap) {
        return Err(HostError::coded(
            "ENOTSUP",
            format!("native capability {op} is not supported on this platform"),
        ));
    }
    let permission = crate::cluster::gov::CapPrimitive::from_method(op)
        .ok_or_else(|| HostError::coded("EINVAL", "unknown capability"))?;
    let ctx = crate::delegation::current().map_err(|e| HostError::coded("EACCES", e.1))?;
    ctx.require_cap(permission)
        .map_err(|e| HostError::coded("EACCES", e.1))?;
    if permission == crate::cluster::gov::CapPrimitive::Proc {
        crate::delegation::require_proc_spawn(&host.app)
            .await
            .map_err(|e| HostError::coded("EACCES", e.1))?;
    }
    match cap {
        NativeCapability::Proc => io::execute_local_proc(host, node_name, &args, data).await,
        NativeCapability::Fs => io::execute_local_fs_cancellable(host, op, &args, data).await,
        NativeCapability::Mcp => io::execute_local_mcp_cancellable(host, node_name, op, args).await,
        NativeCapability::Http | NativeCapability::Mygo => {
            io::execute_local_request_cancellable(host, op, &args, data).await
        }
        NativeCapability::Ext => io::execute_local_ext_cancellable(host, op, &args).await,
    }
}
