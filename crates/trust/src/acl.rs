use crate::{Error, Result};
use mygo_tools::CapPrimitive;
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapPrimitives {
    pub fs: bool,
    pub http: bool,
    pub proc: bool,
    pub mcp: bool,
    pub mygo_api: bool,
}

impl CapPrimitives {
    pub fn all() -> Self {
        Self {
            fs: true,
            http: true,
            proc: true,
            mcp: true,
            mygo_api: true,
        }
    }

    pub fn none() -> Self {
        Self::default()
    }

    pub fn allows(&self, prim: CapPrimitive) -> bool {
        match prim {
            CapPrimitive::Fs => self.fs,
            CapPrimitive::Http => self.http,
            CapPrimitive::Proc => self.proc,
            CapPrimitive::Mcp => self.mcp,
            CapPrimitive::MygoApi => self.mygo_api,
        }
    }

    pub fn intersect(&self, other: &Self) -> Self {
        Self {
            fs: self.fs && other.fs,
            http: self.http && other.http,
            proc: self.proc && other.proc,
            mcp: self.mcp && other.mcp,
            mygo_api: self.mygo_api && other.mygo_api,
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RemoteAccess {
    pub run_ai: bool,
    pub relay: bool,
    pub caps: CapPrimitives,
}

impl RemoteAccess {
    pub fn parse(list: &str) -> Result<Self> {
        let mut access = Self::default();
        for item in list.split(',') {
            match item.trim() {
                "fs" => access.caps.fs = true,
                "proc" => access.caps.proc = true,
                "http" => access.caps.http = true,
                "mcp" => access.caps.mcp = true,
                "mygo_api" => access.caps.mygo_api = true,
                "ai" => access.run_ai = true,
                "relay" => access.relay = true,
                _ => {
                    return Err(Error::bad(
                        "expected a comma-separated list of fs,proc,http,mcp,mygo_api,ai,relay",
                    ));
                }
            }
        }
        Ok(access)
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct LocalCapCeiling {
    pub allowed_provide: CapPrimitives,
    pub remote: RemoteAccess,
}

impl Default for LocalCapCeiling {
    fn default() -> Self {
        Self {
            allowed_provide: CapPrimitives::all(),
            remote: RemoteAccess::default(),
        }
    }
}

impl LocalCapCeiling {
    pub fn parse_deny_list(spec: &str) -> Result<CapPrimitives> {
        let mut allowed = CapPrimitives::all();
        for raw in spec.split(',') {
            let item = raw.trim().to_ascii_lowercase();
            if item.is_empty() {
                continue;
            }
            match item.as_str() {
                "fs" => allowed.fs = false,
                "http" => allowed.http = false,
                "proc" => allowed.proc = false,
                "mcp" => allowed.mcp = false,
                "mygo_api" | "mygo" => allowed.mygo_api = false,
                other => {
                    return Err(Error::bad(format!(
                        "unknown capability in --cap-deny: {other} (expected fs,http,proc,mcp,mygo_api)"
                    )));
                }
            }
        }
        Ok(allowed)
    }
}
