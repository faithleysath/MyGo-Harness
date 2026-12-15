use crate::{Error, Result};
use mygo_tools::CapPrimitive;
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapPrimitives {
    pub fs: bool,
    pub http: bool,
    pub proc: bool,
    pub mcp: bool,
}

impl CapPrimitives {
    pub fn none() -> Self {
        Self::default()
    }

    pub fn allows(&self, prim: CapPrimitive) -> bool {
        match prim {
            CapPrimitive::Fs => self.fs,
            CapPrimitive::Http => self.http,
            CapPrimitive::Proc => self.proc,
            CapPrimitive::Mcp => self.mcp,
            CapPrimitive::MygoApi => false,
        }
    }

    pub fn parse(list: &str) -> Result<Self> {
        let mut access = Self::default();
        for item in list.split(',') {
            match item.trim() {
                "fs" => access.fs = true,
                "proc" => access.proc = true,
                "http" => access.http = true,
                "mcp" => access.mcp = true,
                _ => {
                    return Err(Error::bad(
                        "expected a comma-separated list of fs,proc,http,mcp",
                    ));
                }
            }
        }
        Ok(access)
    }
}
