mod command;
pub mod files;
pub mod host_paths;
pub mod http;
pub mod live;
#[cfg(unix)]
pub mod mount;
pub mod outbound;
pub mod proc_cage;
#[cfg(unix)]
mod process;
pub mod stdio;
pub mod streams;
#[cfg(windows)]
mod windows;

pub use command::Command;
use mygo_foundation::{HostError, Reply, limits::BODY_LIMIT};
use serde_json::{Map, Value};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

const OUTPUT_LIMIT: usize = 1024 * 1024;
const DRAIN_GRACE: Duration = Duration::from_millis(250);

pub fn command_output(
    exit_code: Option<i64>,
    signal: Option<i32>,
    timed_out: bool,
    stdout: String,
    stderr: String,
    truncated: bool,
) -> Value {
    Value::Object(Map::from_iter([
        ("exit_code".into(), exit_code.into()),
        ("signal".into(), signal.into()),
        ("timed_out".into(), timed_out.into()),
        ("stdout".into(), stdout.into()),
        ("stderr".into(), stderr.into()),
        ("truncated".into(), truncated.into()),
    ]))
}

pub fn string<'a>(args: &'a Value, key: &str) -> Result<&'a str, String> {
    args[key]
        .as_str()
        .ok_or_else(|| format!("{key} must be a string"))
}

pub fn timeout(args: &Value) -> Result<Option<Duration>, String> {
    args.get("timeoutMs")
        .map(|v| {
            v.as_u64()
                .filter(|ms| *ms > 0 && *ms <= 9_007_199_254_740_991)
                .map(Duration::from_millis)
                .ok_or_else(|| "timeoutMs must be a positive safe integer".to_owned())
        })
        .transpose()
}

pub struct Environment {
    home: Option<PathBuf>,
    pub client: reqwest::Client,
}
impl Environment {
    pub fn new(client: reqwest::Client) -> Self {
        Self {
            home: std::env::home_dir().filter(|dir| dir.is_absolute()),
            client,
        }
    }
    pub fn home_dir(&self) -> Option<&Path> {
        self.home.as_deref()
    }
}
