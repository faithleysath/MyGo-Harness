use reqwest::Url;
use rusqlite::Connection;
use serde::{Deserialize, Serialize};
use std::{io, net::IpAddr};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReleaseSettings {
    pub release_channel: String,
    pub release_source: String,
}

impl ReleaseSettings {
    pub fn write(&self, tx: &mut crate::store::DbTx<'_>) -> rusqlite::Result<()> {
        let changed = tx.execute(
            "UPDATE local_node SET release_channel=?, release_source=? WHERE id=1",
            (&self.release_channel, &self.release_source),
        )?;
        if changed == 0 {
            return Err(rusqlite::Error::QueryReturnedNoRows);
        }
        Ok(())
    }

    pub fn read(conn: &Connection) -> rusqlite::Result<Self> {
        conn.query_row(
            "SELECT release_channel, release_source FROM local_node WHERE id=1",
            [],
            |row| {
                Ok(Self {
                    release_channel: row.get(0)?,
                    release_source: row.get(1)?,
                })
            },
        )
    }
}

fn repository(value: &str) -> bool {
    value.split_once('/').is_some_and(|(owner, repo)| {
        [owner, repo].into_iter().all(|part| {
            !part.is_empty()
                && part != "."
                && part != ".."
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        })
    })
}

fn parse_single_source(value: &str) -> io::Result<Url> {
    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected owner/repository or an HTTPS releases URL (HTTP is allowed on loopback)",
        )
    };
    if value.is_empty()
        || value.len() > 2048
        || value
            .chars()
            .any(|c| c.is_whitespace() || c.is_control() || c == '\\')
    {
        return Err(invalid());
    }
    let github = |repo: &str| {
        Url::parse(&format!("https://api.github.com/repos/{repo}/releases")).map_err(|_| invalid())
    };
    if repository(value) {
        return github(value);
    }
    let url = Url::parse(value).map_err(|_| invalid())?;
    let host = url.host_str().ok_or_else(invalid)?;
    let local = host == "localhost"
        || host
            .trim_matches(['[', ']'])
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if !(url.scheme() == "https" || (url.scheme() == "http" && local))
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid());
    }
    let path = url.path().trim_matches('/');
    if host == "github.com" && url.port().is_none() && repository(path) {
        return github(path);
    }
    Ok(url)
}

pub fn release_sources(value: &str) -> io::Result<Vec<Url>> {
    let raw = if value.is_empty() {
        env!("MYGO_DEFAULT_RELEASE_SOURCE")
    } else {
        value
    };
    let mut urls = Vec::new();
    for part in raw.split(',') {
        if urls.len() >= 8 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "too many release sources (maximum 8)",
            ));
        }
        let url = parse_single_source(part)?;
        if !urls.contains(&url) {
            urls.push(url);
        }
    }
    if urls.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "at least one release source is required",
        ));
    }
    Ok(urls)
}
