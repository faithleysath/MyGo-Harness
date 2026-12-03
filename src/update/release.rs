use std::{
    cmp::Ordering,
    collections::HashSet,
    io::{self, ErrorKind},
    net::{IpAddr, SocketAddr},
    path::Path,
    time::Duration,
};

use reqwest::{Client, Response, Url, header};
use semver::Version;
use serde::Deserialize;
use tokio::io::AsyncWriteExt;

const RELEASE_PAGE_LIMIT: usize = 16 * 1024 * 1024;
const CHECKSUM_LIMIT: usize = 1024 * 1024;
const ASSET_LIMIT: u64 = 512 * 1024 * 1024;
const MAX_PAGES: usize = 100;
const MAX_URL_LENGTH: usize = 16 * 1024;
const MAX_RELEASES_SUMMARY: usize = 15;
const MAX_BODY_BYTES: usize = 64 * 1024;

#[derive(Deserialize, Clone)]
struct Release {
    tag_name: String,
    #[serde(default)]
    name: Option<String>,
    draft: bool,
    prerelease: bool,
    #[serde(default)]
    published_at: Option<String>,
    #[serde(default)]
    html_url: Option<String>,
    #[serde(default)]
    body: Option<String>,
    assets: Vec<Asset>,
}

#[derive(Deserialize, Clone)]
struct Asset {
    name: String,
    browser_download_url: String,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct ReleaseSummary {
    pub tag_name: String,
    pub version: String,
    pub name: Option<String>,
    pub prerelease: bool,
    pub published_at: Option<String>,
    pub html_url: Option<String>,
    pub body: String,
    pub has_asset: bool,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct UpdateCheck {
    pub current_version: String,
    pub channel: String,
    pub checked_at: i64,
    pub update_available: bool,
    pub latest: Option<ReleaseSummary>,
    pub releases: Vec<ReleaseSummary>,
}

#[derive(Default)]
struct Clients {
    https: Option<Client>,
    loopback: Option<Client>,
}

impl Clients {
    fn client_for(&mut self, url: &Url) -> io::Result<&Client> {
        let (slot, loopback) = if url.scheme() == "http" {
            (&mut self.loopback, true)
        } else {
            (&mut self.https, false)
        };
        if slot.is_none() {
            *slot = Some(make_client(loopback)?);
        }
        Ok(slot.as_ref().unwrap())
    }

    async fn get(&mut self, mut url: Url, json: bool) -> io::Result<Response> {
        for redirects in 0..=10 {
            if !allowed_url(&url) {
                return Err(invalid("unsafe update URL"));
            }
            let client = self.client_for(&url)?;
            let mut request = client.get(url.clone());
            if json {
                request = request.header(header::ACCEPT, "application/vnd.github+json");
            }
            let response = request.send().await.map_err(request_error)?;
            if matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308) {
                if redirects == 10 {
                    return Err(invalid("too many update redirects"));
                }
                let location = response
                    .headers()
                    .get(header::LOCATION)
                    .and_then(|value| value.to_str().ok())
                    .ok_or_else(|| invalid("invalid update redirect"))?;
                let next = url
                    .join(location)
                    .map_err(|_| invalid("invalid update redirect"))?;
                if !allowed_next(&url, &next) {
                    return Err(invalid("unsafe update redirect"));
                }
                url = next;
                continue;
            }
            if !response.status().is_success() {
                return Err(io::Error::other(format!(
                    "update server returned HTTP {}",
                    response.status().as_u16()
                )));
            }
            return Ok(response);
        }
        unreachable!()
    }
}

fn make_client(loopback: bool) -> io::Result<Client> {
    // Do not allow DNS or an environment proxy to turn localhost HTTP into a remote request.
    let addresses = [
        SocketAddr::from(([127, 0, 0, 1], 0)),
        SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], 0)),
    ];
    let mut builder = Client::builder()
        .user_agent("mygo-updater")
        .referer(false)
        .connect_timeout(Duration::from_secs(15))
        .read_timeout(Duration::from_secs(30))
        .timeout(Duration::from_secs(300))
        .redirect(reqwest::redirect::Policy::none())
        .resolve_to_addrs("localhost", &addresses);
    if loopback {
        builder = builder.no_proxy();
    }
    builder.build().map_err(request_error)
}

fn allowed_url(url: &Url) -> bool {
    if url.as_str().len() > MAX_URL_LENGTH
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return false;
    }
    let Some(host) = url.host_str() else {
        return false;
    };
    match url.scheme() {
        "https" => true,
        "http" if host == "localhost" => true,
        "http" => host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .unwrap_or(host)
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback()),
        _ => false,
    }
}

fn allowed_next(previous: &Url, next: &Url) -> bool {
    allowed_url(next) && (previous.scheme() != "https" || next.scheme() == "https")
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

// Request errors can contain credentials or signed query strings. Never display them.
fn request_error(error: reqwest::Error) -> io::Error {
    if error.is_timeout() {
        io::Error::new(ErrorKind::TimedOut, "update request timed out")
    } else {
        io::Error::other("update request failed")
    }
}

fn parse_version(value: &str) -> Option<Version> {
    Version::parse(value.strip_prefix('v').unwrap_or(value)).ok()
}

fn page_url(url: &Url, page: usize) -> Url {
    let mut result = url.clone();
    let pairs: Vec<_> = url
        .query_pairs()
        .filter(|(key, _)| key != "page" && key != "per_page")
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    result
        .query_pairs_mut()
        .clear()
        .extend_pairs(pairs)
        .append_pair("per_page", "100")
        .append_pair("page", &page.to_string());
    result
}

fn next_link(response: &Response) -> io::Result<(bool, Option<Url>)> {
    let headers = response.headers().get_all(header::LINK);
    let mut had_link = false;
    let mut next = None;
    for value in &headers {
        had_link = true;
        let value = value
            .to_str()
            .map_err(|_| invalid("invalid release pagination header"))?;
        let (prefix, links) = value
            .split_once('<')
            .ok_or_else(|| invalid("invalid release pagination header"))?;
        if !prefix.trim().is_empty() {
            return Err(invalid("invalid release pagination header"));
        }
        for link in links.split('<') {
            let (target, parameters) = link
                .split_once('>')
                .ok_or_else(|| invalid("invalid release pagination header"))?;
            let is_next = parameters.split(';').any(|parameter| {
                let Some((name, value)) = parameter.trim().split_once('=') else {
                    return false;
                };
                name.trim().eq_ignore_ascii_case("rel")
                    && value
                        .trim()
                        .trim_end_matches(',')
                        .trim()
                        .trim_matches('"')
                        .split_ascii_whitespace()
                        .any(|rel| rel.eq_ignore_ascii_case("next"))
            });
            if is_next {
                if next.is_some() {
                    return Err(invalid("duplicate next release page"));
                }
                next = Some(
                    response
                        .url()
                        .join(target)
                        .map_err(|_| invalid("invalid next release page"))?,
                );
            }
        }
    }
    Ok((had_link, next))
}

fn check_length(response: &Response, limit: u64) -> io::Result<()> {
    if response
        .content_length()
        .is_some_and(|length| length > limit)
    {
        return Err(invalid("update response exceeds size limit"));
    }
    Ok(())
}

async fn read_limited(mut response: Response, limit: usize) -> io::Result<Vec<u8>> {
    check_length(&response, limit as u64)?;
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(request_error)? {
        if chunk.len() > limit.saturating_sub(body.len()) {
            return Err(invalid("update response exceeds size limit"));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn asset_url(release: &Release, name: &str, page: &Url) -> io::Result<Url> {
    let mut matching = release.assets.iter().filter(|asset| asset.name == name);
    let asset = matching
        .next()
        .ok_or_else(|| invalid("required release asset is missing"))?;
    if matching.next().is_some() {
        return Err(invalid("duplicate release asset"));
    }
    if asset.browser_download_url.trim().is_empty() {
        return Err(invalid("invalid release asset URL"));
    }
    let url = page
        .join(&asset.browser_download_url)
        .map_err(|_| invalid("invalid release asset URL"))?;
    if !allowed_next(page, &url) {
        return Err(invalid("unsafe release asset URL"));
    }
    Ok(url)
}

fn checksum(body: &[u8], asset: &str) -> io::Result<blake3::Hash> {
    let manifest = std::str::from_utf8(body).map_err(|_| invalid("invalid checksum manifest"))?;
    let mut expected = None;
    for line in manifest.lines() {
        if line.is_empty() {
            continue;
        }
        let (hex, name) = line
            .split_once("  ")
            .ok_or_else(|| invalid("invalid checksum manifest"))?;
        if name.is_empty() {
            return Err(invalid("invalid checksum manifest"));
        }
        let hash = blake3::Hash::from_hex(hex).map_err(|_| invalid("invalid checksum manifest"))?;
        if name == asset && expected.replace(hash).is_some() {
            return Err(invalid("duplicate asset checksum"));
        }
    }
    expected.ok_or_else(|| invalid("asset checksum is missing"))
}

fn truncate_utf8(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

fn sanitize_html_url(raw: Option<&str>) -> Option<String> {
    let url = Url::parse(raw?.trim()).ok()?;
    matches!(url.scheme(), "https" | "http").then(|| url.into())
}

async fn collect_releases(
    clients: &mut Clients,
    source: Url,
    channel: &str,
) -> io::Result<Vec<(Version, Release, Url)>> {
    if !allowed_url(&source) || source.query().is_some() {
        return Err(invalid("invalid update source URL"));
    }
    if channel != "stable" && channel != "prerelease" {
        return Err(invalid("invalid release channel"));
    }
    let mut url = page_url(&source, 1);
    let mut visited = HashSet::new();
    let mut pages = HashSet::new();
    let mut collected: Vec<(Version, Release, Url)> = Vec::new();
    let mut followed_link = false;

    for page_index in 1..=MAX_PAGES {
        if !allowed_url(&url) || !visited.insert(url.clone()) {
            return Err(invalid("unsafe or repeated release page"));
        }
        let response = clients.get(url, true).await?;
        let page = response.url().clone();
        let (had_link, next) = next_link(&response)?;
        let body = read_limited(response, RELEASE_PAGE_LIMIT).await?;
        let releases: Vec<Release> =
            serde_json::from_slice(&body).map_err(|_| invalid("invalid release list"))?;
        if releases.is_empty() && next.is_none() {
            break;
        }
        let full_page = releases.len() >= 100;
        if !pages.insert(blake3::hash(&body)) {
            // Simple mirrors sometimes ignore pagination; explicit Link cycles are errors.
            if followed_link || next.is_some() {
                return Err(invalid("repeated release page"));
            }
            break;
        }
        for release in releases {
            let Some(version) = parse_version(&release.tag_name) else {
                continue;
            };
            if release.draft
                || (channel == "stable" && (release.prerelease || !version.pre.is_empty()))
            {
                continue;
            }
            collected.push((version, release, page.clone()));
        }

        let next_url = if let Some(next) = next {
            followed_link = true;
            next
        } else if had_link || !full_page {
            break;
        } else {
            followed_link = false;
            let current_page = page
                .query_pairs()
                .find(|(key, _)| key == "page")
                .and_then(|(_, value)| value.parse::<usize>().ok())
                .unwrap_or(page_index);
            let next_page = current_page
                .checked_add(1)
                .ok_or_else(|| invalid("invalid release page number"))?;
            page_url(&page, next_page)
        };
        if !allowed_next(&page, &next_url) {
            return Err(invalid("unsafe next release page"));
        }
        url = next_url;
        if page_index == MAX_PAGES {
            return Err(invalid("too many release pages"));
        }
    }
    Ok(collected)
}

pub(crate) async fn check(
    sources: &[Url],
    channel: &str,
    current: &str,
    asset: Option<&str>,
) -> io::Result<UpdateCheck> {
    let current_ver = parse_version(current).ok_or_else(|| invalid("invalid current version"))?;
    let mut clients = Clients::default();
    let mut last_err = None;
    for (idx, source) in sources.iter().enumerate() {
        let result = tokio::time::timeout(
            Duration::from_secs(30),
            collect_releases(&mut clients, source.clone(), channel),
        )
        .await
        .map_err(|_| io::Error::new(ErrorKind::TimedOut, "update check timed out"))
        .and_then(|res| res);
        match result {
            Ok(mut items) => {
                items.sort_by(|a, b| b.0.cmp_precedence(&a.0));
                let mut seen_versions = HashSet::new();
                let mut summaries = Vec::new();
                for (version, release, _) in items {
                    let key = version.to_string();
                    if !seen_versions.insert(key.clone()) {
                        continue;
                    }
                    let has_asset = asset.is_some_and(|name| {
                        release.assets.iter().any(|a| a.name == name)
                            && release.assets.iter().any(|a| a.name == "BLAKE3SUMS")
                    });
                    summaries.push(ReleaseSummary {
                        tag_name: release.tag_name,
                        version: key,
                        name: release.name,
                        prerelease: release.prerelease || !version.pre.is_empty(),
                        published_at: release.published_at,
                        html_url: sanitize_html_url(release.html_url.as_deref()),
                        body: release
                            .body
                            .as_deref()
                            .map(|b| truncate_utf8(b.trim(), MAX_BODY_BYTES))
                            .unwrap_or_default(),
                        has_asset,
                    });
                    if summaries.len() >= MAX_RELEASES_SUMMARY {
                        break;
                    }
                }
                let latest = summaries.first().cloned();
                let update_available = latest.as_ref().is_some_and(|rel| {
                    parse_version(&rel.version)
                        .is_some_and(|v| v.cmp_precedence(&current_ver) == Ordering::Greater)
                });
                return Ok(UpdateCheck {
                    current_version: current.to_owned(),
                    channel: channel.to_owned(),
                    checked_at: chrono::Utc::now().timestamp_millis(),
                    update_available,
                    latest,
                    releases: summaries,
                });
            }
            Err(err) if err.kind() != ErrorKind::InvalidData && idx + 1 < sources.len() => {
                tracing::debug!(%source, %err, "update check source failed; trying fallback");
                last_err = Some(err);
            }
            Err(err) => return Err(err),
        }
    }
    Err(last_err.unwrap_or_else(|| invalid("no update sources configured")))
}

pub(crate) async fn download(
    sources: &[Url],
    channel: &str,
    current: &str,
    asset: &str,
    directory: &Path,
) -> io::Result<Option<(String, tempfile::NamedTempFile)>> {
    let mut clients = Clients::default();
    let mut last_err = None;
    for (idx, source) in sources.iter().enumerate() {
        let result = tokio::time::timeout(
            Duration::from_secs(900),
            download_inner(&mut clients, source.clone(), channel, current, asset, directory),
        )
        .await
        .map_err(|_| io::Error::new(ErrorKind::TimedOut, "update timed out"))
        .and_then(|res| res);
        match result {
            Ok(outcome) => return Ok(outcome),
            Err(err) if err.kind() != ErrorKind::InvalidData && idx + 1 < sources.len() => {
                eprintln!("update source {source} failed ({err}); trying fallback...");
                last_err = Some(err);
            }
            Err(err) => return Err(err),
        }
    }
    Err(last_err.unwrap_or_else(|| invalid("no update sources configured")))
}

async fn download_inner(
    clients: &mut Clients,
    source: Url,
    channel: &str,
    current: &str,
    asset: &str,
    directory: &Path,
) -> io::Result<Option<(String, tempfile::NamedTempFile)>> {
    if asset.is_empty() || asset == "BLAKE3SUMS" {
        return Err(invalid("invalid release asset name"));
    }
    let current = parse_version(current).ok_or_else(|| invalid("invalid current version"))?;
    let releases = collect_releases(clients, source, channel).await?;
    let mut selected: Option<(Version, Release, Url)> = None;
    for (version, release, page) in releases {
        if version.cmp_precedence(&current) != Ordering::Greater
            || selected
                .as_ref()
                .is_some_and(|(best, _, _)| version.cmp_precedence(best) != Ordering::Greater)
        {
            continue;
        }
        selected = Some((version, release, page));
    }

    let Some((_, release, page)) = selected else {
        return Ok(None);
    };
    let binary_url = asset_url(&release, asset, &page)?;
    let checksum_url = asset_url(&release, "BLAKE3SUMS", &page)?;
    let manifest = read_limited(clients.get(checksum_url, false).await?, CHECKSUM_LIMIT).await?;
    let expected = checksum(&manifest, asset)?;
    let mut response = clients.get(binary_url, false).await?;
    check_length(&response, ASSET_LIMIT)?;
    let temp = tempfile::NamedTempFile::new_in(directory)?;
    let file = tokio::fs::File::from_std(temp.reopen()?);
    let mut file = tokio::io::BufWriter::with_capacity(64 * 1024, file);
    let mut hash = blake3::Hasher::new();
    let mut size = 0_u64;
    while let Some(chunk) = response.chunk().await.map_err(request_error)? {
        size = size
            .checked_add(chunk.len() as u64)
            .filter(|size| *size <= ASSET_LIMIT)
            .ok_or_else(|| invalid("release asset exceeds size limit"))?;
        hash.update(&chunk);
        file.write_all(&chunk).await?;
    }
    file.flush().await?;
    drop(file);
    if hash.finalize() != expected {
        return Err(invalid("release asset checksum mismatch"));
    }
    Ok(Some((release.tag_name, temp)))
}
