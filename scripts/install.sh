#!/bin/sh
# MyGo Harness installer for macOS and Linux.
# Usage:
#   curl -fsSL https://mygo.isok.dev/install.sh | sh
#
# Optional environment variables:
#   MYGO_RELEASE_SOURCE   Comma-separated GitHub "owner/repo", repo URL, or Releases API JSON URLs
#                         (default: https://mygo.isok.dev/releases/releases.json,faithleysath/MyGo-Harness)
#   MYGO_RELEASE_CHANNEL  "stable" (default) or "prerelease"
#   MYGO_SYSTEM           Set to 1 for system-wide install/service (requires root/sudo)
#   MYGO_NO_START         Set to 1 to skip service install/start after binary install
#   MYGO_NO_FIREWALL      Set to 1 to skip automatic Linux firewall rule for P2P UDP 26947-26949

set -eu

DEFAULT_SOURCE="https://mygo.isok.dev/releases/releases.json,faithleysath/MyGo-Harness"
RELEASE_SOURCE="${MYGO_RELEASE_SOURCE:-$DEFAULT_SOURCE}"
RELEASE_CHANNEL="${MYGO_RELEASE_CHANNEL:-stable}"
DEFAULT_P2P_PORT="26947"
DEFAULT_P2P_PORT_END="26949"
DEFAULT_P2P_RANGE="${DEFAULT_P2P_PORT}-${DEFAULT_P2P_PORT_END}"
DEFAULT_P2P_UFW_RANGE="${DEFAULT_P2P_PORT}:${DEFAULT_P2P_PORT_END}"

say() {
    printf '%s\n' "$*"
}

err() {
    printf 'error: %s\n' "$*" >&2
    exit 1
}

need_cmd() {
    command -v "$1" >/dev/null 2>&1 || err "required command not found: $1"
}

detect_target() {
    os="$(uname -s)"
    arch="$(uname -m)"
    case "$os" in
        Darwin)
            case "$arch" in
                arm64|aarch64) printf '%s' "aarch64-apple-darwin" ;;
                x86_64|amd64)  printf '%s' "x86_64-apple-darwin" ;;
                *) err "unsupported macOS architecture: $arch" ;;
            esac
            ;;
        Linux)
            case "$arch" in
                x86_64|amd64)  printf '%s' "x86_64-unknown-linux-gnu" ;;
                aarch64|arm64) printf '%s' "aarch64-unknown-linux-gnu" ;;
                *) err "unsupported Linux architecture: $arch" ;;
            esac
            ;;
        *)
            err "unsupported operating system: $os (Windows users should download the .zip from GitHub Releases)"
            ;;
    esac
}

resolve_api_url() {
    src="$1"
    case "$src" in
        http://*|https://*)
            trimmed="${src%/}"
            case "$trimmed" in
                https://github.com/*/*)
                    rest="${trimmed#https://github.com/}"
                    rest="${rest%.git}"
                    case "$rest" in
                        */*/*) printf '%s' "$trimmed" ;;
                        */*)   printf 'https://api.github.com/repos/%s/releases' "$rest" ;;
                        *)     err "invalid GitHub repository URL: $src" ;;
                    esac
                    ;;
                *)
                    printf '%s' "$trimmed"
                    ;;
            esac
            ;;
        */*)
            printf 'https://api.github.com/repos/%s/releases' "$src"
            ;;
        *)
            err "invalid MYGO_RELEASE_SOURCE: $src"
            ;;
    esac
}

download() {
    url="$1"
    dest="$2"
    accept="${3:-}"
    if command -v curl >/dev/null 2>&1; then
        if [ -n "$accept" ]; then
            curl -fsSL --connect-timeout 15 --max-time 300 -H "Accept: $accept" -H "User-Agent: mygo-installer" "$url" -o "$dest"
        else
            curl -fsSL --connect-timeout 15 --max-time 300 -H "User-Agent: mygo-installer" "$url" -o "$dest"
        fi
    elif command -v wget >/dev/null 2>&1; then
        if [ -n "$accept" ]; then
            wget -q --timeout=30 --header="Accept: $accept" --user-agent="mygo-installer" -O "$dest" "$url"
        else
            wget -q --timeout=30 --user-agent="mygo-installer" -O "$dest" "$url"
        fi
    else
        err "curl or wget is required to download MyGo Harness"
    fi
}

select_release() {
    releases_json="$1"
    asset_name="$2"
    channel="$3"
    if command -v python3 >/dev/null 2>&1; then
        python3 - "$releases_json" "$asset_name" "$channel" <<'PY'
import json
import re
import sys

path, asset_name, channel = sys.argv[1], sys.argv[2], sys.argv[3]
with open(path, "r", encoding="utf-8") as fh:
    releases = json.load(fh)
if isinstance(releases, dict):
    releases = [releases]
if not isinstance(releases, list):
    sys.exit("release API did not return a JSON array")

semver_re = re.compile(r"^v?(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$")

def pre_key(pre):
    if pre is None:
        return (1, ())
    parts = []
    for ident in pre.split("."):
        if ident.isdigit():
            parts.append((0, int(ident), ""))
        else:
            parts.append((1, 0, ident))
    return (0, tuple(parts))

best = None
for rel in releases:
    if not isinstance(rel, dict) or rel.get("draft"):
        continue
    tag = rel.get("tag_name") or ""
    m = semver_re.match(tag)
    if not m:
        continue
    major, minor, patch, pre = int(m.group(1)), int(m.group(2)), int(m.group(3)), m.group(4)
    is_pre = bool(rel.get("prerelease")) or (pre is not None)
    if channel == "stable" and is_pre:
        continue
    assets = rel.get("assets") or []
    by_name = {a.get("name"): a.get("browser_download_url") for a in assets if isinstance(a, dict)}
    bin_url = by_name.get(asset_name)
    if not bin_url:
        continue
    key = (major, minor, patch, pre_key(pre))
    if best is None or key > best[0]:
        best = (
            key,
            tag,
            bin_url,
            by_name.get("BLAKE3SUMS") or "",
            by_name.get("SHA256SUMS") or "",
        )

if best is None:
    sys.exit(f"no matching {channel} release found for {asset_name}")

print(best[1])
print(best[2])
print(best[3])
print(best[4])
PY
    else
        err "python3 is required to parse the GitHub Releases index"
    fi
}

lookup_checksum() {
    manifest="$1"
    filename="$2"
    awk -v target="$filename" '
        NF >= 2 {
            name = $0
            sub(/^[0-9a-fA-F]+[[:space:]]+/, "", name)
            if (name == target) {
                print tolower($1)
                count++
            }
        }
        END {
            if (count != 1) exit 1
        }
    ' "$manifest"
}

verify_checksum() {
    file="$1"
    asset_name="$2"
    b3_url="$3"
    sha_url="$4"
    tmpdir="$5"

    if [ -n "$b3_url" ] && command -v b3sum >/dev/null 2>&1; then
        manifest="$tmpdir/BLAKE3SUMS"
        download "$b3_url" "$manifest"
        expected="$(lookup_checksum "$manifest" "$asset_name")" || err "missing or duplicate BLAKE3SUMS entry for $asset_name"
        actual="$(b3sum "$file" | awk '{print tolower($1)}')"
        [ "$actual" = "$expected" ] || err "BLAKE3 checksum mismatch for $asset_name"
        say "Verified BLAKE3 checksum."
        return 0
    fi

    if [ -n "$sha_url" ]; then
        manifest="$tmpdir/SHA256SUMS"
        download "$sha_url" "$manifest"
        expected="$(lookup_checksum "$manifest" "$asset_name")" || err "missing or duplicate SHA256SUMS entry for $asset_name"
        if command -v sha256sum >/dev/null 2>&1; then
            actual="$(sha256sum "$file" | awk '{print tolower($1)}')"
        elif command -v shasum >/dev/null 2>&1; then
            actual="$(shasum -a 256 "$file" | awk '{print tolower($1)}')"
        else
            err "neither b3sum, sha256sum, nor shasum is available to verify download integrity"
        fi
        [ "$actual" = "$expected" ] || err "SHA256 checksum mismatch for $asset_name"
        say "Verified SHA256 checksum."
        return 0
    fi

    err "release does not provide a verifiable checksum manifest (need b3sum for BLAKE3SUMS or SHA256SUMS)"
}

configure_p2p_firewall() {
    target="$1"
    FIREWALL_STATUS="none"
    FIREWALL_TOOL=""
    FIREWALL_HINT=""

    case "$target" in
        *-unknown-linux-*) ;;
        *) return 0 ;;
    esac

    is_root=0
    if [ "$(id -u)" = "0" ]; then
        is_root=1
    fi

    if [ "$is_root" = "1" ] && [ "${MYGO_NO_FIREWALL:-0}" != "1" ]; then
        if command -v ufw >/dev/null 2>&1 && ufw status 2>/dev/null | grep -qi "status:[[:space:]]*active"; then
            if ufw allow "${DEFAULT_P2P_UFW_RANGE}/udp" comment "MyGo Harness P2P" >/dev/null 2>&1; then
                FIREWALL_STATUS="opened"
                FIREWALL_TOOL="ufw"
                return 0
            fi
            say "Warning: failed to add ufw rule for UDP ${DEFAULT_P2P_RANGE}." >&2
            FIREWALL_STATUS="hint"
            FIREWALL_HINT="sudo ufw allow ${DEFAULT_P2P_UFW_RANGE}/udp comment \"MyGo Harness P2P\""
            return 0
        fi
        if command -v firewall-cmd >/dev/null 2>&1 && firewall-cmd --state >/dev/null 2>&1; then
            if firewall-cmd --permanent --add-port="${DEFAULT_P2P_RANGE}/udp" >/dev/null 2>&1 \
                && firewall-cmd --reload >/dev/null 2>&1; then
                FIREWALL_STATUS="opened"
                FIREWALL_TOOL="firewalld"
                return 0
            fi
            say "Warning: failed to add firewalld rule for UDP ${DEFAULT_P2P_RANGE}." >&2
            FIREWALL_STATUS="hint"
            FIREWALL_HINT="sudo firewall-cmd --permanent --add-port=${DEFAULT_P2P_RANGE}/udp && sudo firewall-cmd --reload"
            return 0
        fi
        FIREWALL_STATUS="cloud_only"
        return 0
    fi

    FIREWALL_STATUS="hint"
    if command -v ufw >/dev/null 2>&1; then
        FIREWALL_HINT="sudo ufw allow ${DEFAULT_P2P_UFW_RANGE}/udp comment \"MyGo Harness P2P\""
    elif command -v firewall-cmd >/dev/null 2>&1; then
        FIREWALL_HINT="sudo firewall-cmd --permanent --add-port=${DEFAULT_P2P_RANGE}/udp && sudo firewall-cmd --reload"
    fi
}

main() {
    case "$RELEASE_CHANNEL" in
        stable|prerelease) ;;
        *) err "MYGO_RELEASE_CHANNEL must be 'stable' or 'prerelease'" ;;
    esac

    target="$(detect_target)"
    case "$target" in
        *-apple-darwin) asset_name="mygo-$target.dmg" ;;
        *)              asset_name="mygo-$target.tar.gz" ;;
    esac

    tmpdir="$(mktemp -d "${TMPDIR:-/tmp}/mygo-install.XXXXXX")"
    mount_dir=""
    cleanup() {
        if [ -n "$mount_dir" ] && [ -d "$mount_dir" ]; then
            hdiutil detach -quiet -force "$mount_dir" >/dev/null 2>&1 || true
        fi
        rm -rf "$tmpdir"
    }
    trap cleanup EXIT INT TERM

    say "Checking $RELEASE_CHANNEL release for $target..."
    releases_file="$tmpdir/releases.json"
    selection="$tmpdir/selection.txt"
    downloaded_file="$tmpdir/$asset_name"

    fetched=0
    old_ifs="$IFS"
    IFS=','
    for src in $RELEASE_SOURCE; do
        IFS="$old_ifs"
        [ -n "$src" ] || continue
        api_url="$(resolve_api_url "$src")"
        if ! download "$api_url" "$releases_file" "application/vnd.github+json"; then
            say "Warning: failed to fetch release metadata from $api_url; trying fallback..." >&2
            continue
        fi
        if ! select_release "$releases_file" "$asset_name" "$RELEASE_CHANNEL" > "$selection"; then
            say "Warning: no matching release in $api_url; trying fallback..." >&2
            continue
        fi
        tag="$(sed -n '1p' "$selection")"
        bin_url="$(sed -n '2p' "$selection")"
        b3_url="$(sed -n '3p' "$selection")"
        sha_url="$(sed -n '4p' "$selection")"
        say "Downloading MyGo Harness $tag ($asset_name)..."
        if ! download "$bin_url" "$downloaded_file"; then
            say "Warning: failed to download $bin_url; trying fallback..." >&2
            continue
        fi
        fetched=1
        break
    done
    IFS="$old_ifs"
    [ "$fetched" = "1" ] || err "failed to download MyGo Harness from all configured sources"

    verify_checksum "$downloaded_file" "$asset_name" "$b3_url" "$sha_url" "$tmpdir"

    case "$asset_name" in
        *.dmg)
            need_cmd hdiutil
            mount_dir="$tmpdir/mount"
            mkdir -p "$mount_dir"
            hdiutil attach -nobrowse -readonly -noverify -noautoopen -quiet -mountpoint "$mount_dir" "$downloaded_file"
            bin_file="$tmpdir/mygo"
            cp "$mount_dir/mygo" "$bin_file"
            hdiutil detach -quiet -force "$mount_dir" >/dev/null 2>&1 || true
            mount_dir=""
            ;;
        *.tar.gz)
            need_cmd tar
            extract_dir="$tmpdir/extract"
            mkdir -p "$extract_dir"
            tar -xzf "$downloaded_file" -C "$extract_dir" mygo
            bin_file="$extract_dir/mygo"
            [ -f "$bin_file" ] && [ ! -L "$bin_file" ] || err "release archive did not contain a regular mygo binary"
            ;;
        *)
            bin_file="$downloaded_file"
            ;;
    esac
    chmod 755 "$bin_file"

    set --
    install_dir="${HOME}/.local/bin"
    scope_suffix=""
    if [ "${MYGO_SYSTEM:-0}" = "1" ]; then
        set -- --system
        scope_suffix=" --system"
        install_dir="/usr/local/bin"
    fi

    "$bin_file" install "$@"
    installed_bin="$install_dir/mygo"
    if [ "${MYGO_NO_START:-0}" != "1" ]; then
        "$installed_bin" service "$@" install
        "$installed_bin" service "$@" restart
        "$installed_bin" service "$@" status || true
    fi

    configure_p2p_firewall "$target"

    case ":${PATH:-}:" in
        *":$install_dir:"*) ;;
        *)
            say ""
            say "Add $install_dir to your PATH to run 'mygo' directly:"
            say "  export PATH=\"$install_dir:\$PATH\""
            ;;
    esac

    say ""
    say "MyGo Harness $tag installed successfully."
    case "$FIREWALL_STATUS" in
        opened)
            say "Firewall: allowed UDP ${DEFAULT_P2P_RANGE} (IPv4/IPv6) via ${FIREWALL_TOOL} for P2P clustering and private STUN witness."
            say "Note: if this machine is behind a cloud security group, also allow inbound UDP ${DEFAULT_P2P_RANGE}."
            ;;
        hint)
            say "P2P clustering firewall (optional, recommended on public servers; default UDP ${DEFAULT_P2P_RANGE}):"
            if [ -n "$FIREWALL_HINT" ]; then
                say "  $FIREWALL_HINT"
            fi
            say "  (If behind a cloud security group, also allow inbound UDP ${DEFAULT_P2P_RANGE}.)"
            ;;
        cloud_only)
            say "Note: default P2P clustering & private STUN witness ports are UDP ${DEFAULT_P2P_RANGE} (allow inbound in cloud security group if public)."
            ;;
    esac
    say "Next steps:"
    if [ "${MYGO_NO_START:-0}" = "1" ]; then
        say "  mygo service install$scope_suffix && mygo service start$scope_suffix"
    fi
    if [ -n "$scope_suffix" ]; then
        say "  sudo mygo webui --system --no-open   # show a sign-in link for your browser"
    else
        case "$target" in
            *-apple-darwin)
                say "  mygo permissions      # one-click macOS permissions wizard (or Settings -> General in WebUI)"
                ;;
        esac
        say "  mygo webui            # open the WebUI and sign in automatically"
    fi
    say "  mygo service status$scope_suffix   # view service, WebUI and P2P port details"
    say "  mygo update$scope_suffix           # verify and install the latest release"
    say "  mygo uninstall$scope_suffix        # remove the service and executable"
}

main "$@"
