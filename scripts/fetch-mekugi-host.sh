#!/usr/bin/env bash
set -euo pipefail

# Fetch (or build as fallback) codex-code-mode-host and its SOURCE_REVISION from
# mekugi-harness/mekugi. Supports:
#   - Release tags (e.g. v0.7.0): direct download from GitHub Releases (no auth needed)
#   - Branches (e.g. main) or commit SHAs:
#       1. Fast path: latest successful release.yml CI artifact (when a GitHub token
#          with actions:read on MEKUGI_REPO is available via GITHUB_TOKEN, GH_TOKEN,
#          /run/secrets/GITHUB_TOKEN, or gh auth token)
#       2. Fallback: shallow clone at the requested ref and build codex-code-mode-host
#          from source via Cargo.

MEKUGI_REPO="${MEKUGI_REPO:-mekugi-harness/mekugi}"
MEKUGI_VERSION="${MEKUGI_VERSION:-pinned}"
ARCH="${TARGETARCH:-}"
BIN_OUT=""
REV_OUT=""
CARGO_BIN="${CARGO_BIN:-}"

usage() {
  cat <<'EOF'
Usage: fetch-mekugi-host.sh --bin-out <path> --rev-out <path> [options]

Options:
  --repo <owner/repo>     GitHub repo (default: mekugi-harness/mekugi)
  --version <ref>         pinned (Cargo.toml), release tag, branch, or commit SHA
  --arch <amd64|arm64>    Target Linux architecture (auto-detected if omitted)
  --bin-out <path>        Destination path for codex-code-mode-host binary
  --rev-out <path>        Destination path for SOURCE_REVISION file
  --cargo <path>          Optional cargo binary path for source-build fallback
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --repo) MEKUGI_REPO="${2:?--repo requires owner/repo}"; shift 2 ;;
    --version) MEKUGI_VERSION="${2:?--version requires a tag, branch, or SHA}"; shift 2 ;;
    --arch) ARCH="${2:?--arch requires amd64 or arm64}"; shift 2 ;;
    --bin-out) BIN_OUT="${2:?--bin-out requires a path}"; shift 2 ;;
    --rev-out) REV_OUT="${2:?--rev-out requires a path}"; shift 2 ;;
    --cargo) CARGO_BIN="${2:?--cargo requires a path}"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

# Keep host execution and the MCP extension on the same answer compiler.
if [[ "$MEKUGI_VERSION" == pinned ]]; then
  manifest="$(dirname "${BASH_SOURCE[0]}")/../Cargo.toml"
  MEKUGI_VERSION=$(sed -nE 's/^codex-code-mode *=.*rev *= *"([a-f0-9]{40})".*/\1/p' "$manifest")
  if [[ ! "$MEKUGI_VERSION" =~ ^[a-f0-9]{40}$ ]]; then
    echo "Missing codex-code-mode revision in $manifest" >&2
    exit 1
  fi
fi

if [[ -z "$BIN_OUT" || -z "$REV_OUT" ]]; then
  echo "Error: --bin-out and --rev-out are required." >&2
  usage >&2
  exit 2
fi

detect_arch() {
  case "$(uname -m)" in
    x86_64|amd64) echo "amd64" ;;
    aarch64|arm64) echo "arm64" ;;
    *) echo "Unsupported architecture: $(uname -m)" >&2; exit 1 ;;
  esac
}

ARCH="${ARCH:-$(detect_arch)}"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

mkdir -p "$(dirname "$BIN_OUT")" "$(dirname "$REV_OUT")"

install_result() {
  local bin_src="$1"
  local rev_val="$2"
  if [[ "$MEKUGI_VERSION" =~ ^[a-f0-9]{40}$ && "$rev_val" != "$MEKUGI_VERSION" ]]; then
    echo "Expected host $MEKUGI_VERSION, got $rev_val" >&2
    exit 1
  fi
  install -m 0755 "$bin_src" "$BIN_OUT"
  printf '%s\n' "$rev_val" > "$REV_OUT"
  chmod 0644 "$REV_OUT"
  "$BIN_OUT" --help >/dev/null
  echo "Installed codex-code-mode-host (ref=${MEKUGI_VERSION}, rev=${rev_val}, linux/${ARCH})"
}

try_release_download() {
  local url="https://github.com/${MEKUGI_REPO}/releases/download/${MEKUGI_VERSION}/mekugi-native_linux_${ARCH}.tar.gz"
  local tarball="${TMP_DIR}/release.tar.gz"
  local http_code
  http_code="$(curl -sSL -o "$tarball" -w '%{http_code}' "$url" || true)"
  if [[ "$http_code" != "200" ]]; then
    return 1
  fi
  mkdir -p "${TMP_DIR}/rel"
  tar -xzf "$tarball" -C "${TMP_DIR}/rel" codex-code-mode-host SOURCE_REVISION
  local rev
  rev="$(tr -d '[:space:]' < "${TMP_DIR}/rel/SOURCE_REVISION")"
  install_result "${TMP_DIR}/rel/codex-code-mode-host" "$rev"
  return 0
}

resolve_github_token() {
  if [[ -n "${GITHUB_TOKEN:-}" ]]; then
    printf '%s' "$GITHUB_TOKEN"
    return 0
  fi
  if [[ -n "${GH_TOKEN:-}" ]]; then
    printf '%s' "$GH_TOKEN"
    return 0
  fi
  if [[ -s /run/secrets/GITHUB_TOKEN ]]; then
    tr -d '\r\n' < /run/secrets/GITHUB_TOKEN
    return 0
  fi
  if command -v gh >/dev/null 2>&1; then
    gh auth token 2>/dev/null || true
    return 0
  fi
  return 0
}

try_ci_artifact_download() {
  local token
  token="$(resolve_github_token)"
  if [[ -z "$token" ]]; then
    echo "No GitHub token available for CI artifact download; will fall back to source build." >&2
    return 1
  fi
  if ! command -v jq >/dev/null 2>&1 || ! command -v unzip >/dev/null 2>&1; then
    echo "jq or unzip missing; skipping CI artifact fast path." >&2
    return 1
  fi

  local runs_url
  if [[ "$MEKUGI_VERSION" =~ ^[0-9a-fA-F]{7,40}$ ]]; then
    runs_url="https://api.github.com/repos/${MEKUGI_REPO}/actions/workflows/release.yml/runs?head_sha=${MEKUGI_VERSION}&status=success&per_page=5"
  else
    runs_url="https://api.github.com/repos/${MEKUGI_REPO}/actions/workflows/release.yml/runs?branch=${MEKUGI_VERSION}&status=success&per_page=5"
  fi

  local runs_json
  runs_json="$(curl -fsSL \
    -H "Accept: application/vnd.github+json" \
    -H "Authorization: Bearer ${token}" \
    "$runs_url" 2>/dev/null || true)"
  if [[ -z "$runs_json" ]]; then
    return 1
  fi

  local run_id head_sha
  while IFS=$'\t' read -r run_id head_sha; do
    [[ -n "$run_id" ]] || continue
    local artifacts_json
    artifacts_json="$(curl -fsSL \
      -H "Accept: application/vnd.github+json" \
      -H "Authorization: Bearer ${token}" \
      "https://api.github.com/repos/${MEKUGI_REPO}/actions/runs/${run_id}/artifacts" 2>/dev/null || true)"
    [[ -n "$artifacts_json" ]] || continue

    local dl_url
    dl_url="$(jq -r --arg pfx "mekugi_linux_${ARCH}" \
      '.artifacts[] | select(.expired == false and (.name == $pfx or (.name | startswith($pfx + "-")))) | .archive_download_url' \
      <<< "$artifacts_json" | head -n 1)"
    [[ -n "$dl_url" && "$dl_url" != "null" ]] || continue

    echo "Downloading codex-code-mode-host CI artifact from ${MEKUGI_REPO} run ${run_id} (${head_sha:0:12}, linux/${ARCH})..."
    local zip_path="${TMP_DIR}/artifact.zip"
    if ! curl -fsSL -H "Authorization: Bearer ${token}" -o "$zip_path" "$dl_url" 2>/dev/null; then
      echo "CI artifact download unauthorized or failed for run ${run_id}; falling back." >&2
      return 1
    fi

    mkdir -p "${TMP_DIR}/art" "${TMP_DIR}/extract"
    unzip -q "$zip_path" -d "${TMP_DIR}/art"
    if [[ -f "${TMP_DIR}/art/mekugi-native_linux_${ARCH}.tar.gz" ]]; then
      tar -xzf "${TMP_DIR}/art/mekugi-native_linux_${ARCH}.tar.gz" -C "${TMP_DIR}/extract" codex-code-mode-host SOURCE_REVISION
      local rev
      rev="$(tr -d '[:space:]' < "${TMP_DIR}/extract/SOURCE_REVISION")"
      install_result "${TMP_DIR}/extract/codex-code-mode-host" "${rev:-$head_sha}"
      return 0
    elif [[ -f "${TMP_DIR}/art/mekugi_linux_${ARCH}.tar.gz" ]]; then
      tar -xzf "${TMP_DIR}/art/mekugi_linux_${ARCH}.tar.gz" -C "${TMP_DIR}/extract" codex-code-mode-host
      install_result "${TMP_DIR}/extract/codex-code-mode-host" "$head_sha"
      return 0
    fi
  done < <(jq -r '.workflow_runs[]? | "\(.id)\t\(.head_sha)"' <<< "$runs_json")

  return 1
}

build_from_source() {
  local cargo_cmd="${CARGO_BIN:-$(command -v cargo || true)}"
  if [[ -z "$cargo_cmd" ]]; then
    echo "Error: could not download codex-code-mode-host for '${MEKUGI_VERSION}' and cargo is not available for source build." >&2
    exit 1
  fi
  if ! command -v git >/dev/null 2>&1; then
    echo "Error: git is required to build codex-code-mode-host from source for '${MEKUGI_VERSION}'." >&2
    exit 1
  fi

  local repo_dir="${TMP_DIR}/mekugi-src"
  echo "Cloning ${MEKUGI_REPO}@${MEKUGI_VERSION} to build codex-code-mode-host from source..."
  if [[ "$MEKUGI_VERSION" =~ ^[0-9a-fA-F]{7,40}$ ]]; then
    git init -q "$repo_dir"
    git -C "$repo_dir" remote add origin "https://github.com/${MEKUGI_REPO}.git"
    git -C "$repo_dir" fetch --depth 1 origin "$MEKUGI_VERSION"
    git -C "$repo_dir" checkout --detach FETCH_HEAD
  else
    git clone --depth 1 --branch "$MEKUGI_VERSION" "https://github.com/${MEKUGI_REPO}.git" "$repo_dir"
  fi

  local rev
  rev="$(git -C "$repo_dir" rev-parse HEAD)"
  export CARGO_NET_GIT_FETCH_WITH_CLI=true
  export RUSTUP_AUTO_INSTALL=1
  local target_dir="${MEKUGI_CARGO_TARGET_DIR:-${repo_dir}/codex-rs/target}"
  echo "Building codex-code-mode-host from ${MEKUGI_REPO}@${rev:0:12}..."
  # The pinned V8 fork uses Codex release assets, not denoland's defaults.
  # Use the checkout's resolver to verify both artifacts against its manifest.
  CODEX_REPO_ROOT="$repo_dir" PYTHONPATH="$repo_dir/scripts" \
    python3 - "$cargo_cmd" "$target_dir" <<'PY'
import os
import subprocess
import sys
from pathlib import Path

from codex_package.targets import TARGET_SPECS
from codex_package.v8 import resolve_codex_v8_cargo_env

cargo, target_dir = sys.argv[1:]
host = subprocess.check_output(["rustc", "--print", "host-tuple"], text=True).strip()
cache = Path(target_dir) / "v8-artifacts"
os.environ.update(resolve_codex_v8_cargo_env(TARGET_SPECS[host], cache_root=cache))
os.execlp(cargo, cargo, "build", "--release", "--locked",
          "--manifest-path", os.environ["CODEX_REPO_ROOT"] + "/codex-rs/Cargo.toml",
          "--target-dir", target_dir, "-p", "codex-code-mode-host")
PY
  install_result "${target_dir}/release/codex-code-mode-host" "$rev"
}

echo "Resolving codex-code-mode-host (${MEKUGI_REPO}@${MEKUGI_VERSION}, linux/${ARCH})..."
if try_release_download; then
  exit 0
fi
if try_ci_artifact_download; then
  exit 0
fi
build_from_source
