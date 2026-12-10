#!/usr/bin/env bash
# Render the Homebrew formula for wss-mux at a given tag.
#
# Usage: render-homebrew-formula.sh <ref-name> <repo> <source-commit>
#
# Pulls the Linux checksums from the GitHub release and emits a formula.
# The source commit pins the macOS build to the release workflow checkout.

set -euo pipefail

REF_NAME="${1:?ref name required (e.g., v0.5.1)}"
REPO="${2:?repo required (e.g., alternet-dev/wss-mux)}"
SOURCE_COMMIT="${3:?source commit required}"
if [[ ! $SOURCE_COMMIT =~ ^[0-9a-f]{40}$ ]]; then
  echo 'Expected a full source commit SHA.' >&2
  exit 1
fi
TAG_PATH=$(jq -rn --arg tag "$REF_NAME" '$tag | @uri')
# Quote the raw Git tag for Ruby and escape interpolation.
RUBY_TAG=$(jq -rn --arg tag "$REF_NAME" '$tag | @json | gsub("#(?=[{@$])"; "\\#")')
BASE_URL="https://github.com/${REPO}/releases/download/${TAG_PATH}"

fetch_sha() {
  local target="$1"
  local url="${BASE_URL}/wss-mux-${TAG_PATH}-${target}.tar.gz.sha256"
  local sha
  # The .sha256 file is `<sha>  <filename>`; emit just the sha.
  sha=$(curl --fail --silent --show-error --location "$url" | awk '{print $1}') || return 1
  if [[ ! $sha =~ ^[0-9a-fA-F]{64}$ ]]; then
    echo "Invalid SHA-256 checksum in $url." >&2
    return 1
  fi
  printf '%s\n' "$sha"
}

SHA_LINUX_X86=$(fetch_sha x86_64-unknown-linux-gnu)
SHA_LINUX_ARM=$(fetch_sha aarch64-unknown-linux-gnu)

cat <<EOF
class WssMux < Formula
  desc "WebSocket multiplexer for server-driven event fanout"
  homepage "https://github.com/${REPO}"
  license any_of: ["MIT", "Apache-2.0"]

  on_macos do
    url "https://github.com/${REPO}.git", tag: ${RUBY_TAG}, revision: "${SOURCE_COMMIT}"
    depends_on arch: :arm64
    depends_on "rust" => :build
  end

  on_linux do
    on_intel do
      url "${BASE_URL}/wss-mux-${TAG_PATH}-x86_64-unknown-linux-gnu.tar.gz"
      sha256 "${SHA_LINUX_X86}"
    end
    on_arm do
      url "${BASE_URL}/wss-mux-${TAG_PATH}-aarch64-unknown-linux-gnu.tar.gz"
      sha256 "${SHA_LINUX_ARM}"
    end
  end

  def install
    if OS.mac?
      system "cargo", "install", *std_cargo_args, "--bin", "wss-mux"
    else
      bin.install "wss-mux"
    end
    doc.install "README.md", "LICENSE-MIT", "LICENSE-APACHE"
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/wss-mux --version")
  end
end
EOF
