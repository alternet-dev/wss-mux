#!/usr/bin/env bash
set -euo pipefail

die() {
  printf '%s\n' "$*" >&2
  exit 1
}

if [[ $# != 1 || $1 != v* || $1 == */* ]] || ! git check-ref-format "refs/tags/$1"; then
  die "Usage: $0 <v* release tag, e.g. v1.2.3 or v1.2.3-rc.1>"
fi
tag=$1
repo=alternet-dev/wss-mux
target=aarch64-apple-darwin
ref="refs/tags/$tag"

[[ $(uname -s) == Darwin ]] || die 'Run this script on the release Mac.'
root=$(git rev-parse --show-toplevel)
cd "$root"
status=$(git status --porcelain=v1 --untracked-files=all --ignore-submodules=none)
[[ -z $status ]] || die 'The worktree is dirty. Commit or remove local changes first.'
tag_commit=$(git rev-parse --verify "$ref^{commit}") || die "Fetch tag $tag first."
[[ $(git rev-parse HEAD) == "$tag_commit" ]] || die "HEAD does not match $tag. Check out the release tag."

local_tag=$(git rev-parse --verify "$ref")
remote_tag=$(git ls-remote --exit-code --refs "https://github.com/$repo.git" "$ref") || die "Could not read $tag on $repo. Make sure the tag was pushed."
[[ $remote_tag == "$local_tag"$'\t'"$ref" ]] || die "Local tag $tag differs from the tag on $repo."

release=$(gh release view "$tag" --repo "$repo" --json isDraft,assets \
  --jq '.isDraft, (.assets[] | select(.state == "uploaded").name)') || die "Wait for the hosted workflow to publish $tag, then retry."
[[ ${release%%$'\n'*} == false ]] || die "Wait for the hosted workflow to publish $tag, then retry."

has_asset() {
  grep -Fxq -- "$1" <<< "$release"
}

work_dir=$(mktemp -d "${TMPDIR:-/tmp}/wss-mux-macos.XXXXXX")
trap 'rm -rf "$work_dir"' EXIT
stage="wss-mux-$tag-$target"
tarball="$stage.tar.gz"
checksum="$tarball.sha256"

if has_asset "$tarball"; then
  cd "$work_dir"
  gh release download "$tag" --repo "$repo" --pattern "$tarball"
  if ! source_commit=$(tar -xOzf "$tarball" "$stage/SOURCE_COMMIT") || [[ $source_commit != "$tag_commit" ]]; then
    die "The published $tarball was not built from $tag_commit or has no source commit record."
  fi
else
  if has_asset "$checksum"; then
    die "The checksum exists without its tarball. Restore the matching tarball before retrying."
  fi
  cargo build --locked --release --target "$target" --target-dir "$work_dir/target" --bin wss-mux
  mkdir "$work_dir/$stage"
  cp "$work_dir/target/$target/release/wss-mux" README.md LICENSE-MIT LICENSE-APACHE "$work_dir/$stage/"
  printf '%s\n' "$tag_commit" > "$work_dir/$stage/SOURCE_COMMIT"
  cd "$work_dir"
  COPYFILE_DISABLE=1 tar -czf "$tarball" "$stage"
  gh release upload "$tag" "$tarball" --repo "$repo"
fi

checksum_line=$(shasum -a 256 "$tarball")
if has_asset "$checksum"; then
  gh release download "$tag" --repo "$repo" --pattern "$checksum"
  [[ $(cat "$checksum") == "$checksum_line" ]] || die "The published checksum does not match $tarball."
else
  printf '%s\n' "$checksum_line" > "$checksum"
  gh release upload "$tag" "$checksum" --repo "$repo"
fi
gh api "repos/$repo/dispatches" --silent \
  -f event_type=macos-release-uploaded -f "client_payload[tag]=$tag"
