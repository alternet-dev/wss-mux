#!/usr/bin/env bash
# Plan a release from the version files at the checked-out commit.
#
# Usage: plan-release.sh [--dry-run]
#
# Run from the repository root. The version in clients/typescript/package.json,
# Cargo.toml, and clients/rust/Cargo.toml must agree. The release tag is v<version>.
#
#   release=false  the tag already exists on another commit
#   release=true   the tag does not exist, or it already points at this commit
#                  (a re-run resumes publishing)
#
# A release also requires this commit to be reachable from trunk and, when the
# tag does not exist yet, to be the tip of trunk. --dry-run skips both trunk
# checks so a pull request merge commit can report what a merge would release.
#
# Environment:
#   RELEASE_REMOTE       remote that holds the tags and trunk (default: origin)
#   RELEASE_BRANCH       branch that releases come from (default: trunk)
#   GITHUB_OUTPUT        receives version, tag, and release when set
#   GITHUB_STEP_SUMMARY  receives a short report when set

set -euo pipefail

dry_run=false
case "${1:-}" in
  "") ;;
  --dry-run) dry_run=true ;;
  *)
    echo "Usage: plan-release.sh [--dry-run]" >&2
    exit 2
    ;;
esac
if (( $# > 1 )); then
  echo "Usage: plan-release.sh [--dry-run]" >&2
  exit 2
fi

remote="${RELEASE_REMOTE:-origin}"
branch="${RELEASE_BRANCH:-trunk}"
sources=(clients/typescript/package.json Cargo.toml clients/rust/Cargo.toml)

read_version() {
  case "$1" in
    *.json) jq -r '.version // empty | strings' "$1" ;;
    *)
      # Read `version` from the [package] table only, not from a dependency.
      awk '
        /^\[/ { in_package = ($0 == "[package]"); next }
        in_package && match($0, /^version[ \t]*=[ \t]*"[^"]*"/) {
          value = substr($0, RSTART, RLENGTH)
          sub(/^[^"]*"/, "", value)
          sub(/"$/, "", value)
          print value
          exit
        }
      ' "$1"
      ;;
  esac
}

versions=()
for source in "${sources[@]}"; do
  if [[ ! -f $source ]]; then
    echo "Missing version source: $source" >&2
    exit 1
  fi
  versions+=("$(read_version "$source")")
done

for value in "${versions[@]}"; do
  if [[ $value != "${versions[0]}" ]]; then
    echo "Release versions disagree:" >&2
    for i in "${!sources[@]}"; do
      printf '  %s: %s\n' "${sources[i]}" "${versions[i]:-(missing)}" >&2
    done
    echo "Set every source to the same version, then push again." >&2
    exit 1
  fi
done

version="${versions[0]}"
number='(0|[1-9][0-9]*)'
if [[ ! $version =~ ^$number\.$number\.$number(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "'$version' is not a valid release version. Use MAJOR.MINOR.PATCH with an optional -prerelease suffix." >&2
  exit 1
fi
tag="v$version"
head_sha="$(git rev-parse HEAD)"

# A tag that cannot be read must stop the plan, not read as "no tag".
if ! listing="$(git ls-remote --tags "$remote" "refs/tags/$tag" "refs/tags/$tag^{}")"; then
  echo "Cannot read tags from $remote." >&2
  exit 1
fi
tag_ref="$(awk -v ref="refs/tags/$tag" '$2 == ref { print $1 }' <<< "$listing")"
tag_commit="$(awk -v ref="refs/tags/$tag^{}" '$2 == ref { print $1 }' <<< "$listing")"

require_trunk() {
  local need_tip="$1" tip
  if [[ "$(git rev-parse --is-shallow-repository)" == true ]]; then
    echo "This checkout is shallow. Fetch the full history to check the commit against $branch." >&2
    exit 1
  fi
  git fetch --quiet "$remote" "+refs/heads/$branch:refs/remotes/$remote/$branch"
  tip="$(git rev-parse "refs/remotes/$remote/$branch")"
  if ! git merge-base --is-ancestor "$head_sha" "$tip"; then
    echo "Commit $head_sha is not reachable from $branch. Release only commits that are on $branch." >&2
    exit 1
  fi
  if [[ $need_tip == true && $head_sha != "$tip" ]]; then
    echo "Commit $head_sha is not the tip of $branch ($tip). $branch moved on before the release was planned." >&2
    echo "Change a version file on the current tip of $branch to release it." >&2
    exit 1
  fi
}

if [[ -n $tag_ref && $tag_ref != "$head_sha" ]]; then
  release=false
  reason="Tag $tag already exists at ${tag_commit:-$tag_ref}, so this commit releases nothing."
elif [[ -n $tag_ref ]]; then
  $dry_run || require_trunk false
  release=true
  reason="Tag $tag already points at this commit. Its release resumes."
else
  $dry_run || require_trunk true
  release=true
  reason="Tag $tag does not exist. This commit is tagged and released."
  if $dry_run; then
    reason="Tag $tag does not exist. Merging this commit to $branch tags and releases it."
  fi
fi

echo "$reason"
echo "version=$version tag=$tag release=$release"
if [[ -n ${GITHUB_OUTPUT:-} ]]; then
  {
    echo "version=$version"
    echo "tag=$tag"
    echo "release=$release"
  } >> "$GITHUB_OUTPUT"
fi
if [[ -n ${GITHUB_STEP_SUMMARY:-} ]]; then
  {
    echo "### Release plan"
    echo
    echo "- Version: \`$version\`"
    echo "- Tag: \`$tag\`"
    echo "- Decision: \`release=$release\`. $reason"
  } >> "$GITHUB_STEP_SUMMARY"
fi
