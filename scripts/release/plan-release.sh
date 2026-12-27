#!/usr/bin/env bash
# Plan a release from the version files at the checked-out commit.
#
# Usage: plan-release.sh [--dry-run | --prepare-tag TAG | --create-tag TAG]
#
# Run from the repository root. The version in clients/typescript/package.json,
# Cargo.toml, and clients/rust/Cargo.toml must agree. The release tag is v<version>.
#
#   release=false  the tag already exists
#   release=true   the tag is new, or the original workflow run is retrying it
#
# --dry-run reports what a pull request merge would release. The tag job calls
# --prepare-tag under the version lock, uploads the run's record for the tag
# object, and calls --create-tag to verify the record and push that object.
#
# Environment:
#   GITHUB_REPOSITORY   identifies the public repository for artifact lookups
#   GITHUB_RUN_ID       identifies the run that stores the tag record
#   GITHUB_RUN_ATTEMPT  distinguishes a retry from the first attempt
#   GITHUB_SHA          must match the checkout when preparing or pushing a tag
#   RUNNER_TEMP         holds the marker that the tag job uploads
#   GITHUB_OUTPUT       receives the plan when set and is required to prepare a tag
#   GITHUB_STEP_SUMMARY  receives a short report when set

set -euo pipefail

mode=plan
case "$#:${1:-}" in
  0:) ;;
  1:--dry-run) mode=dry-run ;;
  2:--prepare-tag) mode=prepare ;;
  2:--create-tag) mode=tag ;;
  *)
    echo "Usage: plan-release.sh [--dry-run | --prepare-tag TAG | --create-tag TAG]" >&2
    exit 2
    ;;
esac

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
if [[ ( $mode == prepare || $mode == tag ) && ( $2 != "$tag" || ${GITHUB_SHA:-} != "$head_sha" ) ]]; then
  echo "The checked-out version or commit differs from the release plan." >&2
  exit 1
fi

read_remote_tag() {
  local listing peeled
  if ! listing="$(git ls-remote --tags origin "refs/tags/$tag" "refs/tags/$tag^{}")"; then
    echo "Cannot read tags from origin." >&2
    exit 1
  fi
  tag_ref="$(awk -v ref="refs/tags/$tag" '$2 == ref { print $1 }' <<< "$listing")"
  peeled="$(awk -v ref="refs/tags/$tag^{}" '$2 == ref { print $1 }' <<< "$listing")"
  tag_commit="${peeled:-$tag_ref}"
}

tag_recorded_by_run() {
  [[ -n ${GITHUB_RUN_ID:-} ]] || return 1
  local name="release-tag-$1" recorded
  # Artifact registration is scoped to the workflow run. This public lookup
  # keeps the plan and tag jobs on their existing token permissions.
  if ! recorded="$(curl --disable -fsS \
    "https://api.github.com/repos/${GITHUB_REPOSITORY:?}/actions/runs/$GITHUB_RUN_ID/artifacts?name=$name" |
    jq -r --arg name "$name" 'any(.artifacts[]; .name == $name and .expired == false)')"; then
    echo "Cannot verify the workflow record for tag $tag." >&2
    exit 1
  fi
  [[ $recorded == true ]]
}

plan_existing_tag() {
  if [[ $mode == tag && $tag_commit != "$head_sha" ]]; then
    echo "Tag $tag already exists at $tag_commit instead of $head_sha." >&2
    exit 1
  fi

  release=false
  reason="Tag $tag already exists at $tag_commit, so this run releases nothing."
  local observed_ref="$tag_ref"
  if [[ $tag_commit == "$head_sha" && $tag_ref != "$tag_commit" && $mode != dry-run ]] &&
     [[ $mode == tag || ${GITHUB_RUN_ATTEMPT:-1} =~ ^([2-9]|[1-9][0-9]+)$ ]] &&
     tag_recorded_by_run "$tag_ref"; then
    read_remote_tag
    if [[ $tag_ref != "$observed_ref" ]]; then
      echo "Tag $tag changed while verifying the release run." >&2
      exit 1
    fi
    release=true
    reason="Tag $tag belongs to this run. Publishing can resume."
  fi
}

read_remote_tag
if [[ $mode != dry-run ]]; then
  if [[ "$(git rev-parse --is-shallow-repository)" == true ]]; then
    echo "This checkout is shallow. Fetch the full history to check the commit against trunk." >&2
    exit 1
  fi
  git fetch --quiet --no-tags origin "+refs/heads/trunk:refs/remotes/origin/trunk"
  tip="$(git rev-parse refs/remotes/origin/trunk)"
  if ! git merge-base --is-ancestor "$head_sha" "$tip"; then
    echo "Commit $head_sha is not reachable from trunk. Release only commits that are on trunk." >&2
    exit 1
  fi
  if [[ -z $tag_ref && $head_sha != "$tip" ]]; then
    echo "Commit $head_sha is not the tip of trunk ($tip). Change a version file on the current tip of trunk to release it." >&2
    exit 1
  fi
fi

if [[ $mode == prepare ]]; then
  if [[ -z $tag_ref ]]; then
    # Only the object ID is recorded before the push. The random nonce keeps
    # the tag object unpredictable while the record is already public.
    nonce="$(od -An -N16 -tx1 /dev/urandom | tr -d '[:space:]')"
    git -c user.name='github-actions[bot]' \
        -c user.email='41898282+github-actions[bot]@users.noreply.github.com' \
        tag --annotate --message "Release tag nonce: $nonce" "$tag" "$head_sha"
    prepared="$(git rev-parse "refs/tags/$tag")"
    printf '%s\n' "$prepared" > "${RUNNER_TEMP:?}/release-tag-record"
    printf 'record_name=release-tag-%s\n' "$prepared" >> "${GITHUB_OUTPUT:?}"
  fi
  exit 0
fi

if [[ -n $tag_ref ]]; then
  plan_existing_tag
elif [[ $mode == tag ]]; then
  if ! prepared="$(git rev-parse --verify "refs/tags/$tag^{tag}" 2>/dev/null)" ||
     [[ "$(git rev-parse "$prepared^{}")" != "$head_sha" ]] ||
     ! tag_recorded_by_run "$prepared"; then
    echo "No verified workflow record for the prepared tag $tag at $head_sha." >&2
    exit 1
  fi
  if git push origin "$prepared:refs/tags/$tag"; then
    release=true
    reason="Created tag $tag for this run."
  else
    # Another writer may have created the tag after the remote lookup.
    read_remote_tag
    [[ -n $tag_ref ]] || exit 1
    plan_existing_tag
  fi
else
  release=true
  reason="Tag $tag does not exist. This commit is tagged and released."
  if [[ $mode == dry-run ]]; then
    reason="Tag $tag does not exist. Merging this commit to trunk tags and releases it."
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
