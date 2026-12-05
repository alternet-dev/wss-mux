#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$root/target"
tmp=$(mktemp -d "$root/target/test-macos-release.XXXXXX")
trap 'rm -rf "$tmp"' EXIT

tag=${1:-v0.0.1-rc.1}
target=aarch64-apple-darwin
stage="wss-mux-$tag-$target"
export RELEASE_TEST_DIR="$tmp" RELEASE_TEST_TAG="$tag" RELEASE_TEST_STAGE="$stage"
export TMPDIR="$tmp"

mkdir "$tmp/bin" "$tmp/download"
git init -q "$tmp/source"
git init -q --bare "$tmp/remote.git"
cd "$tmp/source"
git config user.name 'Release Test'
git config user.email 'release-test@example.invalid'
git config url."file://$tmp/remote.git".insteadOf https://github.com/alternet-dev/wss-mux.git
touch README.md LICENSE-APACHE LICENSE-MIT
git add .
git -c commit.gpgsign=false commit -qm 'Release fixture'
git -c tag.gpgsign=false tag -a "$tag" -m 'Release fixture'
git push -q "$tmp/remote.git" "refs/tags/$tag"

cat > "$tmp/bin/uname" <<'EOF'
#!/usr/bin/env bash
printf 'Darwin\n'
EOF
cat > "$tmp/bin/cargo" <<'EOF'
#!/usr/bin/env bash
set -eu
[[ $* == 'build --locked --release --target aarch64-apple-darwin --target-dir '*'/target --bin wss-mux' ]]
mkdir -p "$7/aarch64-apple-darwin/release"
printf 'Apple Silicon executable\n' > "$7/aarch64-apple-darwin/release/wss-mux"
chmod +x "$7/aarch64-apple-darwin/release/wss-mux"
touch "$RELEASE_TEST_DIR/built"
EOF
cat > "$tmp/bin/gh" <<'EOF'
#!/usr/bin/env bash
set -eu
case "$1 $2" in
  'release view')
    [[ $3 == "$RELEASE_TEST_TAG" ]]
    printf 'false\n'
    if [[ $* == *'--json isDraft,assets '* ]]; then
      for asset in "$RELEASE_TEST_DIR/download/"*.gz*; do
        [[ ! -f $asset ]] || basename "$asset"
      done
    fi
    ;;
  'release download')
    [[ $3 == "$RELEASE_TEST_TAG" && $4 == --repo && $5 == alternet-dev/wss-mux && $6 == --pattern ]]
    [[ $7 == "$RELEASE_TEST_STAGE.tar.gz" || $7 == "$RELEASE_TEST_STAGE.tar.gz.sha256" ]]
    cp "$RELEASE_TEST_DIR/download/$7" .
    ;;
  'release upload')
    if [[ $* == *--clobber* ]]; then
      echo 'Release uploads must preserve published assets' >&2
      exit 1
    fi
    [[ $# == 6 && $3 == "$RELEASE_TEST_TAG" && $5 == --repo && $6 == alternet-dev/wss-mux ]]
    asset=$4
    [[ $asset == "$RELEASE_TEST_STAGE.tar.gz" || $asset == "$RELEASE_TEST_STAGE.tar.gz.sha256" ]]
    [[ ! -e "$RELEASE_TEST_DIR/download/$asset" ]]
    if [[ $asset == *.sha256 && -e "$RELEASE_TEST_DIR/fail-checksum" ]]; then
      exit 1
    fi
    cp "$asset" "$RELEASE_TEST_DIR/download/"
    ;;
  'api repos/alternet-dev/wss-mux/dispatches')
    [[ $* == "api repos/alternet-dev/wss-mux/dispatches --silent -f event_type=macos-release-uploaded -f client_payload[tag]=$RELEASE_TEST_TAG" ]]
    test -f "$RELEASE_TEST_DIR/download/$RELEASE_TEST_STAGE.tar.gz.sha256"
    test ! -e "$RELEASE_TEST_DIR/fail-dispatch"
    touch "$RELEASE_TEST_DIR/dispatched"
    ;;
  *) exit 1 ;;
esac
EOF
chmod +x "$tmp/bin/"*
export PATH="$tmp/bin:$PATH"

expect_refusal() {
  if bash "$root/scripts/release/upload-macos.sh" "$tag" > "$tmp/refusal" 2>&1; then
    echo "Expected release script to refuse: $1" >&2
    exit 1
  fi
  cat "$tmp/refusal"
  grep -Fq "$1" "$tmp/refusal"
  test ! -e "$tmp/built"
}

touch untracked
expect_refusal 'worktree is dirty'
rm untracked
git -c commit.gpgsign=false commit -qm 'After release' --allow-empty
expect_refusal 'HEAD does not match'
git checkout -q --detach "$tag"
git -c tag.gpgsign=false tag -fa "$tag" -m 'Different local annotation' >/dev/null
expect_refusal 'differs from the tag on'
git fetch -q --force "$tmp/remote.git" "refs/tags/$tag:refs/tags/$tag"

upload() {
  bash "$root/scripts/release/upload-macos.sh" "$tag"
}

touch "$tmp/fail-checksum"
if upload; then
  echo 'Expected the checksum upload to fail' >&2
  exit 1
fi
test -f "$tmp/built"
test -f "$tmp/download/$stage.tar.gz"
test ! -e "$tmp/dispatched"
cp "$tmp/download/$stage.tar.gz" "$tmp/original.tar.gz"
rm "$tmp/built" "$tmp/fail-checksum"

touch "$tmp/fail-dispatch"
if upload; then
  echo 'Expected the dispatch to fail' >&2
  exit 1
fi
test ! -e "$tmp/built"
test -f "$tmp/download/$stage.tar.gz.sha256"
test ! -e "$tmp/dispatched"
cp "$tmp/download/$stage.tar.gz.sha256" "$tmp/original.sha256"
rm "$tmp/fail-dispatch"

upload
test ! -e "$tmp/built"
test -f "$tmp/dispatched"
cmp "$tmp/original.tar.gz" "$tmp/download/$stage.tar.gz"
cmp "$tmp/original.sha256" "$tmp/download/$stage.tar.gz.sha256"

rm "$tmp/dispatched"
printf 'bad checksum\n' > "$tmp/download/$stage.tar.gz.sha256"
expect_refusal 'checksum does not match'
test ! -e "$tmp/dispatched"
cp "$tmp/original.sha256" "$tmp/download/$stage.tar.gz.sha256"

rm "$tmp/download/$stage.tar.gz"
expect_refusal 'checksum exists without its tarball'
test ! -e "$tmp/dispatched"
cp "$tmp/original.tar.gz" "$tmp/download/$stage.tar.gz"

cd "$tmp/download"
shasum -a 256 -c "$stage.tar.gz.sha256"
tar -xzf "$stage.tar.gz"
test -x "$stage/wss-mux"
test -f "$stage/README.md"
test -f "$stage/LICENSE-APACHE"
test -f "$stage/LICENSE-MIT"
test "$(cat "$stage/SOURCE_COMMIT")" = "$(git -C "$tmp/source" rev-parse HEAD)"

cd "$tmp/source"
# Both refs now agree on a different commit, while the original assets remain published.
git -c commit.gpgsign=false commit -qm 'Move the release' --allow-empty
git -c tag.gpgsign=false tag -fa "$tag" -m 'Moved release fixture' >/dev/null
git -C "$tmp/remote.git" fetch -q "$tmp/source" "refs/tags/$tag"
git -C "$tmp/remote.git" update-ref "refs/tags/$tag" FETCH_HEAD
expect_refusal 'was not built from'
test ! -e "$tmp/dispatched"
cmp "$tmp/original.tar.gz" "$tmp/download/$stage.tar.gz"
cmp "$tmp/original.sha256" "$tmp/download/$stage.tar.gz.sha256"
