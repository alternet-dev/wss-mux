#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$root/target"
tmp=$(mktemp -d "$root/target/test-homebrew-tap.XXXXXX")
trap 'rm -rf "$tmp"' EXIT
workflow="$root/.github/workflows/homebrew-tap.yml"
release_workflow="$root/.github/workflows/release.yml"

ruby -ryaml - "$workflow" "$tmp" "$release_workflow" <<'RUBY'
workflow = YAML.load_file(ARGV[0])
steps = workflow.fetch("jobs").fetch("homebrew-tap").fetch("steps")
source = steps.find { |step| step.dig("with", "path") == "source" }
unless source && source.dig("with", "ref") == '${{ github.sha }}' &&
       source.dig("with", "persist-credentials") == false
  abort "Check out the workflow commit without persisted credentials"
end

def step_index(steps, name)
  steps.index { |step| step["name"] == name } || abort("Missing workflow step: #{name}")
end

checks = ["Validate tag", "Verify published release assets", "Verify macOS source commit", "Render formula"]
positions = checks.map { |name| step_index(steps, name) }
token = step_index(steps, "Mint tap-write token")
tap = step_index(steps, "Checkout tap")
unless positions == positions.sort && positions.last < token && token < tap &&
       steps.fetch(tap).dig("with", "fetch-depth") == 0
  abort "Validate and render the release before granting tap access"
end

steps_to_run = checks.zip(%w[validate verify provenance render])
steps_to_run << ["Commit + push to tap", "publish"]
steps_to_run.each do |name, file|
  step = steps.fetch(step_index(steps, name))
  File.write(File.join(ARGV[1], "#{file}.sh"), step.fetch("run"))
end

events = workflow.fetch("on") { workflow.fetch(true) }
unless events.fetch("repository_dispatch").fetch("types").include?("linux-release-uploaded")
  abort "Listen for the Linux publisher's dispatch"
end
release_steps = YAML.load_file(ARGV[2]).fetch("jobs").fetch("github-release").fetch("steps")
publish = step_index(release_steps, "Create or update GitHub Release")
notify = step_index(release_steps, "Notify Homebrew tap")
abort "Notify Homebrew after publishing the Linux assets" unless notify > publish
File.write(File.join(ARGV[1], "notify.sh"), release_steps.fetch(notify).fetch("run"))
RUBY

REF_NAME=v1.2 bash "$tmp/validate.sh"
if REF_NAME=v1.2/other bash "$tmp/validate.sh"; then
  echo 'Expected a tag outside the hosted release pattern to fail' >&2
  exit 1
fi

cd "$tmp"
export REPO=alternet-dev/wss-mux RUNNER_TEMP="$tmp"
mkdir -p bin source/scripts/release tap/Formula
git init -q tap
git -C tap config commit.gpgsign false
git -C tap -c user.name=Fixture -c user.email=fixture@example.invalid \
  commit -qm 'Initialize tap' --allow-empty
REAL_GIT=$(command -v git)
export REAL_GIT
cp "$root/scripts/release/render-homebrew-formula.sh" source/scripts/release/
cat > bin/git <<'MOCK'
#!/usr/bin/env bash
set -eu
if [[ $# == 1 && $1 == push ]]; then
  printf 'push\n' >> "$RUNNER_TEMP/pushes"
else
  exec "$REAL_GIT" "$@"
fi
MOCK
cat > bin/gh <<'MOCK'
#!/usr/bin/env bash
set -eu
if [[ $1 == api ]]; then
  [[ $* == "api repos/$REPO/dispatches --silent -f event_type=linux-release-uploaded -f client_payload[tag]=$REF_NAME" ]]
  touch "$RUNNER_TEMP/linux-dispatched"
  exit 0
fi
if [[ $1 == release && $2 == download ]]; then
  [[ $* == "release download $REF_NAME --repo $REPO --pattern wss-mux-$REF_NAME-aarch64-apple-darwin.tar.gz --output -" ]]
  cat "$RUNNER_TEMP/macos.tar.gz"
  exit 0
fi
[[ $* == "release view $REF_NAME --repo $REPO --json tagName,isDraft,assets" ]]
if [[ ${FIXTURE_RELEASE:-complete} == absent ]]; then
  exit 1
fi
jq -n --arg tag "$REF_NAME" --arg state "${FIXTURE_RELEASE:-complete}" '
  { tagName: (if $state == "mismatched" then "v0.1.0" else $tag end),
    isDraft: ($state == "draft"),
    assets: [
      ("aarch64-apple-darwin", "x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu") as $target |
      (".tar.gz", ".tar.gz.sha256") as $suffix |
      select($state != "missing" or $target != "aarch64-apple-darwin" or $suffix != ".tar.gz.sha256") |
      select($state != "linux-missing" or $target != "x86_64-unknown-linux-gnu") |
      { name: "wss-mux-\($tag)-\($target)\($suffix)",
        state: (if $state == "incomplete" and $target == "x86_64-unknown-linux-gnu" then "starter" else "uploaded" end) }
    ]
  }'
MOCK
cat > bin/curl <<'MOCK'
#!/usr/bin/env bash
set -eu
[[ $5 == "https://github.com/$REPO/releases/download/$REF_NAME/wss-mux-$REF_NAME-"*.tar.gz.sha256 ]]
if [[ ${FIXTURE_CHECKSUM:-valid} == invalid ]]; then
  printf 'invalid checksum\n'
elif [[ $5 == *-unknown-linux-gnu.tar.gz.sha256 ]]; then
  printf '%064d  fixture.tar.gz\n' "${FIXTURE_LINUX_CHECKSUM:-0}"
else
  printf '%064d  fixture.tar.gz\n' 0
fi
MOCK
chmod +x bin/git bin/gh bin/curl
export PATH="$tmp/bin:$PATH"

for state in absent mismatched draft missing incomplete; do
  if REF_NAME=v1.2 FIXTURE_RELEASE=$state bash "$tmp/verify.sh"; then
    echo "Expected release verification to reject: $state" >&2
    exit 1
  fi
done

if REF_NAME=v1.2 FIXTURE_CHECKSUM=invalid bash "$tmp/render.sh"; then
  echo 'Expected rendering to reject an invalid checksum' >&2
  exit 1
fi

for tag in v1.3.0 v1.3.0-rc.1 v1.10.0 v1.2 v1.2; do
  REF_NAME=$tag bash "$tmp/verify.sh"
  REF_NAME=$tag bash "$tmp/render.sh"
  (cd tap && REF_NAME=$tag APP_SLUG=fixture BOT_USER_ID=123 bash "$tmp/publish.sh")
  if ! grep -Fq "/releases/download/$tag/" tap/Formula/wss-mux.rb; then
    echo "Expected the formula to point to $tag" >&2
    exit 1
  fi
  ruby -c tap/Formula/wss-mux.rb
done
test "$(git -C tap rev-list --count HEAD -- Formula/wss-mux.rb)" -eq 4
test "$(grep -c '^push$' "$tmp/pushes")" -eq 4

# A hosted retry can change a Linux checksum for the release currently in the tap.
REF_NAME=v1.2 FIXTURE_LINUX_CHECKSUM=1 bash "$tmp/render.sh"
(cd tap && REF_NAME=v1.2 APP_SLUG=fixture BOT_USER_ID=123 bash "$tmp/publish.sh")
cmp "$tmp/wss-mux.rb" tap/Formula/wss-mux.rb
test "$(grep -c '^push$' "$tmp/pushes")" -eq 5

# Retrying an already published tag must leave the current tap commit in place.
tip=$(git -C tap rev-parse HEAD)
REF_NAME=v1.3.0 bash "$tmp/render.sh"
(cd tap && REF_NAME=v1.3.0 APP_SLUG=fixture BOT_USER_ID=123 bash "$tmp/publish.sh")
test "$(git -C tap rev-parse HEAD)" = "$tip" || {
  echo 'Retry replaced the formula for a different release' >&2
  exit 1
}
test "$(grep -c '^push$' "$tmp/pushes")" -eq 5

# A Linux repair must notify the tap if the Mac has already finished.
export GITHUB_REPOSITORY="$REPO"
if REF_NAME=v1.2 FIXTURE_RELEASE=linux-missing bash "$tmp/verify.sh"; then
  echo 'Expected missing Linux assets to prevent the initial macOS dispatch from updating the tap' >&2
  exit 1
fi
REF_NAME=v1.2 FIXTURE_RELEASE=missing bash "$tmp/notify.sh"
test ! -e "$tmp/linux-dispatched"
REF_NAME=v1.2 bash "$tmp/notify.sh"
test -f "$tmp/linux-dispatched"
REF_NAME=v1.2 bash "$tmp/verify.sh"

# The Linux dispatch must also reject an archive from before a tag moved.
git init -q upstream
git -C upstream -c user.name=Fixture -c user.email=fixture@example.invalid \
  -c commit.gpgsign=false commit -qm 'Release source' --allow-empty
git -C upstream -c tag.gpgsign=false tag -a v1.2 -m 'Release fixture'
git init -q source
git -C source remote add origin "$tmp/upstream"
stage=wss-mux-v1.2-aarch64-apple-darwin
mkdir "$stage"
git -C upstream rev-parse HEAD > "$stage/SOURCE_COMMIT"
tar -czf macos.tar.gz "$stage"
REF_NAME=v1.2 bash "$tmp/provenance.sh"
git -C upstream -c user.name=Fixture -c user.email=fixture@example.invalid \
  -c commit.gpgsign=false commit -qm 'Moved release source' --allow-empty
git -C upstream -c tag.gpgsign=false tag -fa v1.2 -m 'Moved release fixture'
if REF_NAME=v1.2 bash "$tmp/provenance.sh"; then
  echo 'Expected the tap to refuse macOS assets from the old commit' >&2
  exit 1
fi
