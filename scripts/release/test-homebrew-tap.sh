#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$root/target"
tmp=$(mktemp -d "$root/target/test-homebrew-tap.XXXXXX")
trap 'rm -rf "$tmp"' EXIT
workflow="$root/.github/workflows/homebrew-tap.yml"

ruby -ryaml - "$workflow" "$tmp" <<'RUBY'
steps = YAML.load_file(ARGV[0]).fetch("jobs").fetch("homebrew-tap").fetch("steps")
source = steps.find { |step| step.dig("with", "path") == "source" }
unless source && source.dig("with", "ref") == '${{ github.sha }}' &&
       source.dig("with", "persist-credentials") == false
  abort "Check out the workflow commit without persisted credentials"
end

def step_index(steps, name)
  steps.index { |step| step["name"] == name } || abort("Missing workflow step: #{name}")
end

checks = ["Validate tag", "Verify published release assets", "Render formula"]
positions = checks.map { |name| step_index(steps, name) }
token = step_index(steps, "Mint tap-write token")
tap = step_index(steps, "Checkout tap")
unless positions == positions.sort && positions.last < token && token < tap
  abort "Validate and render the release before granting tap access"
end

steps_to_run = checks.zip(%w[validate verify render])
steps_to_run << ["Commit + push to tap", "publish"]
steps_to_run.each do |name, file|
  step = steps.fetch(step_index(steps, name))
  File.write(File.join(ARGV[1], "#{file}.sh"), step.fetch("run"))
end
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
test "$(git -C tap rev-list --count HEAD)" -eq 4
test "$(grep -c '^push$' "$tmp/pushes")" -eq 4
