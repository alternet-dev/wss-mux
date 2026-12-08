#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$root/target"
tmp=$(mktemp -d "$root/target/test-homebrew-tap.XXXXXX")
trap 'rm -rf "$tmp"' EXIT

ruby -ryaml - "$root/.github/workflows" "$tmp" <<'RUBY'
Dir.glob(File.join(ARGV[0], "*.yml")).each do |path|
  YAML.load_file(path).fetch("jobs").each_value do |job|
    runners = if job["runs-on"] == '${{ matrix.runner }}'
      job.dig("strategy", "matrix", "include").map { |entry| entry.fetch("runner") }
    else
      Array(job.fetch("runs-on"))
    end
    abort "Expected Linux runners in #{path}" unless runners.all? { |runner| runner.start_with?("ubuntu-") }
  end
end

jobs = YAML.load_file(File.join(ARGV[0], "release.yml")).fetch("jobs")
release = jobs.fetch("github-release")
abort "Expected GitHub publication to depend on Linux binaries" unless release.fetch("needs") == "build-binaries"
targets = jobs.dig("build-binaries", "strategy", "matrix", "include").map { |entry| entry.fetch("target") }
abort "Expected only Linux release binaries" unless targets.sort == %w[aarch64-unknown-linux-gnu x86_64-unknown-linux-gnu]
abort "Expected GitHub publication to run independently of the tap" if release.fetch("steps").any? { |step| step["name"].to_s.include?("Homebrew") }

tap = jobs["homebrew-tap"]
abort "Expected a separate Homebrew job after GitHub publication" unless tap && tap["needs"] == "github-release"
steps = tap.fetch("steps")
render = steps.index { |step| step["name"] == "Render formula" }
token = steps.index { |step| step["name"] == "Mint tap-write token" }
abort "Expected the formula to render before granting tap access" unless render && token && render < token

{"Render formula" => "render", "Commit + push to tap" => "publish"}.each do |name, file|
  step = steps.find { |item| item["name"] == name }
  File.write(File.join(ARGV[1], "#{file}.sh"), step.fetch("run"))
end
RUBY

test ! -e "$root/scripts/release/upload-macos.sh"
test ! -e "$root/.github/workflows/homebrew-tap.yml"

cd "$tmp"
export REPO=alternet-dev/wss-mux RUNNER_TEMP="$tmp" APP_SLUG=fixture BOT_USER_ID=123
mkdir -p bin source/scripts/release tap/Formula
cp "$root/scripts/release/render-homebrew-formula.sh" source/scripts/release/
git init -q source
git -C source -c user.name=Fixture -c user.email=fixture@example.invalid \
  -c commit.gpgsign=false commit -qm 'Release source' --allow-empty
source_commit=$(git -C source rev-parse HEAD)
git init -q tap
git -C tap config commit.gpgsign false
git -C tap config user.name Fixture
git -C tap config user.email fixture@example.invalid

REAL_GIT=$(command -v git)
export REAL_GIT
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
[[ $# == 2 && $1 == api ]]
case "$2" in
  "repos/$REPO/releases/tags/v1.3.0") release_id=99; day=1 ;;
  "repos/$REPO/releases/tags/v1.10.0") release_id=100; day=1 ;;
  "repos/$REPO/releases/tags/v1.2") release_id=101; day=2 ;;
  "repos/$REPO/releases/tags/v1.3.0-rc.1") release_id=102; day=3 ;;
  *) exit 1 ;;
esac
printf '{"draft":false,"id":%d,"published_at":"2026-06-0%dT00:00:00Z"}\n' "$release_id" "$day"
MOCK
cat > bin/curl <<'MOCK'
#!/usr/bin/env bash
set -eu
base="https://github.com/$REPO/releases/download/$REF_NAME/wss-mux-$REF_NAME"
case "$5" in
  "$base-x86_64-unknown-linux-gnu.tar.gz.sha256"|"$base-aarch64-unknown-linux-gnu.tar.gz.sha256") ;;
  *) echo "Unexpected download: $5" >&2; exit 1 ;;
esac
case "${FIXTURE_CHECKSUM:-valid}" in
  missing) exit 22 ;;
  invalid) printf 'invalid checksum\n' ;;
  *) printf '%064d  fixture.tar.gz\n' "${FIXTURE_CHECKSUM:-0}" ;;
esac
MOCK
chmod +x bin/git bin/gh bin/curl
export PATH="$tmp/bin:$PATH"

for checksum in missing invalid; do
  if REF_NAME=v1.2 FIXTURE_CHECKSUM=$checksum bash "$tmp/render.sh"; then
    echo "Expected rendering to fail with a $checksum Linux checksum" >&2
    exit 1
  fi
done

# A legacy formula's Linux URL identifies the release after a squash.
cat > tap/Formula/wss-mux.rb <<'RUBY'
class WssMux < Formula
  url "https://github.com/alternet-dev/wss-mux/releases/download/v1.10.0/wss-mux-v1.10.0-x86_64-unknown-linux-gnu.tar.gz"
end
RUBY
git -C tap add Formula/wss-mux.rb
git -C tap commit -qm 'Update and format formulae'
tip=$(git -C tap rev-parse HEAD)
REF_NAME=v1.3.0 bash "$tmp/render.sh"
(cd tap && REF_NAME=v1.3.0 bash "$tmp/publish.sh")
test "$(git -C tap rev-parse HEAD)" = "$tip"
test ! -e "$tmp/pushes"

# A new maintenance release and a prerelease can both update the tap.
for tag in v1.2 v1.3.0-rc.1; do
  REF_NAME=$tag bash "$tmp/render.sh"
  ruby -c "$tmp/wss-mux.rb"
  grep -Fq "url \"https://github.com/$REPO.git\", tag: \"$tag\", revision: \"$source_commit\"" "$tmp/wss-mux.rb"
  grep -Fq 'depends_on "rust" => :build' "$tmp/wss-mux.rb"
  grep -Fq 'system "cargo", "install", *std_cargo_args, "--bin", "wss-mux"' "$tmp/wss-mux.rb"
  for target in x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu; do
    grep -Fq "/releases/download/$tag/wss-mux-$tag-$target.tar.gz" "$tmp/wss-mux.rb"
  done
  (cd tap && REF_NAME=$tag bash "$tmp/publish.sh")
  cmp "$tmp/wss-mux.rb" tap/Formula/wss-mux.rb
done

# A repaired checksum updates the current release once.
REF_NAME=v1.3.0-rc.1 FIXTURE_CHECKSUM=1 bash "$tmp/render.sh"
(cd tap && REF_NAME=v1.3.0-rc.1 bash "$tmp/publish.sh")
cmp "$tmp/wss-mux.rb" tap/Formula/wss-mux.rb
(cd tap && REF_NAME=v1.3.0-rc.1 bash "$tmp/publish.sh")
test "$(grep -c '^push$' "$tmp/pushes")" -eq 3
