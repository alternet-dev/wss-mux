#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$root/target"
tmp=$(mktemp -d "$root/target/test-homebrew-tap.XXXXXX")
trap 'rm -rf "$tmp"' EXIT

ruby -ryaml - "$root/.github/workflows" "$tmp" <<'RUBY'
def linux_runners?(job)
  labels = job["runs-on"]
  labels = labels["labels"] if labels.is_a?(Hash)
  choices = Array(labels).map do |label|
    reference = /\A\$\{\{\s*matrix\.([\w-]+)\s*\}\}\z/.match(label.to_s)
    next [label] unless reference

    matrix = job.dig("strategy", "matrix")
    return false unless matrix.is_a?(Hash)

    key = reference[1]
    Array(matrix[key]) + Array(matrix["include"]).map { |entry| entry[key] }.compact
  end
  return false if choices.empty? || choices.any?(&:empty?)

  choices.first.product(*choices.drop(1)).all? do |selection|
    runner = selection.flatten
    next false unless runner.all? { |label| label.is_a?(String) && !label.include?('${{') }
    next false if runner.any? { |label| label.match?(/\A(?:macos|darwin|windows)(?:-|\z)/i) }

    runner.any? { |label| label.match?(/\A(?:linux|ubuntu(?:-(?:latest|slim|\d+\.\d+(?:-arm)?))?)\z/i) }
  end
end

Dir.glob(File.join(ARGV[0], "*.{yml,yaml}")).each do |path|
  YAML.load_file(path).fetch("jobs").each do |name, job|
    abort "Expected Linux runners for #{name} in #{path}" unless linux_runners?(job)
  end
end

def matrix_runner(matrix)
  {"runs-on" => '${{ matrix.os }}', "strategy" => {"matrix" => matrix}}
end

abort "Accepted a macOS runner from matrix.os" if linux_runners?(matrix_runner("os" => %w[ubuntu-latest macos-14]))
abort "Accepted a macOS runner from matrix.include" if linux_runners?(matrix_runner("include" => [{"os" => "macos-14"}]))
abort "Rejected Linux runners from matrix.os" unless linux_runners?(matrix_runner("os" => %w[ubuntu-latest ubuntu-24.04-arm]))
abort "Rejected a self-hosted Linux runner" unless linux_runners?({"runs-on" => {"labels" => %w[self-hosted Linux ARM64]}})
abort "Accepted a self-hosted Windows runner" if linux_runners?({"runs-on" => %w[self-hosted Windows X64]})
abort "Accepted a runner without a known OS" if linux_runners?({"runs-on" => "custom"})
abort "Accepted an unresolved runner expression" if linux_runners?({"runs-on" => '${{ inputs.runner }}'})

jobs = YAML.load_file(File.join(ARGV[0], "release.yml")).fetch("jobs")
release = jobs.fetch("github-release")
publish_release = release.fetch("steps").find { |step| step["name"] == "Create or update GitHub Release" }
File.write(File.join(ARGV[1], "release.sh"), publish_release.fetch("run"))
abort "Expected GitHub publication to depend on Linux binaries" unless release.fetch("needs") == "build-binaries"
targets = jobs.dig("build-binaries", "strategy", "matrix", "include").map { |entry| entry.fetch("target") }
abort "Expected only Linux release binaries" unless targets.sort == %w[aarch64-unknown-linux-gnu x86_64-unknown-linux-gnu]
abort "Expected GitHub publication to run independently of the tap" if release.fetch("steps").any? { |step| step["name"].to_s.include?("Homebrew") }

tap = jobs["homebrew-tap"]
abort "Expected a separate Homebrew job after GitHub publication" unless tap && tap["needs"] == "github-release"
concurrency = tap.fetch("concurrency")
abort "Expected all tap updates to wait in one concurrency group" unless
  concurrency.fetch("group") == "wss-mux-homebrew-formula" && concurrency["queue"] == "max" && !concurrency["cancel-in-progress"]
steps = tap.fetch("steps")
checkout = steps.index { |step| step["name"] == "Checkout tap" }
version = steps.index { |step| step["name"] == "Check formula version" }
render = steps.index { |step| step["name"] == "Render formula" }
token = steps.index { |step| step["name"] == "Mint tap-write token" }
abort "Expected the tap version check to run before rendering" unless checkout && version && render && checkout < version && version < render
abort "Expected the formula to render before granting tap access" unless render && token && render < token
abort "Expected the tap checkout not to persist credentials" unless steps[checkout].dig("with", "persist-credentials") == false
publish = steps.find { |step| step["name"] == "Commit + push to tap" }
abort "Expected the push credential helper to receive the tap-write token" unless publish.dig("env", "GH_TOKEN") == '${{ steps.app-token.outputs.token }}'
steps.drop(version + 1).each do |step|
  abort "Expected #{step['name']} to require a newer stable release" unless step["if"] == "steps.formula-version.outputs.update == 'true'"
end

{"Check formula version" => "version", "Render formula" => "render", "Commit + push to tap" => "publish"}.each do |name, file|
  step = steps.find { |item| item["name"] == name }
  File.write(File.join(ARGV[1], "#{file}.sh"), step.fetch("run"))
end
RUBY

cd "$tmp"
export REPO=alternet-dev/wss-mux RUNNER_TEMP="$tmp" APP_SLUG=fixture BOT_USER_ID=123 GITHUB_OUTPUT="$tmp/output"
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
set -euo pipefail
if [[ ${!#} == push ]]; then
  if ! credentials=$(printf 'protocol=https\nhost=github.com\n\n' | \
    GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null GIT_TERMINAL_PROMPT=0 GIT_ASKPASS=false \
    "$REAL_GIT" "${@:1:$#-1}" credential fill) ||
    ! grep -Fxq 'password=fixture-tap-token' <<< "$credentials"; then
    echo 'Expected the tap push to authenticate through the GitHub CLI credential helper' >&2
    exit 1
  fi
  printf 'push\n' >> "$RUNNER_TEMP/pushes"
else
  exec "$REAL_GIT" "$@"
fi
MOCK
cat > bin/gh <<'MOCK'
#!/usr/bin/env bash
set -eu
if [[ $# == 3 && $1 == auth && $2 == git-credential && $3 == get ]]; then
  test "$GH_TOKEN" = fixture-tap-token
  grep -Fxq 'host=github.com'
  printf 'username=x-access-token\npassword=%s\n' "$GH_TOKEN"
  exit 0
fi
if [[ $# == 3 && $1 == release && $2 == view && $3 == "$REF_NAME" ]]; then
  exit 1
fi
if [[ $1 == release && $2 == create && $3 == "$REF_NAME" ]]; then
  shift 3
  while [[ $# -gt 1 ]]; do
    if [[ $1 == --notes ]]; then
      printf '%s' "$2" > "$RUNNER_TEMP/release-notes"
      exit 0
    fi
    shift
  done
fi
echo 'Unexpected GitHub CLI call in the tap regression' >&2
exit 1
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

export REF_NAME=v1.10.0
cat > tap/Formula/wss-mux.rb <<'FORMULA'
class WssMux < Formula
  url "https://github.com/alternet-dev/wss-mux/releases/download/v1.9.9/wss-mux-v1.9.9-x86_64-unknown-linux-gnu.tar.gz"
end
FORMULA
git -C tap add Formula/wss-mux.rb
git -C tap commit -qm 'Publish v1.9.9'

(cd tap && bash "$tmp/version.sh")
grep -Fxq 'update=true' "$GITHUB_OUTPUT"

for checksum in missing invalid; do
  if FIXTURE_CHECKSUM=$checksum bash "$tmp/render.sh"; then
    echo "Expected rendering to fail with a $checksum Linux checksum" >&2
    exit 1
  fi
done

bash "$tmp/render.sh"
ruby -c "$tmp/wss-mux.rb"
sed -n '/^  on_macos do$/,/^  end$/p' "$tmp/wss-mux.rb" > macos-formula
grep -Fq "url \"https://github.com/$REPO.git\", tag: \"$REF_NAME\", revision: \"$source_commit\"" macos-formula
if ! grep -Fq 'depends_on arch: :arm64' macos-formula; then
  echo 'Expected the macOS formula to require Apple Silicon' >&2
  exit 1
fi
grep -Fq 'depends_on "rust" => :build' macos-formula
grep -Fq 'system "cargo", "install", *std_cargo_args, "--bin", "wss-mux"' "$tmp/wss-mux.rb"
for target in x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu; do
  grep -Fq "/releases/download/$REF_NAME/wss-mux-$REF_NAME-$target.tar.gz" "$tmp/wss-mux.rb"
done
(cd tap && GH_TOKEN=fixture-tap-token bash "$tmp/publish.sh")
cmp "$tmp/wss-mux.rb" tap/Formula/wss-mux.rb

cp tap/Formula/wss-mux.rb published-formula
published_commit=$(git -C tap rev-parse HEAD)
for tag in v1.9.9 v2.0.0-rc.1 v1.10.0; do
  : > "$GITHUB_OUTPUT"
  (cd tap && REF_NAME=$tag bash "$tmp/version.sh") > skip-log
  case "$tag" in
    *-rc.*) grep -Fq "Skipping Homebrew update for $tag: expected a stable" skip-log ;;
    *) grep -Fq "Skipping Homebrew update for $tag: tap already has v1.10.0" skip-log ;;
  esac
  if grep -Fxq 'update=true' "$GITHUB_OUTPUT"; then
    REF_NAME=$tag FIXTURE_CHECKSUM=1 bash "$tmp/render.sh"
    (cd tap && REF_NAME=$tag GH_TOKEN=fixture-tap-token bash "$tmp/publish.sh")
  fi
  if ! cmp -s published-formula tap/Formula/wss-mux.rb; then
    echo "Expected $tag to leave the v1.10.0 formula unchanged" >&2
    exit 1
  fi
  test "$(git -C tap rev-parse HEAD)" = "$published_commit"
  test "$(grep -c '^push$' "$tmp/pushes")" -eq 1
done

cat > tap/Formula/wss-mux.rb <<'FORMULA'
class WssMux < Formula
  url "https://github.com/alternet-dev/wss-mux/releases/download/v1.10.0/wss-mux.tar.gz"
  resource "dependency" do
    url "https://github.com/alternet-dev/wss-mux/releases/download/v1.0.0/dependency.tar.gz"
    version "1.0.0"
  end
end
FORMULA
: > "$GITHUB_OUTPUT"
(cd tap && REF_NAME=v1.9.9 bash "$tmp/version.sh") > skip-log
if [[ -s $GITHUB_OUTPUT ]]; then
  echo 'Expected the v1.10.0 formula to take precedence over its resource version' >&2
  exit 1
fi
grep -Fq 'Skipping Homebrew update for v1.9.9: tap already has v1.10.0.' skip-log

expect_invalid_formula() {
  : > "$GITHUB_OUTPUT"
  if (cd tap && REF_NAME=${2:-v2.0.0} bash "$tmp/version.sh") > version-log 2>&1; then
    echo "Expected the version check to fail for $1" >&2
    exit 1
  fi
  test ! -s "$GITHUB_OUTPUT"
  grep -Fxq 'Cannot determine the current version in Formula/wss-mux.rb.' version-log
}

cat > tap/Formula/wss-mux.rb <<'FORMULA'
class WssMux < Formula
  url "https://github.com/alternet-dev/wss-mux/releases/download/v1.10.0/wss-mux.tar.gz"
  version "unparseable"
end
FORMULA
expect_invalid_formula 'an unparseable explicit version'

cat > tap/Formula/wss-mux.rb <<'FORMULA'
class WssMux < Formula
  version "1.9.9"
  version("1.10.0")
end
FORMULA
expect_invalid_formula 'conflicting explicit versions'

cat > tap/Formula/wss-mux.rb <<'FORMULA'
class WssMux < Formula
  on_macos do
    url "https://github.com/alternet-dev/wss-mux.git", tag: "v1.9.9"
  end
  on_linux do
    url "https://github.com/alternet-dev/wss-mux/releases/download/v1.10.0/wss-mux.tar.gz"
  end
end
FORMULA
expect_invalid_formula 'conflicting release versions'

cat > tap/Formula/wss-mux.rb <<'FORMULA'
class WssMux < Formula
  on_macos do
    release = "v1.10.0"
    url "https://github.com/alternet-dev/wss-mux/releases/download/#{release}/wss-mux.tar.gz"
  end
  on_linux do
    url "https://github.com/alternet-dev/wss-mux/releases/download/v1.9.0/wss-mux.tar.gz"
  end
end
FORMULA
expect_invalid_formula 'an interpolated macOS release URL' v1.9.9

cat > tap/Formula/wss-mux.rb <<'FORMULA'
class WssMux < Formula
  on_macos do
    url "https://github.com/alternet-dev/wss-mux/archive/refs/tags/v1.10.0.tar.gz"
  end
  on_linux do
    url "https://github.com/alternet-dev/wss-mux/releases/download/v1.9.0/wss-mux.tar.gz"
  end
end
FORMULA
expect_invalid_formula 'an unrecognized literal macOS release URL' v1.9.9

for macos_tag in v1.9.0 v1.10.0; do
  cat > tap/Formula/wss-mux.rb <<FORMULA
class WssMux < Formula
  on_macos { url "https://github.com/alternet-dev/wss-mux.git", tag: "$macos_tag" }
  on_linux do
    url "https://github.com/alternet-dev/wss-mux/releases/download/v1.9.0/wss-mux.tar.gz"
  end
end
FORMULA
  if [[ $macos_tag == v1.9.0 ]]; then
    : > "$GITHUB_OUTPUT"
    (cd tap && REF_NAME=v1.9.9 bash "$tmp/version.sh")
    grep -Fxq 'update=true' "$GITHUB_OUTPUT"
  else
    expect_invalid_formula 'a conflicting macOS version inside a brace block' v1.9.9
  fi
done

cat > tap/Formula/wss-mux.rb <<'FORMULA'
class WssMux < Formula
  if OS.mac?
    url "https://github.com/alternet-dev/wss-mux.git", tag: "v1.10.0"
  end
  on_linux do
    url "https://github.com/alternet-dev/wss-mux/releases/download/v1.9.0/wss-mux.tar.gz"
  end
end
FORMULA
expect_invalid_formula 'a macOS source inside a Ruby conditional' v1.9.9

cat > tap/Formula/wss-mux.rb <<'FORMULA'
class WssMux < Formula
  on_macos do
    url("https://github.com/alternet-dev/wss-mux.git", tag: "v1.10.0") if OS.mac?
  end
  on_linux do
    url "https://github.com/alternet-dev/wss-mux/releases/download/v1.9.0/wss-mux.tar.gz"
  end
end
FORMULA
expect_invalid_formula 'a conditional source inside a macOS platform block' v1.9.9

# Recover from a release candidate already in the tap with the same base version.
REF_NAME=v1.10.0-rc.1 bash "$tmp/render.sh"
cp "$tmp/wss-mux.rb" tap/Formula/wss-mux.rb
: > "$GITHUB_OUTPUT"
(cd tap && bash "$tmp/version.sh")
grep -Fxq 'update=true' "$GITHUB_OUTPUT"

# An older stable release must never recreate a removed or relocated formula.
mv tap/Formula/wss-mux.rb tap/Formula/relocated-wss-mux.rb
: > "$GITHUB_OUTPUT"
(cd tap && REF_NAME=v1.9.9 bash "$tmp/version.sh") > skip-log
if [[ -s $GITHUB_OUTPUT ]]; then
  echo 'Expected v1.9.9 to skip the update when the tap formula is missing' >&2
  exit 1
fi
grep -Fq 'Skipping Homebrew update for v1.9.9: Formula/wss-mux.rb is missing from the tap.' skip-log

GITHUB_REPOSITORY=$REPO GITHUB_SHA=$source_commit bash "$tmp/release.sh"
if ! grep -Fq 'Prebuilt archives are available for Linux.' "$tmp/release-notes"; then
  echo 'Expected the release notes to identify the prebuilt archives as Linux archives' >&2
  exit 1
fi
grep -Fq "https://github.com/$REPO/blob/$source_commit/docs/releasing.md#build-from-source-on-macos" "$tmp/release-notes"
