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
source = steps.index { |step| step["name"] == "Checkout release source" }
abort "Expected the guard and renderer to come from the workflow revision" unless
  source && source < version && steps[source].dig("with", "ref") == '${{ github.sha }}'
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
mkdir -p bin source/scripts/release tap
# Run the working-tree release scripts from a fixture checkout with its own commit SHA.
cp "$root/scripts/release/"{check-homebrew-formula.rb,render-homebrew-formula.sh,homebrew-linux-targets.txt} \
  source/scripts/release/
git init -q source
git -C source add scripts/release
git -C source -c user.name=Fixture -c user.email=fixture@example.invalid \
  -c commit.gpgsign=false commit -qm 'Release source'
source_commit=$(git -C source rev-parse HEAD)
git init -q tap
git -C tap config commit.gpgsign false
git -C tap config user.name Fixture
git -C tap config user.email fixture@example.invalid
git -C tap commit -qm 'Initialize the tap' --allow-empty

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

# Only a stable tag may publish the first formula in an empty tap.
export REF_NAME=v1.9.9
: > "$GITHUB_OUTPUT"
(cd tap && REF_NAME=v1.9.9-rc.1 bash "$tmp/version.sh") > skip-log
test ! -s "$GITHUB_OUTPUT"
grep -Fq 'Skipping Homebrew update for v1.9.9-rc.1: expected a stable' skip-log

mkdir outside-tap
ln -s ../outside-tap tap/Formula
if (cd tap && bash "$tmp/version.sh") > version-log 2>&1; then
  echo 'Expected the version check to reject a symlinked Formula directory' >&2
  exit 1
fi
test ! -s "$GITHUB_OUTPUT"
grep -Fq 'Cannot publish through a symlinked formula directory' version-log
unlink tap/Formula

(cd tap && bash "$tmp/version.sh") > first-publish-log
grep -Fxq 'update=true' "$GITHUB_OUTPUT"
grep -Fq 'Publishing Homebrew formula for v1.9.9: Formula/wss-mux.rb is missing from the tap.' first-publish-log
bash "$tmp/render.sh"
(cd tap && GH_TOKEN=fixture-tap-token bash "$tmp/publish.sh")
cmp "$tmp/wss-mux.rb" tap/Formula/wss-mux.rb

export REF_NAME=v1.10.0
: > "$GITHUB_OUTPUT"
(cd tap && bash "$tmp/version.sh")
grep -Fxq 'update=true' "$GITHUB_OUTPUT"

# The previous renderer used the same macOS archive for both platform blocks.
legacy_archive="https://github.com/$REPO/releases/download/v1.9.9/wss-mux-v1.9.9-aarch64-apple-darwin.tar.gz"
{
  for arch in arm intel; do
    printf '    on_%s do\n' "$arch"
    printf '      url "%s"\n      sha256 "%064d"\n    end\n' "$legacy_archive" 0
  done
} > legacy-macos
sed -e '/^    url .*\.git"/d' -e '/^    depends_on "rust"/{
r legacy-macos
d
}' -e '/^    if OS.mac?$/,/^    end$/c\
    bin.install "wss-mux"
' "$tmp/wss-mux.rb" > tap/Formula/wss-mux.rb
: > "$GITHUB_OUTPUT"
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
  test "$(grep -c '^push$' "$tmp/pushes")" -eq 2
done

expect_invalid_formula() {
  : > "$GITHUB_OUTPUT"
  if (cd tap && REF_NAME=v1.11.0 bash "$tmp/version.sh") > version-log 2>&1; then
    echo "Expected the version check to fail for $1" >&2
    exit 1
  fi
  test ! -s "$GITHUB_OUTPUT"
  grep -Fxq 'Cannot determine the current version in Formula/wss-mux.rb.' version-log
}

for override in 'version "2.0.0"' 'define_method(:version) { "2.0.0" }' 'define_method("version") { "2.0.0" }'; do
  sed "/^  def install$/i\\
  $override
" published-formula > tap/Formula/wss-mux.rb
  expect_invalid_formula "$override"
done

sed '/aarch64-unknown-linux-gnu\.tar\.gz/s/v1\.10\.0/v2.0.0/g' published-formula > tap/Formula/wss-mux.rb
expect_invalid_formula 'conflicting platform release tags'

sed 's/v1\.10\.0/unknown/g' published-formula > tap/Formula/wss-mux.rb
expect_invalid_formula 'an unparseable release tag in all URLs'

sed '/aarch64-unknown-linux-gnu\.tar\.gz/s/wss-mux-v1\.10\.0/wss-mux-v2.0.0/' published-formula > tap/Formula/wss-mux.rb
expect_invalid_formula 'an archive name with a different tag than the release URL'

sed 's/, revision: "[^"]*"$//' published-formula > tap/Formula/wss-mux.rb
expect_invalid_formula 'a macOS source without a pinned revision'

sed '/^  def install$/i\
  on_macos { url("https://github.com/alternet-dev/wss-mux/archive/refs/tags/v2.0.0.tar.gz") }
' published-formula > tap/Formula/wss-mux.rb
expect_invalid_formula 'an inline URL outside the renderer format'

sed '/^[[:space:]]*url /d' published-formula > tap/Formula/wss-mux.rb
expect_invalid_formula 'a formula without release URLs'

# Descriptions, indentation, and version reads do not set a tag.
sed -e 's/^  desc .*/  desc "Print version information and the release url"/' \
  -e '/^  test do$/a\
    expected_version = version
' \
  -e 's/assert_match version\.to_s/assert_match expected_version.to_s/' -e 's/^  /    /' \
  published-formula > tap/Formula/wss-mux.rb
: > "$GITHUB_OUTPUT"
if ! (cd tap && REF_NAME=v1.11.0 bash "$tmp/version.sh"); then
  echo 'Expected the version check to accept the legacy version assertion' >&2
  exit 1
fi
grep -Fxq 'update=true' "$GITHUB_OUTPUT"

# Recover from a release candidate already in the tap with the same base version.
REF_NAME=v1.10.0-rc.1 bash "$tmp/render.sh"
cp "$tmp/wss-mux.rb" tap/Formula/wss-mux.rb
: > "$GITHUB_OUTPUT"
(cd tap && bash "$tmp/version.sh")
grep -Fxq 'update=true' "$GITHUB_OUTPUT"

# A missing formula can be published again after removal.
git -C tap rm -fq Formula/wss-mux.rb
git -C tap commit -qm 'Remove the published formula'
export REF_NAME=v1.11.0
: > "$GITHUB_OUTPUT"
(cd tap && bash "$tmp/version.sh") > first-publish-log
grep -Fxq 'update=true' "$GITHUB_OUTPUT"
bash "$tmp/render.sh"
(cd tap && GH_TOKEN=fixture-tap-token bash "$tmp/publish.sh")
cmp "$tmp/wss-mux.rb" tap/Formula/wss-mux.rb
test "$(grep -c '^push$' "$tmp/pushes")" -eq 3

GITHUB_REPOSITORY=$REPO GITHUB_SHA=$source_commit bash "$tmp/release.sh"
if ! grep -Fq 'Prebuilt archives are available for Linux.' "$tmp/release-notes"; then
  echo 'Expected the release notes to identify the prebuilt archives as Linux archives' >&2
  exit 1
fi
grep -Fq "https://github.com/$REPO/blob/$source_commit/docs/releasing.md#build-from-source-on-macos" "$tmp/release-notes"

# Exercise the render step with modified output from the fixture renderer.
mv source/scripts/release/{render-homebrew-formula.sh,fixture-renderer.sh}
cat > source/scripts/release/render-homebrew-formula.sh <<'RENDERER'
set -euo pipefail
bash "$(dirname "$0")/fixture-renderer.sh" "$@" | sed "$RENDER_EDIT"
RENDERER

if RENDER_EDIT='s/v1\.11\.0/v1.10.0/g' bash "$tmp/render.sh" > version-log 2>&1; then
  echo 'Expected the render step to reject a formula with the wrong release tag' >&2
  exit 1
fi
ruby -c "$tmp/wss-mux.rb" > /dev/null
grep -Fq "Expected $tmp/wss-mux.rb to declare release v1.11.0." version-log

expect_invalid_render() {
  if RENDER_EDIT=$1 bash "$tmp/render.sh" > version-log 2>&1; then
    echo "Expected the render step to reject $2" >&2
    exit 1
  fi
  grep -Fxq "Cannot determine the current version in $tmp/wss-mux.rb." version-log
}

expect_invalid_render '/url .*aarch64-unknown-linux-gnu\.tar\.gz/d' 'a missing ARM Linux URL'
expect_invalid_render 's/on_arm do/on_intel do/' 'an ARM Linux URL in an Intel block'
expect_invalid_render "s/$source_commit/$(printf '%040d' 0)/" 'a macOS source at another commit'
expect_invalid_render "s|url .*\\.git\".*|url \"https://github.com/$REPO/releases/download/v1.11.0/wss-mux-v1.11.0-source.tar.gz\"|" \
  'a macOS archive named source'
expect_invalid_render '$d' 'a formula missing its final end'
expect_invalid_render 's/on_linux do/on_linx do/' 'an unknown platform block'

# The renderer and the checker take the Linux platforms from the same file.
sed -i.bak '/aarch64/d' source/scripts/release/homebrew-linux-targets.txt
RENDER_EDIT='' bash "$tmp/render.sh"
if grep -Fq aarch64 "$tmp/wss-mux.rb"; then
  echo 'Expected the formula to leave out a platform removed from the target list' >&2
  exit 1
fi
