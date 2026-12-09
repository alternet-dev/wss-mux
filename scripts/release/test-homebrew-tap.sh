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
steps = tap.fetch("steps")
render = steps.index { |step| step["name"] == "Render formula" }
token = steps.index { |step| step["name"] == "Mint tap-write token" }
abort "Expected the formula to render before granting tap access" unless render && token && render < token

{"Render formula" => "render", "Commit + push to tap" => "publish"}.each do |name, file|
  step = steps.find { |item| item["name"] == name }
  File.write(File.join(ARGV[1], "#{file}.sh"), step.fetch("run"))
end
RUBY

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

export REF_NAME=v1.3.0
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
(cd tap && bash "$tmp/publish.sh")
cmp "$tmp/wss-mux.rb" tap/Formula/wss-mux.rb

# A repaired checksum updates the current release once.
FIXTURE_CHECKSUM=1 bash "$tmp/render.sh"
(cd tap && bash "$tmp/publish.sh")
cmp "$tmp/wss-mux.rb" tap/Formula/wss-mux.rb
(cd tap && bash "$tmp/publish.sh")
test "$(grep -c '^push$' "$tmp/pushes")" -eq 2

GITHUB_REPOSITORY=$REPO GITHUB_SHA=$source_commit bash "$tmp/release.sh"
if ! grep -Fq 'Prebuilt archives are available for Linux.' "$tmp/release-notes"; then
  echo 'Expected the release notes to identify the prebuilt archives as Linux archives' >&2
  exit 1
fi
grep -Fq "https://github.com/$REPO/blob/$source_commit/docs/releasing.md#build-from-source-on-macos" "$tmp/release-notes"
