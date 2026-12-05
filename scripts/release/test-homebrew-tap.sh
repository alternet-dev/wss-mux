#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$root/target"
tmp=$(mktemp -d "$root/target/test-homebrew-tap.XXXXXX")
trap 'rm -rf "$tmp"' EXIT
workflow="$root/.github/workflows/homebrew-tap.yml"

yaml_step() {
  ruby -ryaml -e '
    steps = YAML.load_file(ARGV[0]).fetch("jobs").fetch("homebrew-tap").fetch("steps")
    step = steps.find { |s| s["name"] == ARGV[1] || s.dig("with", "path") == ARGV[1] }
    abort "Missing workflow step: #{ARGV[1]}" unless step
    puts step.dig(*ARGV.drop(2))
  ' "$workflow" "$@"
}

# shellcheck disable=SC2016
if [[ $(yaml_step source with ref) != 'refs/tags/${{ github.event.client_payload.tag }}' ]]; then
  echo 'Check out the dispatch tag to render its formula' >&2
  exit 1
fi

yaml_step 'Validate tag' run > "$tmp/validate.sh"
yaml_step 'Render formula' run > "$tmp/render.sh"
REF_NAME=v1.2 bash "$tmp/validate.sh"
if REF_NAME=v1.2/other bash "$tmp/validate.sh"; then
  echo 'Expected a tag outside the hosted release pattern to fail' >&2
  exit 1
fi

cd "$tmp"
export REPO=alternet-dev/wss-mux
mkdir -p bin tap/Formula source/scripts/release
git init -q source
git -C source -c user.name='Release Test' -c user.email=release-test@example.invalid \
  -c commit.gpgsign=false commit -qm Fixture --allow-empty
for tag in v1.2 v1.3.0-rc.1 v1.3.0 v1.10.0; do
  git -C source -c tag.gpgsign=false tag "$tag"
done
git -C source remote add origin .
cp "$root/scripts/release/render-homebrew-formula.sh" source/scripts/release/
cat > bin/curl <<'EOF'
#!/usr/bin/env bash
set -eu
[[ $5 == "https://github.com/$REPO/releases/download/$REF_NAME/wss-mux-$REF_NAME-"*.tar.gz.sha256 ]]
printf '%064d  fixture.tar.gz\n' 0
EOF
chmod +x bin/curl
export PATH="$tmp/bin:$PATH"

formula=tap/Formula/wss-mux.rb
render() {
  REF_NAME=$1 bash "$tmp/render.sh"
}

assert_tag() {
  if ! grep -Fq "/releases/download/$1/" "$formula"; then
    echo "Expected the tap to point to $1" >&2
    exit 1
  fi
}

render v1.2
assert_tag v1.2
render v1.3.0-rc.1
assert_tag v1.3.0-rc.1
render v1.3.0
assert_tag v1.3.0
render v1.3.0-rc.1
assert_tag v1.3.0
render v1.10.0
assert_tag v1.10.0
render v1.2
assert_tag v1.10.0
render v1.3.0
assert_tag v1.10.0
render v1.10.0
assert_tag v1.10.0
