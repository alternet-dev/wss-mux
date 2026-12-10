require "fileutils"
require "json"
require "open3"
require "tmpdir"
require "yaml"

ROOT = File.expand_path("../..", __dir__)
JOBS = YAML.load_file(File.join(ROOT, ".github/workflows/release.yml")).fetch("jobs")
GIT = {"GIT_CONFIG_GLOBAL" => File::NULL, "GIT_CONFIG_NOSYSTEM" => "1"}

def run(command, directory, env = {})
  output, status = Open3.capture2e(env, *command, chdir: directory)
  [status.success?, output]
end

def git(directory, *args)
  success, output = run(["git", "-c", "user.name=Fixture", "-c",
                         "user.email=fixture@example.invalid", *args], directory, GIT)
  raise output unless success
end

def step(job, name)
  JOBS.fetch(job).fetch("steps").find { |item| item["name"] == name } ||
    raise("Missing step: #{name}")
end

def script(job, name, directory, env = {})
  run(["bash", "-c", step(job, name).fetch("run")], directory, env)
end

def expect(condition, message)
  raise message unless condition
end

def check(name)
  yield
  puts "PASS: #{name}"
rescue RuntimeError, KeyError => error
  warn "FAIL: #{name} (#{error.message})"
  @failed = true
end

def needs_validation?(job)
  dependencies = Array(JOBS.fetch(job)["needs"])
  dependencies.include?("validate-release") || dependencies.any? { |dependency| needs_validation?(dependency) }
end

def mock(bin, name, body)
  path = File.join(bin, name)
  File.write(path, "#!/usr/bin/env bash\nset -euo pipefail\n#{body}")
  File.chmod(0o755, path)
end

FileUtils.mkdir_p(File.join(ROOT, "target"))
Dir.mktmpdir("release-workflow.", File.join(ROOT, "target")) do |tmp|
  source = File.join(tmp, "source")
  bin = File.join(tmp, "bin")
  assets = File.join(tmp, "assets")
  FileUtils.mkdir_p([source, bin, assets])
  output = File.join(tmp, "output")
  local_env = {"PATH" => "#{bin}:#{ENV.fetch('PATH')}", "GITHUB_OUTPUT" => output}

  git(source, "init", "-q")
  git(source, "commit", "-qm", "Earlier commit", "--allow-empty")
  git(source, "tag", "v1.9.0")
  git(source, "commit", "-qm", "Trunk tip", "--allow-empty")
  git(source, "update-ref", "refs/remotes/origin/trunk", "HEAD")
  git(source, "tag", "-a", "v1.10.0", "-m", "Stable")
  git(source, "tag", "v2.0.0-rc.1")
  git(source, "commit", "-qm", "Unmerged commit", "--allow-empty")
  git(source, "tag", "v9.0.0")

  check("release jobs wait for trunk validation") do
    JOBS.each_key do |job|
      next if job == "validate-release"

      expect(needs_validation?(job), "#{job} can run before validation")
    end
  end
  {"v1.9.0" => true, "v1.10.0" => true, "v9.0.0" => false}.each do |tag, allowed|
    check("trunk ancestry for #{tag}") do
      git(source, "checkout", "-q", "--detach", tag)
      success, log = script("validate-release", "Verify tag is on trunk", source,
                            GIT.merge("REF_NAME" => tag))
      expect(success == allowed, "expected the ancestry check to #{allowed ? 'accept' : 'reject'} the tag")
      expect(allowed || log.include?("is not on trunk"), "missing ancestry error")
    end
  end

  mock(bin, "npm", <<~'SH')
    case "$1" in
      view) exit 1 ;;
      publish) printf '%s\n' "$@" >> "$GITHUB_OUTPUT" ;;
      *) exit 2 ;;
    esac
  SH
  [
    ["1.9.0", "v1.10.0", nil],
    ["1.10.0-rc.1", "v1.10.0-rc.1", "next"],
    ["1.10.0", "v1.10.0", "latest"]
  ].each do |version, tag, dist_tag|
    check("npm #{version} for #{tag}") do
      File.write(File.join(tmp, "package.json"), JSON.generate(version: version))
      File.write(output, "")
      success, log = script("npm-publish", "Publish to npm (with provenance via OIDC)", tmp,
                            local_env.merge("REF_NAME" => tag))
      args = File.readlines(output, chomp: true)
      if dist_tag
        expect(success, log)
        expect(args == ["publish", "--provenance", "--access", "public", "--tag", dist_tag],
               "expected npm publish to use dist-tag #{dist_tag}")
      else
        expect(!success && args.empty? && log.include?("does not match package.json"),
               "expected a version mismatch to stop npm publication")
      end
    end
  end

  {"v1.10.0" => true, "v2.0.0-rc.1" => false, "v1.9.0" => false}.each do |tag, latest|
    check("image latest=#{latest} for #{tag}") do
      metadata = JOBS.fetch("manifest").fetch("steps").find { |item| item["id"] == "meta" }.fetch("with")
      expect(metadata["flavor"].to_s.strip == "latest=false", "expected automatic latest tagging to be disabled")
      expect(metadata.fetch("tags").include?("type=raw,value=latest,enable=" +
        '${{ steps.image-tags.outputs.latest }}'), "expected metadata to use the release tag decision")
      File.write(output, "")
      success, log = script("manifest", "Check latest stable tag", source,
                            GIT.merge(local_env).merge("REF_NAME" => tag))
      expect(success, log)
      expect(File.read(output) == "latest=#{latest}\n", "expected latest=#{latest}")
    end
  end

  check("package identical inputs as identical archives") do
    target = "aarch64-unknown-linux-gnu"
    stage = File.join(source, "target", target, "release")
    FileUtils.mkdir_p(stage)
    File.write(File.join(stage, "wss-mux"), "fixture binary")
    %w[LICENSE-MIT LICENSE-APACHE README.md].each do |file|
      FileUtils.cp(File.join(ROOT, file), source)
    end
    env = GIT.merge("TARGET" => target, "REF_NAME" => "v1.10.0")
    archive = File.join(source, "dist", "wss-mux-v1.10.0-#{target}.tar.gz")
    success, log = script("build-binaries", "Package tarball", source, env)
    expect(success, log)
    bytes = File.binread(archive)
    sleep 1
    success, log = script("build-binaries", "Package tarball", source, env)
    expect(success, log)
    expect(bytes == File.binread(archive), "archive bytes changed across packaging retries")
  end

  File.write(File.join(assets, "binary.tar.gz"), "archive")
  File.write(File.join(assets, "binary.tar.gz.sha256"), "checksum")
  mock(bin, "gh", <<~'SH')
    case "$2" in
      view) printf '%s\n' "$PUBLISHED_NAMES" ;;
      download)
        [[ "$4" == --pattern && "$6" == --dir ]]
        if [[ "$5" == "${MISMATCH:-}" ]]; then
          printf 'different bytes' > "$7/$5"
        else
          cp "$BINARIES_DIR/$5" "$7/$5"
        fi
        ;;
      upload) printf '%s\n' "${@:4}" >> "$GITHUB_OUTPUT" ;;
      *) exit 2 ;;
    esac
  SH
  archive = "binary.tar.gz"
  checksum = "binary.tar.gz.sha256"
  [
    ["upload only missing assets", [archive], nil, [checksum]],
    ["skip identical published assets", [archive, checksum], nil, []],
    ["fail on a differing published asset", [checksum], checksum, []]
  ].each do |description, published, mismatch, uploads|
    check(description) do
      File.write(output, "")
      success, log = script("github-release", "Create or update GitHub Release", tmp,
                            local_env.merge("REF_NAME" => "v1.10.0", "BINARIES_DIR" => assets,
                                            "PUBLISHED_NAMES" => published.join("\n"), "MISMATCH" => mismatch))
      expect(success == mismatch.nil?, "unexpected upload result: #{log}")
      uploaded = File.readlines(output, chomp: true)
      expect(uploaded == uploads.map { |file| File.join(assets, file) },
             "unexpected uploads: #{uploaded.inspect}")
      expect(!mismatch || log.include?("Published asset #{mismatch} differs"), "missing mismatch error")
    end
  end
end
exit 1 if @failed
