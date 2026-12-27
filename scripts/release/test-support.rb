# Shared helpers for the release regression tests.

require "fileutils"
require "json"
require "open3"
require "tmpdir"
require "yaml"

ROOT = File.expand_path("../..", __dir__)
GIT = {"GIT_CONFIG_GLOBAL" => File::NULL, "GIT_CONFIG_NOSYSTEM" => "1"}.freeze
PLAN_SCRIPT = "scripts/release/plan-release.sh".freeze

def run(command, directory, env = {})
  output, status = Open3.capture2e(env, *command, chdir: directory)
  [status.success?, output]
end

def git(directory, *args)
  success, output = run(["git", "-c", "user.name=Fixture", "-c",
                         "user.email=fixture@example.invalid", "-c", "commit.gpgsign=false",
                         "-c", "tag.gpgsign=false", *args], directory, GIT)
  raise output unless success
  output
end

def expect(condition, message)
  raise message unless condition
end

# Run one named check. A failure is reported and fails the whole run.
def check(name)
  yield
  puts "PASS: #{name}"
rescue StandardError => error
  warn "FAIL: #{name} (#{error.message.strip})"
  @failed = true
end

def cargo_manifest(name, version)
  <<~TOML
    [package]
    name = "#{name}"
    version = "#{version}"
    edition = "2021"

    [dependencies]
    serde = { version = "1.0", features = ["derive"] }
  TOML
end

# Write the three files that carry the release version.
def write_versions(directory, package:, server: package, client: package)
  FileUtils.mkdir_p([File.join(directory, "clients/typescript"), File.join(directory, "clients/rust")])
  File.write(File.join(directory, "clients/typescript/package.json"),
             JSON.pretty_generate("name" => "@alternet/wss-mux-client", "version" => package) + "\n")
  File.write(File.join(directory, "Cargo.toml"), cargo_manifest("wss-mux", server))
  File.write(File.join(directory, "clients/rust/Cargo.toml"), cargo_manifest("wss-mux-client", client))
end

# A bare "origin" with a trunk branch and a working clone at its tip.
class ReleaseFixture
  attr_reader :origin, :work

  def initialize(tmp, versions)
    @origin = File.join(tmp, "origin.git")
    @work = File.join(tmp, "work")
    FileUtils.mkdir_p([@origin, @work])
    git(@origin, "init", "-q", "--bare")
    git(@origin, "symbolic-ref", "HEAD", "refs/heads/trunk")
    git(@work, "init", "-q")
    git(@work, "symbolic-ref", "HEAD", "refs/heads/trunk")
    git(@work, "remote", "add", "origin", @origin)
    install_scripts(@work)
    write_versions(@work, **versions)
    commit("Set the release version")
    git(@work, "push", "-q", "origin", "trunk")
  end

  def commit(message)
    git(@work, "add", "-A")
    git(@work, "commit", "-qm", message, "--allow-empty")
    head
  end

  def head
    git(@work, "rev-parse", "HEAD").strip
  end

  def push_tag(tag, sha = head, annotated: false, message: tag)
    if annotated
      git(@work, "tag", "-a", tag, "-m", message, sha)
    else
      git(@work, "tag", tag, sha)
    end
    git(@work, "push", "-q", "origin", "refs/tags/#{tag}")
    git(@work, "tag", "-d", tag)
  end

  def remote_tags
    git(@origin, "for-each-ref", "--format=%(refname:short) %(objectname)", "refs/tags").lines.map(&:split)
  end

  def remote_tag(tag)
    remote_tags.to_h[tag]
  end

  def install_scripts(directory)
    target = File.join(directory, "scripts/release")
    FileUtils.mkdir_p(target)
    source = File.join(ROOT, PLAN_SCRIPT)
    FileUtils.cp(source, target) if File.exist?(source)
  end
end

def with_fixture(versions = {package: "1.2.3"})
  Dir.mktmpdir("release-fixture.") do |tmp|
    yield ReleaseFixture.new(tmp, versions), tmp
  end
end

# Run a shell script in the fixture checkout and return success, log and the
# values the script wrote to GITHUB_OUTPUT.
def run_with_outputs(script, directory, tmp, env = {})
  output = File.join(tmp, "github-output")
  File.write(output, "")
  success, log = run(["bash", "-c", script], directory,
                     GIT.merge("GITHUB_OUTPUT" => output).merge(env))
  values = File.readlines(output, chomp: true).map { |line| line.split("=", 2) }.to_h
  [success, log, values]
end
