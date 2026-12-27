# Run plan-release.sh against fixture version files and a temporary git remote.

require_relative "test-support"

RETRY_ENV = {"GITHUB_RUN_ID" => "42", "GITHUB_RUN_ATTEMPT" => "2"}.freeze

def plan(fixture, tmp, *flags, env: {})
  run_with_outputs("bash #{PLAN_SCRIPT} #{flags.join(' ')}", fixture.work, tmp, env)
end

def expect_plan(values, version, release)
  expect(values == {"version" => version, "tag" => "v#{version}", "release" => release.to_s},
         "unexpected plan outputs: #{values.inspect}")
end

check("plan a release when every source agrees and no tag exists") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    success, log, values = plan(fixture, tmp)
    expect(success, log)
    expect_plan(values, "1.2.3", true)
    expect(fixture.remote_tags.empty?, "planning must not create a tag")
  end
end

check("plan a prerelease with its full tag") do
  with_fixture(package: "1.3.0-rc.1") do |fixture, tmp|
    success, log, values = plan(fixture, tmp)
    expect(success, log)
    expect_plan(values, "1.3.0-rc.1", true)
  end
end

{
  "clients/typescript/package.json" => {package: "1.2.4", server: "1.2.3", client: "1.2.3"},
  "Cargo.toml" => {package: "1.2.3", server: "1.2.4", client: "1.2.3"},
  "clients/rust/Cargo.toml" => {package: "1.2.3", server: "1.2.3", client: "1.2.4"}
}.each do |source, versions|
  check("fail when #{source} differs from the other sources") do
    with_fixture(versions) do |fixture, tmp|
      success, log, values = plan(fixture, tmp)
      expect(!success, "expected a version mismatch to fail")
      expect(values.empty?, "a failed plan must not write outputs: #{values.inspect}")
      {"clients/typescript/package.json" => versions[:package], "Cargo.toml" => versions[:server],
       "clients/rust/Cargo.toml" => versions[:client]}.each do |name, version|
        expect(log.match?(/#{Regexp.escape(name)}: #{Regexp.escape(version)}$/), "missing #{name} #{version} in: #{log}")
      end
    end
  end
end

check("read the package version, not a dependency version") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    File.write(File.join(fixture.work, "Cargo.toml"), <<~TOML)
      [dependencies]
      serde = { version = "9.9.9" }
      [package]
      name = "wss-mux"
      version = "1.2.3"
    TOML
    fixture.commit("Reorder the manifest")
    git(fixture.work, "push", "-q", "origin", "trunk")
    success, log, values = plan(fixture, tmp)
    expect(success, log)
    expect_plan(values, "1.2.3", true)
  end
end

["1.2", "v1.2.3", "1.2.3+build.5", "latest"].each do |version|
  check("reject the version #{version.inspect}") do
    with_fixture(package: version) do |fixture, tmp|
      success, log, values = plan(fixture, tmp)
      expect(!success && values.empty?, "expected #{version} to be rejected: #{log}")
      expect(log.include?("not a valid release version"), "missing version error: #{log}")
    end
  end
end

check("release nothing when the tag already exists on another commit") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    earlier = fixture.head
    fixture.commit("Later trunk commit")
    git(fixture.work, "push", "-q", "origin", "trunk")
    fixture.push_tag("v1.2.3", earlier)
    success, log, values = plan(fixture, tmp)
    expect(success, log)
    expect_plan(values, "1.2.3", false)
    expect(log.include?("already exists"), "missing tag notice: #{log}")
    expect(fixture.remote_tag("v1.2.3") == earlier, "the existing tag must not move")
  end
end

check("release nothing when an annotated tag already exists") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    fixture.push_tag("v1.2.3", fixture.head, annotated: true)
    success, log, values = plan(fixture, tmp)
    expect(success, log)
    expect_plan(values, "1.2.3", false)
  end
end

check("resume a tagged commit after trunk moved on") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    fixture.push_tag("v1.2.3", annotated: true, message: "Workflow release tag")
    env = release_records(tmp, "42" => [tag_record(fixture.remote_tag("v1.2.3"))])
    fixture.commit("Trunk moved on")
    git(fixture.work, "push", "-q", "origin", "trunk")
    git(fixture.work, "reset", "-q", "--hard", "HEAD~1")
    success, log, values = plan(fixture, tmp, env: env.merge(RETRY_ENV))
    expect(success, log)
    expect_plan(values, "1.2.3", true)
  end
end

check("fail on a tagged commit that is not reachable from trunk") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    git(fixture.work, "checkout", "-q", "-b", "feature")
    write_versions(fixture.work, package: "1.2.4")
    fixture.commit("Bump the version off trunk")
    fixture.push_tag("v1.2.4")
    success, log, values = plan(fixture, tmp)
    expect(!success && values.empty?, "expected a hand-tagged off-trunk commit to fail: #{log}")
    expect(log.include?("not reachable from trunk"), "missing reachability error: #{log}")
  end
end

check("a preexisting lightweight tag on the trunk tip is a no-op") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    fixture.push_tag("v1.2.3")
    [{"GITHUB_RUN_ID" => "42", "GITHUB_RUN_ATTEMPT" => "1"}, RETRY_ENV].each do |env|
      success, log, values = plan(fixture, tmp, env: env)
      expect(success, log)
      expect_plan(values, "1.2.3", false)
    end
  end
end

check("resume only a retry with a live record for the exact tag in the same run") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    fixture.push_tag("v1.2.3", annotated: true, message: "Release run: 42")
    object = fixture.remote_tag("v1.2.3")
    records = {"42" => [tag_record(object)]}
    [
      [RETRY_ENV.merge("GITHUB_RUN_ATTEMPT" => "1"), records, false],
      [RETRY_ENV.merge("GITHUB_RUN_ID" => "43"), records, false],
      [RETRY_ENV, {"42" => [tag_record(object, expired: true)]}, false],
      [RETRY_ENV, {"42" => [tag_record(fixture.head)]}, false],
      [RETRY_ENV, records, true]
    ].each do |env, stored, release|
      success, log, values = plan(fixture, tmp, env: release_records(tmp, stored).merge(env))
      expect(success, log)
      expect_plan(values, "1.2.3", release)
    end
  end
end

check("a matching tag annotation without a workflow record is a no-op on retry") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    fixture.push_tag("v1.2.3", annotated: true, message: "Release run: 42")
    success, log, values = plan(fixture, tmp, env: release_records(tmp).merge(RETRY_ENV))
    expect(success, log)
    expect_plan(values, "1.2.3", false)
  end
end

check("fail closed when a workflow record cannot be read") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    fixture.push_tag("v1.2.3", annotated: true, message: "Release run: 42")
    env = release_records(tmp).merge(RETRY_ENV)
    mock(File.join(tmp, "bin"), "curl", "exit 1")
    success, log, values = plan(fixture, tmp, env: env)
    expect(!success && values.empty?, "expected the record lookup failure to stop planning: #{log}")
  end
end

check("a pull request dry run never resumes an existing release") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    fixture.push_tag("v1.2.3", annotated: true, message: "Release run: 42")
    success, log, values = plan(fixture, tmp, "--dry-run", env: RETRY_ENV)
    expect(success, log)
    expect_plan(values, "1.2.3", false)
  end
end

check("fail when this commit is not the tip of trunk") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    fixture.commit("Newer trunk commit")
    git(fixture.work, "push", "-q", "origin", "trunk")
    git(fixture.work, "reset", "-q", "--hard", "HEAD~1")
    success, log, values = plan(fixture, tmp)
    expect(!success && values.empty?, "expected a stale commit to fail: #{log}")
    expect(log.include?("not the tip of trunk"), "missing tip error: #{log}")
  end
end

check("fail when this commit is not reachable from trunk") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    git(fixture.work, "checkout", "-q", "-b", "feature")
    write_versions(fixture.work, package: "1.2.4")
    fixture.commit("Bump the version off trunk")
    git(fixture.work, "push", "-q", "origin", "feature")
    [{}, {"RELEASE_BRANCH" => "feature", "RELEASE_REMOTE" => "origin"}].each do |env|
      success, log, values = plan(fixture, tmp, env: env)
      expect(!success && values.empty?, "expected an off-trunk commit to fail: #{log}")
      expect(log.include?("not reachable from trunk"), "missing reachability error: #{log}")
    end
    expect(fixture.remote_tags.empty?, "an off-trunk commit must not be tagged")
  end
end

check("fail on a shallow checkout that cannot prove ancestry") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    shallow = File.join(tmp, "shallow")
    git(tmp, "clone", "-q", "--depth", "1", "file://#{fixture.origin}", shallow)
    fixture.install_scripts(shallow)
    success, log, values = run_with_outputs("bash #{PLAN_SCRIPT}", shallow, tmp)
    expect(!success && values.empty?, "expected a shallow checkout to fail: #{log}")
    expect(log.include?("full history"), "missing shallow checkout error: #{log}")
  end
end

check("fail instead of assuming no tag when the remote cannot be read") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    git(fixture.work, "remote", "set-url", "origin", File.join(tmp, "missing.git"))
    success, log, values = plan(fixture, tmp)
    expect(!success && values.empty?, "expected an unreadable remote to fail: #{log}")
    expect(log.include?("Cannot read tags from origin"), "missing remote error: #{log}")
  end
end

check("dry run reports the plan for a commit that is not on trunk") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    git(fixture.work, "checkout", "-q", "-b", "pull-request")
    write_versions(fixture.work, package: "1.2.4")
    fixture.commit("Bump the version")
    summary = File.join(tmp, "summary")
    success, log, values = plan(fixture, tmp, "--dry-run", env: {"GITHUB_STEP_SUMMARY" => summary})
    expect(success, log)
    expect_plan(values, "1.2.4", true)
    expect(fixture.remote_tags.empty?, "a dry run must not create a tag")
    report = File.read(summary)
    expect(["1.2.4", "v1.2.4", "release"].all? { |text| report.include?(text) }, "incomplete report: #{report}")
  end
end

check("dry run reports an existing tag as no release") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    fixture.push_tag("v1.2.3")
    fixture.commit("Unrelated change")
    success, log, values = plan(fixture, tmp, "--dry-run")
    expect(success, log)
    expect_plan(values, "1.2.3", false)
  end
end

check("dry run still rejects mismatched versions") do
  with_fixture(package: "1.2.3", server: "1.2.4") do |fixture, tmp|
    success, log, values = plan(fixture, tmp, "--dry-run")
    expect(!success && values.empty?, "expected a dry run to reject a mismatch: #{log}")
    expect(log.include?("Release versions disagree"), "missing mismatch error: #{log}")
  end
end

exit 1 if @failed
