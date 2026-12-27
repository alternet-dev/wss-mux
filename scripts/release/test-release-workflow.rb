require_relative "test-support"

WORKFLOW_PATH = File.join(ROOT, ".github/workflows/release.yml")
WORKFLOW_TEXT = File.read(WORKFLOW_PATH)
WORKFLOW = YAML.load_file(WORKFLOW_PATH)
JOBS = WORKFLOW.fetch("jobs")
RELEASE_CI = YAML.load_file(File.join(ROOT, ".github/workflows/release-ci.yml")).fetch("jobs")
PLAN_TAG = "${{ needs.plan.outputs.tag }}".freeze
RELEASE_GUARD = "needs.plan.outputs.release == 'true'".freeze
PUBLISH_JOBS = %w[build build-binaries npm-publish cargo-publish].freeze
VERSION_FILES = %w[Cargo.toml clients/rust/Cargo.toml clients/typescript/package.json].freeze

def step(job, name)
  JOBS.fetch(job).fetch("steps").find { |item| item["name"] == name } ||
    raise("Missing step: #{name}")
end

def script(job, name, directory, env = {})
  run(["bash", "-c", step(job, name).fetch("run")], directory, env)
end

def needs(job)
  Array(JOBS.fetch(job)["needs"])
end

def depends_on?(job, target)
  needs(job).include?(target) || needs(job).any? { |dependency| depends_on?(dependency, target) }
end

check("run on pushes to trunk that change a version file") do
  trigger = WORKFLOW["on"] || WORKFLOW[true]
  expect(trigger.is_a?(Hash) && (trigger.keys - %w[push workflow_dispatch]).empty?, "unexpected triggers: #{trigger.inspect}")
  push = trigger.fetch("push")
  expect(!push.key?("tags") && !push.key?("tags-ignore"), "a tag must not start a release")
  expect(push["branches"] == ["trunk"], "expected the push trigger to be limited to trunk")
  expect(Array(push["paths"]).sort == VERSION_FILES, "expected paths to name the version files: #{push['paths'].inspect}")
end

check("keep the workflow file name and the npm trusted publisher job") do
  expect(File.basename(WORKFLOW_PATH) == "release.yml" && File.file?(WORKFLOW_PATH), "release.yml is missing")
  expect(JOBS.fetch("npm-publish").dig("permissions", "id-token") == "write", "npm publishing needs id-token: write")
end

check("no job reads the pushed ref for the version or tag") do
  hits = WORKFLOW_TEXT.scan(/github\.ref\w*|GITHUB_REF\w*/).uniq
  expect(hits.empty?, "found #{hits.join(', ')}")
end

check("plan runs first with read-only access and exposes the release decision") do
  plan = JOBS.fetch("plan")
  expect(JOBS.keys.first == "plan" && !plan.key?("needs"), "plan must be the first job and need nothing")
  expect(plan["permissions"] == {"contents" => "read"}, "plan must only read contents")
  expect(plan.fetch("outputs").keys.sort == %w[release tag version], "plan must expose version, tag and release")
  expect(!JOBS.key?("validate-release"), "the ancestry job is replaced by the plan job")
  expect(step("plan", "Plan release").fetch("run").include?("scripts/release/plan-release.sh"),
         "plan must call the planning script")
end

check("tag creates the tag with the workflow token under a version lock") do
  tag = JOBS.fetch("tag")
  expect(needs("tag") == ["plan"] && tag["if"] == RELEASE_GUARD, "tag must wait for plan and a release decision")
  expect(tag["permissions"] == {"contents" => "write"}, "tag needs contents: write")
  concurrency = tag.fetch("concurrency")
  expect(concurrency["group"].include?("needs.plan.outputs.version") && concurrency["cancel-in-progress"] != true,
         "expected a lock keyed on the version that does not cancel a running tag job")
  expect(step("tag", "Create release tag").dig("env", "TAG") == PLAN_TAG, "expected the tag from plan")
  expect(!tag.to_s.match?(/secrets\.(?!GITHUB_TOKEN)|vars\.|create-github-app-token/),
         "tagging must use the workflow token only")
end

check("every release job waits for the tag and a release decision") do
  (JOBS.keys - %w[plan tag]).each do |job|
    expect(depends_on?(job, "tag"), "#{job} can run before the tag exists")
    expect(JOBS.fetch(job)["if"].to_s.include?(RELEASE_GUARD), "#{job} does not check the release decision")
  end
end

check("publish jobs depend on tag and plan directly") do
  PUBLISH_JOBS.each do |job|
    expect((%w[plan tag] - needs(job)).empty?, "#{job} needs plan and tag, has #{needs(job).inspect}")
    expect(JOBS.fetch(job)["if"].include?("needs.tag.outputs.release == 'true'"),
           "#{job} must wait for the tag job to confirm ownership")
  end
end

check("jobs list every job whose outputs they read") do
  JOBS.each do |name, job|
    read = job.to_s.scan(/needs\.([\w-]+)\./).flatten.uniq
    expect((read - needs(name)).empty?, "#{name} reads #{(read - needs(name)).join(', ')} without needing it")
  end
end

check("every release job reads the tag from plan") do
  JOBS.each do |name, job|
    values = ([job["env"]] + job.fetch("steps", []).map { |item| item["env"] }).compact
    values.each do |env|
      expect(!env.key?("REF_NAME") || env["REF_NAME"] == PLAN_TAG, "#{name} sets REF_NAME to #{env['REF_NAME']}")
    end
  end
  expect(JOBS.fetch("homebrew-tap").dig("env", "REF_NAME") == PLAN_TAG, "homebrew-tap must use the planned tag")
  expect(step("build-binaries", "Package tarball").dig("env", "REF_NAME") == PLAN_TAG, "tarballs must use the planned tag")
  expect(step("github-release", "Create or update GitHub Release").dig("env", "REF_NAME") == PLAN_TAG,
         "the GitHub release must use the planned tag")
  expect(step("npm-publish", "Publish to npm (with provenance via OIDC)").dig("env", "REF_NAME") == PLAN_TAG,
         "npm must compare package.json with the planned tag")
  expect(step("cargo-publish", "Publish to crates.io").dig("env", "REF_NAME") == PLAN_TAG,
         "cargo must compare Cargo.toml with the planned tag")
end

check("check out the released commit in every job") do
  JOBS.each do |name, job|
    job.fetch("steps").each do |item|
      next unless item["uses"].to_s.start_with?("actions/checkout@") && !item.dig("with", "repository")

      expect(item.dig("with", "ref") == "${{ github.sha }}", "#{name} does not check out github.sha")
    end
  end
end

check("tag the image with the planned tag") do
  metadata = JOBS.fetch("manifest").fetch("steps").find { |item| item["id"] == "meta" }.fetch("with")
  expect(metadata.fetch("tags").include?("type=raw,value=#{PLAN_TAG}"), "expected the image tag to come from plan")
  expect(!metadata.fetch("tags").include?("type=ref"), "the image tag must not follow the pushed ref")
end

check("rebuilds can refresh their same-run digest and binary artifacts") do
  %w[build build-binaries].each do |job|
    upload = JOBS.fetch(job).fetch("steps").find { |item| item["uses"].to_s.start_with?("actions/upload-artifact@") }
    expect(upload.dig("with", "overwrite") == true, "#{job} must be able to upload its artifact on retry")
  end
end

check("plan fails when the package and Cargo versions differ") do
  with_fixture(package: "1.2.3", server: "1.2.4") do |fixture, tmp|
    success, log, values = run_with_outputs(step("plan", "Plan release").fetch("run"), fixture.work, tmp)
    expect(!success && values.empty?, "expected the plan step to fail: #{log}")
    expect(log.include?("Cargo.toml: 1.2.4") && log.include?("clients/typescript/package.json: 1.2.3"),
           "expected each source and value in: #{log}")
  end
end

check("plan releases nothing when the tag already exists") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    fixture.push_tag("v1.2.3")
    fixture.commit("Trunk moved on")
    git(fixture.work, "push", "-q", "origin", "trunk")
    success, log, values = run_with_outputs(step("plan", "Plan release").fetch("run"), fixture.work, tmp)
    expect(success, log)
    expect(values == {"version" => "1.2.3", "tag" => "v1.2.3", "release" => "false"}, "unexpected outputs: #{values.inspect}")
  end
end

check("the tag job uploads a same-run record before pushing the tag") do
  steps = JOBS.fetch("tag").fetch("steps")
  prepare = step("tag", "Prepare release tag")
  upload = step("tag", "Record prepared tag")
  create = step("tag", "Create release tag")
  expect(steps.index(prepare) < steps.index(upload) && steps.index(upload) < steps.index(create),
         "the tag record must be stored before the push")
  expect(upload.fetch("uses").start_with?("actions/upload-artifact@"), "record must belong to this workflow run")
  expect(upload.dig("with", "name") == "${{ steps.prepare.outputs.record_name }}", "record must name the tag object")
  expect(upload.dig("with", "if-no-files-found") == "error", "a missing record file must stop the tag job")
end

check("tag step requires a record, repeats safely and refuses another commit") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    run_step = step("tag", "Create release tag").fetch("run")
    released = fixture.head
    env = release_records(tmp).merge("TAG" => "v1.2.3", "GITHUB_SHA" => released, "GITHUB_RUN_ID" => "42",
                                     "GITHUB_RUN_ATTEMPT" => "1", "RUNNER_TEMP" => tmp)
    prepare = step("tag", "Prepare release tag").fetch("run")
    success, log, values = run_with_outputs(prepare, fixture.work, tmp, env)
    expect(success && fixture.remote_tags.empty?, "preparing the tag must not push it: #{log}")
    object = git(fixture.work, "rev-parse", "refs/tags/v1.2.3").strip
    expect(values["record_name"] == "release-tag-#{object}", "expected the record to name the prepared tag")
    success, log, = run_with_outputs(run_step, fixture.work, tmp, env)
    expect(!success && fixture.remote_tags.empty?, "the tag must not be pushed without a record: #{log}")
    release_records(tmp, "42" => [tag_record(object)])
    success, log, values = run_with_outputs(run_step, fixture.work, tmp, env)
    expect(success && values["release"] == "true", "expected tag creation to authorize the release: #{log}")
    expect(fixture.remote_tag("v1.2.3") == object, "the pushed tag must be the recorded object")
    expect(git(fixture.origin, "rev-parse", "#{object}^{}").strip == released, "tag points at the wrong commit")
    success, log, values = run_with_outputs(run_step, fixture.work, tmp, env.merge("GITHUB_RUN_ATTEMPT" => "2"))
    expect(success && values["release"] == "true", "expected the original run to resume: #{log}")
    success, log, values = run_with_outputs(run_step, fixture.work, tmp, env.merge("GITHUB_RUN_ID" => "43"))
    expect(success && values["release"] == "false", "expected another run to skip the release: #{log}")
    other = fixture.commit("Another commit")
    git(fixture.work, "push", "-q", "origin", "trunk")
    success, log, = run_with_outputs(run_step, fixture.work, tmp, env.merge("GITHUB_SHA" => other))
    expect(!success, "expected an existing tag on another commit to fail: #{log}")
    expect(fixture.remote_tag("v1.2.3") == object, "the existing tag must not move")
  end
end

check("tag step skips a version tagged by someone else after planning") do
  with_fixture(package: "1.2.3") do |fixture, tmp|
    fixture.push_tag("v1.2.3")
    env = {"TAG" => "v1.2.3", "GITHUB_SHA" => fixture.head, "GITHUB_RUN_ID" => "42", "GITHUB_RUN_ATTEMPT" => "1"}
    success, log, values = run_with_outputs(step("tag", "Create release tag").fetch("run"), fixture.work, tmp, env)
    expect(success && values["release"] == "false", "expected the existing tag to stop publication: #{log}")
    expect(fixture.remote_tag("v1.2.3") == fixture.head, "the existing tag must not move")
  end
end

check("release CI dry run reads contents and publishes nothing") do
  job = RELEASE_CI.fetch("release-dry-run")
  expect(job["permissions"] == {"contents" => "read"}, "the dry run must only read contents")
  commands = job.fetch("steps").map { |item| item["run"].to_s }.join("\n")
  expect(commands.include?("#{PLAN_SCRIPT} --dry-run"), "expected the dry run to call the planning script")
  expect(!commands.match?(/git (push|tag)|docker|npm publish|cargo publish|gh (release|api)/), "the dry run must not publish")
end

check("release CI lints the workflows and runs every release test") do
  commands = RELEASE_CI.values.flat_map { |job| job.fetch("steps").map { |item| item["run"].to_s } }.join("\n")
  expect(commands.include?(".github/workflows/*.yml") && commands.include?("actionlint"), "expected actionlint on every workflow")
  %w[test-release-workflow.rb test-plan-release.rb test-homebrew-tap.sh].each do |test|
    expect(commands.include?("scripts/release/#{test}"), "release CI does not run #{test}")
  end
end

Dir.mktmpdir("release-workflow.") do |tmp|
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

  digests = File.join(tmp, "digests")
  FileUtils.mkdir_p(digests)
  %w[a b].each { |digit| File.write(File.join(digests, digit * 64), "") }
  image = "ghcr.io/alternet-dev/wss-mux"
  image_tags = ["#{image}:v1.10.0", "#{image}:latest"]
  mock(bin, "docker", <<~'SH')
    [[ "$1 $2" == "buildx imagetools" ]]
    case "$3:$4" in
      create:--dry-run) printf '%s\n' "$PLANNED_MANIFEST" ;;
      create:-t)
        shift 3
        while [[ "$1" == -t ]]; do
          printf '%s\n' "$2" >> "$GITHUB_OUTPUT"
          shift 2
        done
        [[ "$#" == 2 && "$1" == "$REGISTRY_IMAGE@sha256:"* && "$2" == "$REGISTRY_IMAGE@sha256:"* ]]
        ;;
      inspect:--raw)
        manifest="$VERSION_MANIFEST"
        [[ "$5" != *:latest ]] || manifest="$LATEST_MANIFEST"
        case "$manifest" in
          missing) printf 'ERROR: %s: not found\n' "$5" >&2; exit 1 ;;
          denied) printf 'ERROR: access denied\n' >&2; exit 1 ;;
          *) printf '%s' "$manifest" ;;
        esac
        ;;
      *) exit 2 ;;
    esac
  SH
  planned = '{"schemaVersion":2,"manifests":[{"digest":"sha256:planned"}]}'
  previous = '{"schemaVersion":2,"manifests":[{"digest":"sha256:previous"}]}'
  [
    ["publish missing image tags", "missing", "missing", image_tags, nil],
    ["skip an identical version and latest on retry", planned, planned, [], nil],
    ["update latest by itself when the version already matches", planned, previous, [image_tags.last], nil],
    ["fail if a published version manifest differs", previous, previous, [], "differs"],
    ["fail when the version manifest cannot be read", "denied", "missing", [], "access denied"]
  ].each do |description, version, latest, pushes, error|
    check(description) do
      File.write(output, "")
      success, log = script("manifest", "Create manifest list and push", digests,
                            local_env.merge("REGISTRY_IMAGE" => image, "PLANNED_MANIFEST" => planned,
                                            "VERSION_MANIFEST" => version, "LATEST_MANIFEST" => latest,
                                            "DOCKER_METADATA_OUTPUT_JSON" => JSON.generate(tags: image_tags)))
      expect(success == error.nil?, "unexpected publication result: #{log}")
      expect(File.readlines(output, chomp: true) == pushes, "expected only these tags to be pushed: #{pushes.inspect}")
      expect(!error || log.include?(error), "expected the error to mention #{error}: #{log}")
    end
  end

  check("package identical inputs as identical archives") do
    target = "aarch64-unknown-linux-gnu"
    cargo_target = File.join(source, "cargo-build")
    stage = File.join(cargo_target, target, "release")
    FileUtils.mkdir_p(stage)
    File.write(File.join(stage, "wss-mux"), "fixture binary")
    %w[LICENSE-MIT LICENSE-APACHE README.md].each do |file|
      FileUtils.cp(File.join(ROOT, file), source)
    end
    env = GIT.merge("TARGET" => target, "REF_NAME" => "v1.10.0", "CARGO_TARGET_DIR" => cargo_target)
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

GUARD_PATH = File.join(ROOT, ".github/workflows/release-guard.yml")
GUARD_STEP = "Cancel a release run that did not start from a push to trunk".freeze

def guard
  YAML.load_file(GUARD_PATH)
end

def guard_job
  guard.fetch("jobs").values.first
end

check("the guard watches every Release run from the default branch") do
  expect(File.file?(GUARD_PATH), "release-guard.yml is missing")
  trigger = guard["on"] || guard[true]
  expect(trigger.keys == ["workflow_run"], "the guard must only react to workflow runs: #{trigger.inspect}")
  expect(trigger["workflow_run"]["workflows"] == [WORKFLOW.fetch("name")],
         "the guard must watch the #{WORKFLOW['name']} workflow by name")
  expect(trigger["workflow_run"]["types"].sort == %w[in_progress requested],
         "the guard must act on initial requests and reruns, which only reach in_progress")
end

check("the guard can only cancel runs and runs no code from the run it checks") do
  expect(guard["permissions"] == {}, "the guard must grant nothing by default")
  expect(guard.fetch("jobs").size == 1 && guard_job["permissions"] == {"actions" => "write"},
         "the guard job needs actions: write and nothing else")
  expect(guard_job.fetch("steps").none? { |item| item.key?("uses") }, "the guard must not check out or run actions")
  expect(!guard_job.to_s.match?(/secrets\.|vars\.|create-github-app-token/), "the guard must use the workflow token only")
  commands = guard_job.fetch("steps").map { |item| item["run"].to_s }.join
  expect(!commands.include?("${{"), "run data must reach the shell through env, not through expressions")
end

def run_guard(tmp, event:, ref:, repository: "alternet-dev/wss-mux", attempt: 1, states: ["completed cancelled"], cancel_fails: false)
  bin = File.join(tmp, "bin")
  FileUtils.mkdir_p(bin)
  calls = File.join(tmp, "calls")
  state_file = File.join(tmp, "states")
  File.write(calls, "")
  File.write(state_file, states.join("\n") + "\n")
  mock(bin, "sleep", "exit 0")
  mock(bin, "gh", <<~'SH')
    echo "$*" >> "$FIXTURE_CALLS"
    if [[ $* == *"--method POST"* ]]; then
      [[ -z ${FIXTURE_CANCEL_FAILS:-} ]] || { echo "cancel refused" >&2; exit 1; }
      exit 0
    fi
    if [[ $RUN_ATTEMPT != 1 && $2 != "repos/$REPOSITORY/actions/runs/$RUN_ID/attempts/$RUN_ATTEMPT" ]]; then
      echo "completed cancelled"
      exit 0
    fi
    head -n 1 "$FIXTURE_STATES"
    if [[ $(wc -l < "$FIXTURE_STATES") -gt 1 ]]; then
      tail -n +2 "$FIXTURE_STATES" > "$FIXTURE_STATES.next"
      mv "$FIXTURE_STATES.next" "$FIXTURE_STATES"
    fi
  SH
  env = {"PATH" => "#{bin}:#{ENV.fetch('PATH')}", "FIXTURE_CALLS" => calls, "FIXTURE_STATES" => state_file,
         "GH_TOKEN" => "fixture", "REPOSITORY" => "alternet-dev/wss-mux", "RUN_ID" => "4242",
         "RUN_ATTEMPT" => attempt.to_s, "RUN_EVENT" => event, "RUN_REF" => ref, "RUN_REPOSITORY" => repository,
         "FIXTURE_CANCEL_FAILS" => (cancel_fails ? "1" : nil)}
  command = guard_job.fetch("steps").find { |item| item["name"] == GUARD_STEP }.fetch("run")
  success, log = run(["bash", "-c", command], tmp, env)
  [success, log, File.readlines(calls, chomp: true)]
end

check("the guard leaves a push to trunk alone") do
  Dir.mktmpdir("guard.") do |tmp|
    success, log, calls = run_guard(tmp, event: "push", ref: "trunk")
    expect(success && calls.empty?, "expected no API calls for a trunk push: #{log} #{calls.inspect}")
  end
end

check("the guard confirms cancellation for the current attempt of a tag-triggered run") do
  Dir.mktmpdir("guard.") do |tmp|
    success, log, calls = run_guard(tmp, event: "push", ref: "v9.9.9", attempt: 2,
                                   states: ["in_progress ", "completed cancelled"])
    expect(success, "expected the rerun to be cancelled: #{log}")
    reads = calls.select { |call| call.start_with?("api repos/") }
    expected = "api repos/alternet-dev/wss-mux/actions/runs/4242/attempts/2 --jq"
    expect(reads.size == 2 && reads.all? { |call| call.start_with?(expected) },
           "expected to confirm cancellation of attempt 2 without reading the previous attempt: #{calls.inspect}")
  end
  expect(guard_job.fetch("steps").first.dig("env", "RUN_ATTEMPT") == "${{ github.event.workflow_run.run_attempt }}",
         "expected the attempt number from the event")
end

[
  ["a tag pushed on an old branch", {event: "push", ref: "v9.9.9"}],
  ["a push to another branch", {event: "push", ref: "release/old"}],
  ["a manual run on trunk", {event: "workflow_dispatch", ref: "trunk"}],
  ["a trunk push from another repository", {event: "push", ref: "trunk", repository: "someone/wss-mux"}]
].each do |description, options|
  check("the guard cancels #{description} and waits for the cancellation") do
    Dir.mktmpdir("guard.") do |tmp|
      success, log, calls = run_guard(tmp, **options, states: ["in_progress ", "in_progress ", "completed cancelled"])
      expect(success, "expected the guard to succeed once the run is cancelled: #{log}")
      posts = calls.select { |call| call.include?("--method POST") }
      expect(posts.size >= 1 && posts.all? { |call| call.include?("repos/alternet-dev/wss-mux/actions/runs/4242/cancel") },
             "expected a cancel request for run 4242: #{calls.inspect}")
      expect(calls.size > posts.size, "expected the guard to read the run state back: #{calls.inspect}")
    end
  end
end

check("the guard fails when the run finished before it could cancel") do
  Dir.mktmpdir("guard.") do |tmp|
    success, log, = run_guard(tmp, event: "push", ref: "v9.9.9", states: ["completed success"])
    expect(!success && log.include?("finished as success"), "expected a failure naming the conclusion: #{log}")
  end
end

check("the guard fails when the run stays active") do
  Dir.mktmpdir("guard.") do |tmp|
    success, log, = run_guard(tmp, event: "push", ref: "v9.9.9", states: ["in_progress "])
    expect(!success && log.include?("still active"), "expected a failure for a run that is not cancelled: #{log}")
  end
end

check("the guard reports a refused cancel request") do
  Dir.mktmpdir("guard.") do |tmp|
    success, log, = run_guard(tmp, event: "push", ref: "v9.9.9", states: ["in_progress "], cancel_fails: true)
    expect(!success && log.include?("cancel refused"), "expected the API error in the log: #{log}")
  end
end

exit 1 if @failed
