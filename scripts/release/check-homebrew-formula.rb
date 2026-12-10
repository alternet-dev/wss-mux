# Check whether a release can update the tap, or validate a freshly rendered formula.

require "ripper"

NUMBER = /0|[1-9][0-9]*/
TAG = /\Av(#{NUMBER})\.(#{NUMBER})\.(#{NUMBER})(-[0-9A-Za-z.-]+)?\z/

def formula_tag(path)
  error = "Cannot determine the current version in #{path}."
  abort error unless File.file?(path) && !File.symlink?(path)

  repo = Regexp.escape("https://github.com/#{ENV.fetch('REPO')}")
  source = %r{\Aurl "#{repo}\.git", tag: "([^"]+)", revision: "[0-9a-f]{40}"\z}
  target = /x86_64-unknown-linux-gnu|aarch64-unknown-linux-gnu|aarch64-apple-darwin/
  archive = %r{\Aurl "#{repo}/releases/download/([^/"]+)/wss-mux-\1-(?:#{target})\.tar\.gz"\z}

  # Accept only the generated statements. Unknown Ruby can change the formula's
  # version even when its URL declarations are unchanged.
  formula = File.read(path)
  abort error unless Ripper.sexp(formula)
  tags = formula.lines(chomp: true).map do |raw_line|
    line = raw_line.gsub(/\A[ \t]+|[ \t]+\z/, "")
    case line
    when "", /\A#/, "class WssMux < Formula", "end", "else", "def install", "test do",
         /\Adesc "[^"\\#]*"\z/, /\Ahomepage "#{repo}"\z/, 'license any_of: ["MIT", "Apache-2.0"]',
         /\Aon_(macos|linux|arm|intel) do\z/, "depends_on arch: :arm64", 'depends_on "rust" => :build',
         /\Asha256 "[0-9a-fA-F]{64}"\z/, "if OS.mac?",
         'system "cargo", "install", *std_cargo_args, "--bin", "wss-mux"',
         'bin.install "wss-mux"', 'doc.install "README.md", "LICENSE-MIT", "LICENSE-APACHE"',
         "expected_version = version", /\Aassert_match (version\.to_s|expected_version\.to_s), shell_output\("#\{bin\}\/wss-mux --version"\)\z/
      nil
    when source, archive
      Regexp.last_match(1)
    else
      abort error
    end
  end.compact.uniq
  abort error unless tags.one? && TAG.match?(tags.first)
  tags.first
end

path = ARGV.fetch(0)
tag = ENV.fetch("REF_NAME")
if ARGV[1] == "--rendered"
  abort "Expected #{path} to declare release #{tag}." unless formula_tag(path) == tag
  exit
end

candidate = TAG.match(tag)
unless candidate && !candidate[4]
  puts "Skipping Homebrew update for #{tag}: expected a stable vMAJOR.MINOR.PATCH tag."
  exit
end

if File.exist?(path) || File.symlink?(path)
  current = formula_tag(path)
  installed = TAG.match(current)
  candidate_key = candidate.captures.first(3).map(&:to_i) + [1]
  installed_key = installed.captures.first(3).map(&:to_i) + [installed[4] ? 0 : 1]
  if (candidate_key <=> installed_key) <= 0
    puts "Skipping Homebrew update for #{tag}: tap already has #{current}."
    exit
  end
else
  puts "Publishing Homebrew formula for #{tag}: #{path} is missing from the tap."
end

File.open(ENV.fetch("GITHUB_OUTPUT"), "a") { |output| output.puts "update=true" }
