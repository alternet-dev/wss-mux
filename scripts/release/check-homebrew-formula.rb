# Check whether a release can update the tap, or validate a freshly rendered formula.

require "ripper"

NUMBER = /0|[1-9][0-9]*/
TAG = /\Av(#{NUMBER})\.(#{NUMBER})\.(#{NUMBER})(-[0-9A-Za-z.-]+)?\z/
FORMULA_CLASS = "class WssMux < Formula"
RENDERED_URLS = [
  ["on_macos do", "source"],
  ["on_linux do", "on_intel do", "x86_64-unknown-linux-gnu"],
  ["on_linux do", "on_arm do", "aarch64-unknown-linux-gnu"]
].sort.freeze

# Recognize non-URL statements from generated formulas, including legacy version reads.
FORMULA_LINES = [
  "", "else", /\A#/, /\Adesc "[^"\\#]*"\z/, /\Asha256 "[0-9a-fA-F]{64}"\z/,
  'license any_of: ["MIT", "Apache-2.0"]', 'depends_on arch: :arm64', 'depends_on "rust" => :build',
  'bin.install "wss-mux"', 'system "cargo", "install", *std_cargo_args, "--bin", "wss-mux"',
  'doc.install "README.md", "LICENSE-MIT", "LICENSE-APACHE"',
  'assert_match version.to_s, shell_output("#{bin}/wss-mux --version")',
  'expected_version = version', 'assert_match expected_version.to_s, shell_output("#{bin}/wss-mux --version")'
].freeze

def formula_tag(path, rendered: false)
  error = "Cannot determine the current version in #{path}."
  abort error unless File.file?(path) && !File.symlink?(path)
  formula = File.read(path)
  abort error unless Ripper.sexp(formula)

  repo = Regexp.escape("https://github.com/#{ENV.fetch('REPO')}")
  source = %r{\Aurl "#{repo}\.git", tag: "([^"]+)", revision: "[0-9a-f]{40}"\z}
  archive = %r{\Aurl "#{repo}/releases/download/([^/"]+)/wss-mux-\1-([a-zA-Z0-9_.-]+)\.tar\.gz"\z}
  homepage = %r{\Ahomepage "#{repo}"\z}

  blocks, tags, urls = [], [], []
  formula.each_line do |raw_line|
    line = raw_line.strip
    case line
    when FORMULA_CLASS, "def install", "if OS.mac?", "test do", /\Aon_(macos|linux|intel|arm) do\z/
      blocks << line
    when "end"
      blocks.pop
    when source, archive
      abort error unless blocks.first == FORMULA_CLASS
      tags << Regexp.last_match(1)
      urls << blocks.drop(1) + [Regexp.last_match(2) || "source"]
    when homepage, *FORMULA_LINES
      next
    else
      abort error
    end
  end
  tags.uniq!
  abort error unless tags.one? && TAG.match?(tags.first)
  abort error if rendered && urls.sort != RENDERED_URLS
  tags.first
end

path = ARGV.fetch(0)
tag = ENV.fetch("REF_NAME")
if ARGV[1] == "--rendered"
  abort "Expected #{path} to declare release #{tag}." unless formula_tag(path, rendered: true) == tag
  exit
end

candidate = TAG.match(tag)
unless candidate && !candidate[4]
  puts "Skipping Homebrew update for #{tag}: expected a stable vMAJOR.MINOR.PATCH tag."
  exit
end

directory = File.dirname(path)
abort "Cannot publish through a symlinked formula directory: #{directory}." if File.symlink?(directory)
if File.exist?(path) || File.symlink?(path)
  current = formula_tag(path)
  installed = TAG.match(current)
  comparison = candidate.captures.first(3).map(&:to_i) <=> installed.captures.first(3).map(&:to_i)
  if comparison < 0 || (comparison == 0 && !installed[4])
    puts "Skipping Homebrew update for #{tag}: tap already has #{current}."
    exit
  end
else
  puts "Publishing Homebrew formula for #{tag}: #{path} is missing from the tap."
end

File.open(ENV.fetch("GITHUB_OUTPUT"), "a") { |output| output.puts "update=true" }
