# Check whether a release can update the tap, or validate a freshly rendered formula.

NUMBER = /0|[1-9][0-9]*/
TAG = /\Av(#{NUMBER})\.(#{NUMBER})\.(#{NUMBER})(-[0-9A-Za-z.-]+)?\z/

# Recognize the renderer's non-URL statements, including the test's version read.
FORMULA_LINES = [
  "", "class WssMux < Formula", "end", "else", "def install", "if OS.mac?", "test do",
  /\A#/, /\Aon_[a-z][a-z0-9_]* do\z/, /\Adesc "[^"\\#]*"\z/, /\Asha256 "[0-9a-fA-F]{64}"\z/,
  'license any_of: ["MIT", "Apache-2.0"]', 'depends_on arch: :arm64', 'depends_on "rust" => :build',
  'bin.install "wss-mux"', 'system "cargo", "install", *std_cargo_args, "--bin", "wss-mux"',
  'doc.install "README.md", "LICENSE-MIT", "LICENSE-APACHE"',
  'assert_match version.to_s, shell_output("#{bin}/wss-mux --version")'
].freeze

def formula_tag(path)
  error = "Cannot determine the current version in #{path}."
  abort error unless File.file?(path) && !File.symlink?(path)

  repo = Regexp.escape("https://github.com/#{ENV.fetch('REPO')}")
  source = %r{\Aurl "#{repo}\.git", tag: "([^"]+)", revision: "[0-9a-f]{40}"\z}
  archive = %r{\Aurl "#{repo}/releases/download/([^/"]+)/wss-mux-\1-[a-zA-Z0-9_.-]+\.tar\.gz"\z}
  homepage = %r{\Ahomepage "#{repo}"\z}

  tags = []
  File.foreach(path) do |raw_line|
    case raw_line.strip
    when source, archive
      tags << Regexp.last_match(1)
    when homepage, *FORMULA_LINES
      next
    else
      abort error
    end
  end
  tags.uniq!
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
