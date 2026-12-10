# Check whether a stable release can update the tap.
#
# Usage: check-homebrew-formula.rb <formula>

require "ripper"

NUMBER = /0|[1-9][0-9]*/
TAG = /\Av(#{NUMBER})\.(#{NUMBER})\.(#{NUMBER})(-[0-9A-Za-z.-]+)?\z/
LINUX = %w[aarch64-unknown-linux-gnu x86_64-unknown-linux-gnu].freeze
DOWNLOADS = [
  [*LINUX, "macos-source"].sort,
  [*LINUX, "aarch64-apple-darwin", "aarch64-apple-darwin"].sort
].freeze
RELEASE_METHODS = %w[url version url= version= define_method define_singleton_method].freeze

# Ruby's syntax tree distinguishes executable calls from comments, strings, and local variables.
def each_release_url(node, lines, error, &block)
  return unless node.is_a?(Array)

  type, token = node
  return if [:var_field, :var_ref, :vcall].include?(type)
  abort error if type == :@ident && RELEASE_METHODS.include?(token)

  if type == :command && token[1] == "url"
    number = token[2][0]
    line = lines.fetch(number - 1)
    abort error unless Ripper.sexp(line, "(release URL)", number) == [:program, [node]]
    yield line.chomp
  else
    node.each { |child| each_release_url(child, lines, error, &block) }
  end
end

def formula_tag(path)
  error = "Cannot determine the current version in #{path}."
  abort error unless File.file?(path) && !File.symlink?(path)

  repo = Regexp.escape("https://github.com/#{ENV.fetch('REPO')}")
  source = %r{\A {4}url "#{repo}\.git", tag: "([^"]+)", revision: "[0-9a-f]{40}"\z}
  archive = %r{\A {6}url "#{repo}/releases/download/([^/"]+)/wss-mux-\1-([a-z0-9_-]+)\.tar\.gz"\z}

  formula = File.read(path)
  syntax = Ripper.sexp(formula) || abort(error)
  tags, downloads = [], []
  each_release_url(syntax, formula.lines, error) do |line|
    url = source.match(line) || archive.match(line) || abort(error)
    tags << url[1]
    downloads << (url[2] || "macos-source")
  end
  abort error unless DOWNLOADS.include?(downloads.sort)
  tags.uniq!
  abort error unless tags.one?
  TAG.match(tags.first) || abort(error)
end

path = ARGV.fetch(0)
tag = ENV.fetch("REF_NAME")
candidate = TAG.match(tag)
unless candidate && !candidate[4]
  puts "Skipping Homebrew update for #{tag}: expected a stable vMAJOR.MINOR.PATCH tag."
  exit
end

directory = File.dirname(path)
abort "Cannot publish through a symlinked formula directory: #{directory}." if File.symlink?(directory)
unless File.directory?(directory)
  puts "Skipping Homebrew update for #{tag}: #{directory} directory is missing from the tap."
  exit
end

if File.exist?(path) || File.symlink?(path)
  installed = formula_tag(path)
  comparison = candidate[1..3].map(&:to_i) <=> installed[1..3].map(&:to_i)
  if comparison < 0 || (comparison == 0 && !installed[4])
    puts "Skipping Homebrew update for #{tag}: tap already has #{installed[0]}."
    exit
  end
else
  puts "Publishing Homebrew formula for #{tag}: #{path} is missing from the tap."
end

File.open(ENV.fetch("GITHUB_OUTPUT"), "a") { |output| output.puts "update=true" }
