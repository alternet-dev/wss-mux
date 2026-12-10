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

# Use Ruby syntax to find live declarations, then require the renderer's URL format.
def each_release_url(node, lines, error, version_read = true, &block)
  return unless node.is_a?(Array)

  type, token = node
  case type
  when :var_field, :var_ref, :vcall
    return
  when :method_add_arg, :method_add_block
    each_release_url(token, lines, error, version_read && node.last == [:arg_paren, nil], &block)
    return each_release_url(node.last, lines, error, &block)
  when :call, :fcall
    # Skip only the name of a version getter. Its receiver may contain a declaration.
    node = node[1...-1] if version_read && node.last.is_a?(Array) && node.last[1] == "version"
  when :@ident
    abort error if RELEASE_METHODS.include?(token)
  when :command
    if token[1] == "url"
      number = token[2][0]
      line = lines.fetch(number - 1).rstrip
      abort error unless Ripper.sexp(line, "(release URL)", number) == [:program, [node]]
      return yield line
    end
  end
  node.each { |child| each_release_url(child, lines, error, &block) }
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
