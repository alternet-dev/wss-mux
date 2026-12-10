# Check whether a release can update the tap, or validate a freshly rendered formula.

NUMBER = /0|[1-9][0-9]*/
TAG = /\Av(#{NUMBER})\.(#{NUMBER})\.(#{NUMBER})(-[0-9A-Za-z.-]+)?\z/
RENDERED_URLS = [%w[macos source], %w[linux intel x86_64-unknown-linux-gnu],
                 %w[linux arm aarch64-unknown-linux-gnu]].sort

def formula_tag(path, rendered: false)
  error = "Cannot determine the current version in #{path}."
  abort error unless File.file?(path) && !File.symlink?(path)

  repo = Regexp.escape("https://github.com/#{ENV.fetch('REPO')}")
  source = %r{\Aurl "#{repo}\.git", tag: "([^"]+)", revision: "[0-9a-f]{40}"\z}
  target = /x86_64-unknown-linux-gnu|aarch64-unknown-linux-gnu|aarch64-apple-darwin/
  archive = %r{\Aurl "#{repo}/releases/download/([^/"]+)/wss-mux-\1-(#{target})\.tar\.gz"\z}

  platforms = {}
  urls = []
  tags = []
  File.foreach(path) do |raw_line|
    indent = raw_line[/\A[ \t]*/].length
    line = raw_line.strip
    case line
    when /\Aon_(macos|linux|arm|intel) do\z/
      platforms[indent] = Regexp.last_match(1)
    when "end"
      platforms.delete(indent)
    when source, archive
      tags << Regexp.last_match(1)
      urls << platforms.values + [Regexp.last_match(2) || "source"]
    else
      # Ignore the generated test's version read, quoted text, and comments.
      code = line.sub(/\Aassert_match version\.to_s, /, "").gsub(/"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|#.*/, "")
      abort error if code.match?(/\b(?:url|version)\b/)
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
