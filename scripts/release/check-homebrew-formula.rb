# Check whether a stable release can update the tap.
#
# Usage: check-homebrew-formula.rb <formula>

NUMBER = /0|[1-9][0-9]*/
TAG = /\Av(#{NUMBER})\.(#{NUMBER})\.(#{NUMBER})(-[0-9A-Za-z.-]+)?\z/

# Skip quoted text and comments when looking for declarations outside the URL templates.
RELEASE_DECLARATION = /
  "(?:\\.|[^"\\])*" | '(?:\\.|[^'\\])*' | \#.* |
  (
    \b(?:url|version)\b\s*(?=
      \((?!\s*\)) | ["'`%:@$\\] | =(?![=~>])
      | (?!(?:and|do|else|end|if|or|rescue|then|unless|until|while)\b)\w
    )
    | \bdef\s+(?:self\s*\.\s*)?(?:url|version)\b
    | \bdefine_(?:singleton_)?method\s*\(?\s*[:'"](?:url|version)\b
  )
/x

def formula_tag(path)
  error = "Cannot determine the current version in #{path}."
  abort error unless File.file?(path) && !File.symlink?(path)

  repo = Regexp.escape("https://github.com/#{ENV.fetch('REPO')}")
  source = %r{\Aurl "#{repo}\.git", tag: "([^"]+)", revision: "[0-9a-f]{40}"\z}
  archive = %r{\Aurl "#{repo}/releases/download/([^/"]+)/wss-mux-\1-[a-zA-Z0-9_.-]+\.tar\.gz"\z}

  tags = []
  File.foreach(path) do |raw_line|
    line = raw_line.strip
    if (url = source.match(line) || archive.match(line))
      tags << url[1]
    elsif line.scan(RELEASE_DECLARATION).any? { |(declaration)| declaration }
      abort error
    end
  end
  tags.uniq!
  installed = TAG.match(tags.first) if tags.one?
  installed || abort(error)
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
  comparison = candidate.captures.first(3).map(&:to_i) <=> installed.captures.first(3).map(&:to_i)
  if comparison < 0 || (comparison == 0 && !installed[4])
    puts "Skipping Homebrew update for #{tag}: tap already has #{installed[0]}."
    exit
  end
else
  puts "Publishing Homebrew formula for #{tag}: #{path} is missing from the tap."
end

File.open(ENV.fetch("GITHUB_OUTPUT"), "a") { |output| output.puts "update=true" }
