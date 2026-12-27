# frozen_string_literal: true

require "spec_helper"
require "open3"

# Ruby moves standard libraries out of the default gems (logger in 4.0, tsort in
# 4.1). Under Bundler a bundled gem loads only when something in the bundle
# depends on it, so pgbus declares each one it requires instead of relying on
# railties or activesupport to bring it.
RSpec.describe "pgbus.gemspec dependencies" do # rubocop:disable RSpec/DescribeClass
  # The running Ruby's own list, so a newer Ruby adds what it unbundles, plus
  # Ruby 4.1.0's, so an older one checks that set too.
  let(:bundled_gems) do
    Gem::BUNDLED_GEMS::SINCE.keys | %w[
      abbrev base64 benchmark bigdecimal csv drb fiddle getoptlong irb logger matrix mutex_m net-ftp net-imap net-pop
      net-smtp nkf observer ostruct prime prism pstore racc rdoc readline reline resolv-replace rexml rinda rss syslog tsort
      win32-registry win32ole
    ]
  end

  let(:root) { File.expand_path("../..", __dir__) }
  let(:declared) do
    Gem::Specification.load(File.join(root, "pgbus.gemspec")).runtime_dependencies.map(&:name)
  end
  let(:required_features) do
    Dir.glob("{lib,app,exe}/**/*", base: root)
       .map { |path| File.join(root, path) }.select { |path| File.file?(path) }
       .flat_map { |path| File.binread(path).scan(/^\s*require ["']([^"']+)["']/).flatten }.uniq
  end
  let(:required) { required_features.map { |feature| feature.sub(%r{\Anet/}, "net-").split("/").first }.uniq }

  it "declares every bundled gem the library requires" do
    expect((required & bundled_gems) - declared).to be_empty
  end

  it "loads CGI's escaping without the cgi library Ruby 4.0 removed" do
    expect(required_features).not_to include("cgi")
  end

  # This process has Rails loaded, and Rails loads all of cgi on Ruby 3.x; there
  # cgi/escape alone defines escapeHTML but not its escape_html alias.
  it "escapes HTML in a process that loaded nothing but pgbus" do
    script = 'require "pgbus"; print Pgbus::Streams::Renderer.turbo_stream_tag(action: :remove, target: %(a"b))'
    output, status = Open3.capture2e(RbConfig.ruby, "-I", File.join(root, "lib"), "-e", script)

    expect(status).to be_success, output
    expect(output).to include("a&quot;b")
  end

  it "calls only the CGI escaping method cgi/escape defines on every Ruby" do
    sources = Dir.glob("{lib,app}/**/*.{rb,erb}", base: root).map { |path| File.binread(File.join(root, path)) }

    expect(sources.grep(/CGI\.escape_html/)).to be_empty
  end
end
