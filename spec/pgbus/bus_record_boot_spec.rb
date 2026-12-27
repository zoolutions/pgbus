# frozen_string_literal: true

require "spec_helper"
require "open3"
require "tmpdir"

# Issue #710. This process loaded Active Record long ago, so each load order
# boots an app of its own. No database is contacted: connects_to only registers
# the pool.
RSpec.describe "Booting with connects_to" do # rubocop:disable RSpec/DescribeClass
  let(:app) { <<~RUBY }
    require "logger"
    require "rails"
    require "active_record/railtie"
    require "active_job/railtie"
    require "pgbus"

    class BootApp < Rails::Application
      config.root = ARGV.fetch(0)
      config.eager_load = ARGV.fetch(1) == "eager"
      config.logger = Logger.new(nil)
      config.secret_key_base = "x" * 32
    end
  RUBY

  let(:report) { <<~RUBY }
    puts "guarded=\#{ActiveRecord::Tasks::DatabaseTasks.singleton_class.include?(Pgbus::DatabaseTasksGuard)}"
    puts "bus_record_loaded=\#{Pgbus.autoload?(:BusRecord).nil?}"
    puts "database=\#{Pgbus::BusRecord.connection_db_config.database}"
  RUBY

  let(:database_yml) { <<~YAML }
    test:
      primary: { adapter: postgresql, database: app_test }
      pgbus: { adapter: postgresql, database: app_pgbus_test }
  YAML

  let(:on_its_own_database) { include("guarded=true", "database=app_pgbus_test") }

  # `initializers` are the app's config/initializers, by file name.
  def boot(eager: false, initializers: {}, before: "", after: "")
    pgbus_config = "Pgbus.configure { |c| c.connects_to = { database: { writing: :pgbus } } }"
    Dir.mktmpdir do |root|
      dir = File.join(root, "config", "initializers")
      FileUtils.mkdir_p(dir)
      File.write(File.join(root, "config", "database.yml"), database_yml)
      { "pgbus.rb" => pgbus_config, **initializers }.each { |name, body| File.write(File.join(dir, name), body) }

      script = [app, before, "BootApp.initialize!", after, report].join("\n")
      env = { "DATABASE_URL" => nil, "RAILS_ENV" => "test" }
      stdout, stderr, status = Open3.capture3(env, "bundle", "exec", "ruby", "-e", script, root, eager ? "eager" : "lazy")
      expect(status).to be_success, "#{stdout}\n#{stderr}"
      stdout
    end
  end

  it "boots with eager loading when nothing has loaded Active Record" do
    expect(boot(eager: true)).to on_its_own_database
  end

  it "boots without it when a pgbus model is the first Active Record class" do
    expect(boot(after: "Pgbus::ProcessEntry")).to on_its_own_database
  end

  it "uses the configured database when Active Record loads first, which guards the database tasks by itself" do
    expect(boot(after: "ActiveRecord::Base")).to on_its_own_database.and include("bus_record_loaded=false")
  end

  it "uses the configured database when Active Record loads before pgbus is configured" do
    expect(boot(initializers: { "a_model.rb" => "ActiveRecord::Base" })).to on_its_own_database
  end

  it "uses the configured database when BusRecord loads before the app initializes" do
    expect(boot(before: "Pgbus::BusRecord")).to on_its_own_database
  end

  # That hook runs before the railtie's, which gives Active Record its database
  # configurations.
  it "uses the configured database when an app's own Active Record hook loads a pgbus model" do
    hook = "ActiveSupport.on_load(:active_record) { Pgbus::ProcessEntry }"
    expect(boot(before: hook, after: "ActiveRecord::Base")).to on_its_own_database
  end
end
