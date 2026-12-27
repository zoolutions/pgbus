# frozen_string_literal: true

require "spec_helper"
require "logger"
require "tmpdir"

# Issue #708 (D3), boot diagnostics: a child the boot watchdog kills must leave its thread dump
# and its last boot stage in the log. These examples fork for real, with the
# logger on an unsynced pipe standing in for a container's piped stdout.
RSpec.describe Pgbus::Process::Supervisor do
  let(:config) { Pgbus.configuration }
  let(:supervisor) { described_class.new }
  let(:worker_config) { { queues: ["default"], threads: 1 } }
  let(:log_pipe) { IO.pipe(Encoding::UTF_8).each { |io| io.sync = false } }
  let(:log_reader) { log_pipe.first }
  let(:log_writer) { log_pipe.last }
  let!(:original_stdout) { $stdout }
  let!(:original_logger) { config.logger }
  let!(:original_boot_timeout) { config.boot_timeout }
  let!(:original_ttin) { trap("TTIN", "DEFAULT") }
  # What wait_for_log has read off the pipe while the child was alive.
  let(:log_seen) { +"" }

  # The logger sits on $stdout itself, as Logger.new($stdout) does in a
  # container: the fix flushes $stdout, so output matchers cannot stand in.
  # rubocop:disable RSpec/ExpectOutput
  before do
    allow(Pgbus::Process::Heartbeat).to receive(:new)
      .and_return(instance_double(Pgbus::Process::Heartbeat, start: nil, stop: nil))
    # The hook walks every pool the process still holds, so a pool an earlier
    # example left behind, with an expired double as its connection, would
    # raise in the child before its first boot stage.
    allow(ConnectionPool).to receive(:after_fork) if defined?(ConnectionPool)
    $stdout = log_writer
    config.logger = Logger.new($stdout)
  end

  after do
    $stdout = original_stdout
    config.logger = original_logger
    config.boot_timeout = original_boot_timeout
    trap("TTIN", original_ttin || "DEFAULT")
    supervisor.forks.each_key do |pid|
      Process.kill("KILL", pid)
      Process.wait(pid)
    rescue Errno::ESRCH, Errno::ECHILD
      nil
    end
    supervisor.forks.each_value { |info| info[:liveness_reader]&.close unless info[:liveness_reader]&.closed? }
    log_writer.close unless log_writer.closed?
    log_reader.close
  end

  def child_pid
    supervisor.forks.keys.first
  end

  def wait_for_stage(stage, timeout: 10)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    until supervisor.forks.dig(child_pid, :boot_stage) == stage
      raise "child never reached boot stage #{stage}" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

      supervisor.send(:drain_liveness_pipes)
      sleep 0.02
    end
  end

  # The whole dump: the header announces N threads and all N entries follow.
  # Only the tail is lost without the flush (a large dump overflows the
  # buffer and flushes its head on its own).
  def complete_dump?(output, pid)
    count = output[/Thread dump pid=#{pid} \((\d+) threads/, 1]
    count && output.scan("[Pgbus] Thread #<Thread").size >= count.to_i
  end

  # Everything the parent and the child wrote to the log pipe. The parent's
  # copy of the writer is the last open end once the child is dead.
  def log_output
    $stdout = original_stdout
    log_writer.close
    log_seen + log_reader.read
  end

  # Read the log pipe while the child is still alive, until the block holds
  # for what has arrived so far; fail the example rather than hang.
  def wait_for_log(what, timeout: 10)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    until yield(log_seen)
      raise "timed out waiting for #{what} in the log" if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

      begin
        log_seen << log_reader.read_nonblock(65_536)
      rescue IO::WaitReadable
        log_reader.wait_readable(0.05)
      end
    end
  end
  # rubocop:enable RSpec/ExpectOutput

  it "logs the last boot stage and a dump that survives the SIGKILL when a child hangs in boot" do
    allow(supervisor).to receive(:load_rails_app) { sleep 60 }
    allow(supervisor).to receive(:watchdog_rows).and_return({})
    allow(supervisor).to receive(:dump_grace_sleep) { sleep 1 }
    config.boot_timeout = 0.01
    supervisor.send(:setup_signals)
    supervisor.send(:fork_worker, worker_config, slot: 0)
    wait_for_stage(:load_rails_app)

    supervisor.last_watchdog_at = -Float::INFINITY
    supervisor.send(:check_stalled_workers)
    Process.wait(child_pid)

    output = log_output
    expect(output).to include("worker pid=#{child_pid} boot timeout")
    expect(output).to include("last boot stage=load_rails_app")
    expect(complete_dump?(output, child_pid)).to be true
  ensure
    supervisor.send(:restore_signals)
  end

  it "names the scheduler's schedule load as its own boot stage" do
    allow(supervisor).to receive(:load_rails_app)
    allow(supervisor).to receive(:load_recurring_config) { sleep 60 }
    allow(config).to receive(:recurring_enabled).and_return(true)
    supervisor.send(:fork_scheduler)

    wait_for_stage(:load_schedule)

    expect(supervisor.forks.dig(child_pid, :boot_stage)).to eq(:load_schedule)
  end

  it "dumps instead of stopping a child that gets TTIN before setup_child_process" do
    allow(supervisor).to receive(:restore_signals) { sleep 60 }
    supervisor.send(:setup_signals)
    supervisor.send(:fork_worker, worker_config, slot: 0)
    wait_for_stage(:forked)

    Process.kill("TTIN", child_pid)
    wait_for_log("the complete thread dump") { |output| complete_dump?(output, child_pid) }

    expect(Process.waitpid(child_pid, Process::WNOHANG | Process::WUNTRACED)).to be_nil
    Process.kill("KILL", child_pid)
    Process.wait(child_pid)
    expect(log_output).to include("Thread dump pid=#{child_pid}")
  ensure
    RSpec::Mocks.space.proxy_for(supervisor).reset
    supervisor.send(:restore_signals)
  end

  # A small dump never fills the IO buffer, so only the flush gets it out
  # before the SIGKILL: read it back without closing the writer.
  describe "the thread dump flush" do
    let(:small_dump) { [["#<Thread:main run>", ["app/boot.rb:1:in 'load'"]]] }

    def unflushed_read(reader)
      reader.read_nonblock(65_536)
    rescue IO::WaitReadable
      ""
    end

    it "flushes $stdout, where Logger.new($stdout) writes" do
      supervisor.send(:log_thread_dump, small_dump)

      expect(unflushed_read(log_reader)).to include("Thread dump pid=#{Process.pid} (1 threads")
    end

    it "flushes each device of an ActiveSupport::BroadcastLogger" do
      device_reader, device_writer = IO.pipe
      device_writer.sync = false
      config.logger = ActiveSupport::BroadcastLogger.new(Logger.new(IO::NULL), Logger.new(device_writer))

      supervisor.send(:log_thread_dump, small_dump)

      expect(unflushed_read(device_reader)).to include("app/boot.rb:1:in 'load'")
    ensure
      device_writer&.close
      device_reader&.close
    end

    it "still flushes $stdout when the logger's device cannot be found" do
      logger = Logger.new($stdout)
      logger.instance_variable_set(:@logdev, Object.new)
      config.logger = logger
      allow(logger).to receive(:error) { |&block| log_writer.write("#{block.call}\n") }

      supervisor.send(:log_thread_dump, small_dump)

      expect(unflushed_read(log_reader)).to include("Thread dump pid=")
    end

    it "flushes the logger's own device when it is not $stdout" do
      device_reader, device_writer = IO.pipe
      device_writer.sync = false
      config.logger = Logger.new(device_writer)

      supervisor.send(:log_thread_dump, small_dump)

      expect(unflushed_read(device_reader)).to include("app/boot.rb:1:in 'load'")
    ensure
      device_writer&.close
      device_reader&.close
    end
  end

  it "names the boot stage of a pipeless child too" do
    allow(supervisor).to receive(:load_rails_app) { sleep 60 }
    supervisor.send(:fork_dispatcher)

    wait_for_stage(:load_rails_app)

    expect(supervisor.forks[child_pid]).to include(checked_in: false, pipe_seen: false)
  end

  describe "the kernel wait state in the watchdog line" do
    let(:proc_root) { Dir.mktmpdir }
    let(:supervisor) { described_class.new(proc_root: proc_root) }

    after { FileUtils.remove_entry(proc_root) }

    def fake_proc(pid, stat:, wchan:)
      FileUtils.mkdir_p(File.join(proc_root, pid.to_s))
      File.write(File.join(proc_root, pid.to_s, "stat"), stat)
      File.write(File.join(proc_root, pid.to_s, "wchan"), wchan)
    end

    def kill_victim(pid)
      allow(Process).to receive(:kill)
      allow(supervisor).to receive(:dump_grace_sleep)
      supervisor.send(:kill_unresponsive_children, [[pid, "worker pid=#{pid} boot timeout"]])
      log_output
    end

    it "adds the state field and wchan read from /proc" do
      fake_proc(4242, stat: "4242 (ruby (worker)) D 1 4242 4242 0 -1", wchan: "futex_wait_queue")

      expect(kill_victim(4242)).to include("boot timeout, state=D wchan=futex_wait_queue — dumping threads")
    end

    it "still kills the child when reading /proc raises something unexpected" do
      fake_proc(4244, stat: "4244 (ruby) S 1", wchan: "x")
      allow(File).to receive(:read).and_call_original
      allow(File).to receive(:read).with(File.join(proc_root, "4244", "wchan")).and_raise(ArgumentError, "odd")

      expect(kill_victim(4244)).to include("worker pid=4244 boot timeout — dumping threads")
      expect(Process).to have_received(:kill).with("KILL", 4244)
    end

    it "adds nothing where /proc is not readable" do
      expect(kill_victim(4243)).to include("worker pid=4243 boot timeout — dumping threads")
    end
  end
end
