# frozen_string_literal: true

require_relative "../integration_helper"

# Issue #712: with a delivering listener an idle worker or consumer waits
# NOTIFY_FALLBACK_POLL_SECONDS (15 s) at a time, and used to notice a signal
# only when that wait ran out.
RSpec.describe "Shutdown of an idle process (integration)", :integration do
  let(:url) do
    uri = URI.parse(PGBUS_DATABASE_URL)
    uri.query = URI.encode_www_form(URI.decode_www_form(uri.query.to_s).to_h.merge("gssencmode" => "disable"))
    uri.to_s
  end

  # Seconds. It takes milliseconds; the room is for a loaded CI runner, and is
  # still far from the 15 s wait.
  let(:prompt) { 5 }

  before { Pgbus.client.ensure_queue("default") }

  # Runs the process in a fork until it enters its long wait, sends the signal,
  # and returns the exit status and the seconds until the shutdown began.
  def signal_when_idle(signal, &build)
    reader, writer = IO.pipe
    ActiveRecord::Base.connection_handler.clear_all_connections!
    Pgbus.reset_client!
    pid = fork do
      reader.close
      Pgbus.reset_client!
      ActiveRecord::Base.establish_connection(url)
      # Its own listener: without a supervisor there is no wake pipe, and a
      # process with neither polls every polling_interval instead of idling.
      Pgbus.configuration.listen_notify = true
      Pgbus.configuration.worker_notify_scope = :fork
      process = build.call
      announce_long_wait(process.wake_signal, writer)
      announce_shutdown(process, writer)
      process.run
      exit!(0)
    end
    writer.close
    ActiveRecord::Base.establish_connection(url)
    expect(reader.wait_readable(20) && reader.read(1)).to eq("I"), "the process never idled on its listener"
    sleep 0.2 # past the announcement, into the wait itself

    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    Process.kill(signal, pid)
    expect(reader.wait_readable(25) && reader.read(1)).to eq("S"), "the process never began its shutdown"
    seconds = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
    status = reap(pid, within: 25)
    [status, seconds]
  ensure
    reader&.close
    reap(pid, within: 0) if pid && status.nil?
  end

  def announce_long_wait(wake_signal, writer)
    wake_signal.define_singleton_method(:wait) do |timeout: nil|
      long = timeout == Pgbus::Process::Worker::NOTIFY_FALLBACK_POLL_SECONDS
      writer.write("I") if long && !@announced
      @announced ||= long
      super(timeout: timeout)
    end
  end

  def announce_shutdown(process, writer)
    %i[graceful_shutdown immediate_shutdown].each do |shutdown|
      process.define_singleton_method(shutdown) do
        writer.write("S")
        super()
      end
    end
  end

  def reap(pid, within:)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + within
    loop do
      _, status = Process.waitpid2(pid, Process::WNOHANG)
      return status if status
      break if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

      sleep 0.02
    end
    Process.kill("KILL", pid)
    Process.waitpid2(pid).last
  end

  %w[TERM INT QUIT].each do |signal|
    it "begins an idle worker's shutdown at once on #{signal}" do
      status, seconds = signal_when_idle(signal) { Pgbus::Process::Worker.new(queues: ["default"], threads: 1) }

      expect(status).to be_success
      expect(seconds).to be < prompt
    end

    it "begins an idle consumer's shutdown at once on #{signal}" do
      status, seconds = signal_when_idle(signal) { Pgbus::Process::Consumer.new(topics: ["idle.#"], queue_names: ["default"], threads: 1) }

      expect(status).to be_success
      expect(seconds).to be < prompt
    end
  end
end
