# frozen_string_literal: true

require_relative "../integration_helper"

# Issue #708: a supervisor fork must never let the child write on the
# parent's live PostgreSQL sessions. Two routes did:
#
#   D1  connection_pool's after-fork hook PQfinishes every idle pooled
#       connection in the child, sending a libpq Terminate over the socket the
#       parent still uses; with the hook off, the dropped client's GC does the
#       same.
#   D2  a fork that lands while the hub listener is between build_connection
#       and publishing @conn escapes close_inherited_socket!, and the child's
#       GC frees the half-built connection with the same Terminate.
#
# Every example forks for real against PGBUS_DATABASE_URL.
RSpec.describe "Fork-inherited connections (integration)", :integration do
  let(:supervisor) { Pgbus::Process::Supervisor.new }
  let(:worker_config) { { queues: ["default"], threads: 1 } }

  before do
    allow(Pgbus::Process::Heartbeat).to receive(:new)
      .and_return(instance_double(Pgbus::Process::Heartbeat, start: nil, stop: nil))
    # The child's boot ends right after setup_child_process (the connection
    # pool hook has run, reset_client! has dropped the inherited client) with
    # a GC that frees whatever the child still holds.
    allow(supervisor).to receive(:load_rails_app) do
      GC.start
      sleep 0.2
      exit!(0)
    end
  end

  after do
    supervisor.forks.each_value { |info| info[:liveness_reader]&.close unless info[:liveness_reader]&.closed? }
  end

  def fork_worker_and_wait
    supervisor.send(:fork_worker, worker_config, slot: 0)
    pid = supervisor.forks.keys.first
    _, status = Process.wait2(pid)
    expect(status).to be_success
  end

  def answers?(conn)
    conn.exec("SELECT 1")
    true
  rescue PG::Error
    false
  end

  # The PG::Connection objects idle in the client's job and streams pools.
  def pooled_connections(client)
    pools = [client.pgmq, client.send(:streams_pool).current.pgmq].uniq
    pools.map { |pgmq| pgmq.connection.pool.with { |conn| conn.tap { |c| c.exec("SELECT 1") } } }
  end

  describe "the supervisor's pgmq pools (D1)" do
    it "are never broken by a forked child" do
      held = pooled_connections(Pgbus.client)

      fork_worker_and_wait

      # The parent closed each one cleanly before the fork, or it still works;
      # never a connection that looks open but whose session a child ended.
      expect(held).to all(satisfy { |conn| conn.finished? || answers?(conn) })
    end

    it "still answer after a fork" do
      Pgbus.client.verify_connection!

      fork_worker_and_wait

      expect(Pgbus.client.pgmq.connection.with_connection { |conn| conn.exec("SELECT 1").getvalue(0, 0) }).to eq("1")
    end
  end

  describe "a client on ActiveRecord's connection (D1, Proc connection_options)" do
    around do |example|
      config = Pgbus.configuration
      url = config.database_url
      config.database_url = nil
      config.connection_params = -> { ActiveRecord::Base.connection.raw_connection }
      Pgbus.reset_client!
      example.run
    ensure
      # Drop the shared client without Client#close, which would close
      # ActiveRecord's own connection under the rest of the suite.
      Pgbus.release_client_connections_for_fork!
      config.connection_params = nil
      config.database_url = url
      Pgbus.reset_client!
    end

    it "lets go of the connection before a fork without closing it, and keeps working" do
      ar_conn = ActiveRecord::Base.connection.raw_connection
      expect(Pgbus.client).to be_shared_connection
      Pgbus.client.pgmq.connection.with_connection { |conn| conn.exec("SELECT 1") }

      fork_worker_and_wait

      expect(ar_conn).not_to be_finished
      expect(answers?(ar_conn)).to be true
      expect(Pgbus.client.pgmq.connection.with_connection { |conn| conn.exec("SELECT 1").getvalue(0, 0).to_s }).to eq("1")
    end
  end

  describe "the hub listener's connect window (D2)" do
    let(:in_window) { Queue.new }
    let(:leave_window) { Queue.new }
    let(:warnings) { Queue.new }
    let(:logger) do
      Logger.new(IO::NULL).tap do |log|
        allow(log).to receive(:warn) { |*args, &block| warnings << (block ? block.call : args.first) }
      end
    end
    let(:listener) do
      Pgbus::Process::NotifyListener.new(
        physical_queues: ["pgbus_int_default"], on_wake: ->(_channel) {},
        connection_options: Pgbus.configuration.database_url, health_check_ms: 100, logger: logger
      )
    end

    # Holds the listener inside its connect window. Not an RSpec stub: a
    # stub records its arguments, and that reference would keep the
    # half-built connection alive through the child's GC. The prepended
    # module stays on PrimaryValidator; +window_open+ turns it off after.
    let(:window_open) { [true] }
    let(:window_hook) do
      entered = in_window
      leave = leave_window
      open = window_open
      Module.new do
        define_method(:validate_primary!) do |conn|
          if open.first
            entered << conn.backend_pid
            leave.pop(timeout: 30)
          end
          super(conn)
        end
      end
    end

    before { Pgbus::Process::PrimaryValidator.singleton_class.prepend(window_hook) }

    def wait_for_child(pid, timeout: 30)
      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
      until Process.waitpid(pid, Process::WNOHANG)
        if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
          Process.kill("KILL", pid)
          Process.wait(pid)
          raise "child #{pid} did not exit within #{timeout}s"
        end
        sleep 0.05
      end
    end

    after do
      window_open[0] = false
      leave_window << :go
      listener.stop
    end

    it "leaves the LISTEN session alive when a child forks inside it" do
      listener.start
      backend_pid = in_window.pop(timeout: 30) || raise("timed out waiting for the listener's connect window")

      child = fork do
        listener.close_inherited_socket!
        GC.start
        exit!(0)
      end
      wait_for_child(child)
      leave_window << :go

      deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 5
      sleep 0.05 until listener.connected? || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      sleep 0.5 # a few health checks on the published connection

      expect(listener.connected?).to be true
      expect(listener.instance_variable_get(:@conn).backend_pid).to eq(backend_pid)
      expect(Array.new(warnings.size) { warnings.pop }).to be_empty
    end
  end
end
