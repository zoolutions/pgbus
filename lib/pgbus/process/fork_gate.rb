# frozen_string_literal: true

module Pgbus
  module Process
    # Keeps the supervisor's forks out of its other threads' database calls
    # (issue #708). fork() copies only the calling thread: a fork that lands
    # while the hub listener is mid-connect or mid-TLS-handshake, or while the
    # heartbeat is mid-query, hands the child a libpq/OpenSSL lock held by a
    # thread that does not exist there, or a connection the child's GC later
    # PQfinishes on the parent's socket.
    #
    # Those threads #hold the gate around each such call; the main thread
    # forks inside #around_fork. The fork side waits at most wait_seconds: a
    # wedged holder (a connect hanging on DNS) must never block a restart, so
    # past the bound it logs and forks anyway.
    class ForkGate
      # Covers the hub listener's connect (DedicatedConnection's
      # connect_timeout is 10s), its primary check and its 2s delivery probe.
      DEFAULT_WAIT_SECONDS = 15
      POLL_SECONDS = 0.01

      def initialize(wait_seconds: DEFAULT_WAIT_SECONDS, logger: Pgbus.logger)
        @wait_seconds = wait_seconds
        @logger = logger
        @mutex = Mutex.new
      end

      # Run the block holding the gate. Called by supervisor threads around a
      # connect or a query; never reentrant.
      def hold(&)
        @mutex.synchronize(&)
      end

      # Run the block (the fork) holding the gate when it frees up within
      # wait_seconds, else without it. Returns the block's value. In the
      # child the block's fork returns into a process whose only thread owns
      # the mutex; nothing there takes the gate again.
      def around_fork
        acquired = acquire_within(@wait_seconds)
        unless acquired
          @logger.warn do
            "[Pgbus] fork gate still held after #{@wait_seconds}s by a supervisor thread — forking anyway"
          end
        end
        yield
      ensure
        @mutex.unlock if acquired && @mutex.owned?
      end

      def held?
        @mutex.locked?
      end

      private

      # Mutex#lock has no timeout, so poll try_lock against a monotonic
      # deadline (never Timeout, which can fire inside the holder's libpq call).
      def acquire_within(seconds)
        deadline = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) + seconds
        loop do
          return true if @mutex.try_lock
          return false if ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) >= deadline

          sleep POLL_SECONDS
        end
      end
    end
  end
end
