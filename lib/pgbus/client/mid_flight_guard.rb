# frozen_string_literal: true

module Pgbus
  class Client
    # Extends each PGMQ::Connection pgbus builds (Client#build_pgmq).
    #
    # pgmq-ruby's auto_reconnect runs a with_connection block once more after
    # a lost-connection error and raises only the second run's error; the
    # first is discarded. When the first run was lost mid-statement ("server
    # closed the connection unexpectedly": it may have committed) and the
    # second met a stale socket ("no connection to the server"), the raised
    # text matched STALE_CONNECTION_PATTERNS and with_stale_connection_retry
    # ran the call a third time: a send stored again, a delete or archive
    # reported the message already gone (issue #692 review).
    #
    # STALE_CONNECTION_PATTERNS is the retry policy, not proof that nothing
    # was sent: its TLS EOF wordings ("SSL SYSCALL error", "unexpected eof",
    # "SSL connection has been closed") and "connection not open" are raised
    # on libpq's read side, after a send. So the guard remembers any error a
    # run of the block raised unless its wording is one libpq or pg raise
    # before sending (SEND_REFUSED). When the error raised at the end matches
    # a stale pattern, it is raised again marked with MARKER, which
    # stale_connection_error? never retries. It is still a
    # PGMQ::Errors::ConnectionError, so the executor's own completion retry
    # rescues it and reads a gone message as :ambiguous. An error from the
    # checkout health check (verify_connection!) never passes through the
    # block, so it stays retryable. The marking state lives in the call's
    # locals; the only other state is the fiber-local nested-checkout flag
    # (with_connection, below).
    module MidFlightGuard
      MARKER = "Database connection lost after a statement was sent, and pgmq-ruby's re-run failed too: " \
               "the call may have committed"

      # Raised before anything is sent: "no connection to the server" by
      # libpq's PQsendQueryStart (the connection's status is not OK), which
      # the pg gem raises after the function's name ("PQsendQueryParams no
      # connection to the server\n"), and "connection is closed" by the pg gem
      # on a finished connection. The whole message must be one of these: in
      # pipeline mode libpq keeps a queued command's error text and appends
      # to it, so other text around them does not prove nothing was sent.
      SEND_REFUSED = /\A(?:PQ\w+(?:\(\))? )?(?:no connection to the server|connection is closed)\s*\z/i

      # Frozen once, so the hot path allocates no option hash per call.
      DEFER_INTERRUPTS = { Exception => :never }.freeze
      ALLOW_INTERRUPTS = { Exception => :immediate }.freeze

      # Hooked on the Connection, not the Client: PGMQ::Client#transaction
      # checks out through @connection.with_connection directly.
      def self.install(pgmq)
        pgmq.connection.extend(self)
        pgmq
      end

      # Fiber-local key (Thread#[] is fiber-local, the scope of the pool's own
      # re-entrant checkout) marking that this fiber holds an outermost
      # checkout of the connection. Set once, when the guard is installed.
      def self.extended(connection)
        super
        connection.instance_variable_set(:@pgbus_checkout_key, :"pgbus_pgmq_checkout_#{connection.object_id}")
      end

      # include?, not start_with?: PGMQ::Client#transaction re-raises as
      # "Transaction failed: <message>".
      def self.lost?(error)
        defined?(PGMQ::Errors::ConnectionError) && error.is_a?(PGMQ::Errors::ConnectionError) &&
          error.message.include?(MARKER)
      end

      # A checkout nested inside this fiber's outermost one (every call inside
      # PGMQ::Client#transaction) gets the outermost's connection. pgmq-ruby
      # 0.10.0 gives it the full auto_reconnect recovery: after a lost
      # connection it resets the connection and re-runs the call on the new
      # session, outside the transaction, so the re-run and every later call
      # commit on their own (mensfeld/pgmq-ruby#234: a dead-letter move lost
      # its message). Here a nested checkout neither health-checks, resets nor
      # re-runs; its error ends the transaction's block, pg's ROLLBACK on the
      # dead connection raises a lost-connection PG::Error to the outermost
      # checkout, and that one re-runs the whole transaction from BEGIN.
      def with_connection(&)
        return with_nested_connection(&) if Thread.current[@pgbus_checkout_key]

        mid_flight = nil
        super do |conn|
          # Set and cleared with async interrupts (Timeout, Thread#raise)
          # deferred, as connection_pool guards its own fiber-local keys: a
          # flag left set would make every later call on this fiber nested.
          Thread.handle_interrupt(DEFER_INTERRUPTS) do
            Thread.current[@pgbus_checkout_key] = true
            Thread.handle_interrupt(ALLOW_INTERRUPTS) { yield conn }
          ensure
            Thread.current[@pgbus_checkout_key] = nil
          end
        rescue PG::Error => e
          mid_flight ||= e unless SEND_REFUSED.match?(e.message)
          raise
        end
      rescue PGMQ::Errors::ConnectionError => e
        raise unless mid_flight && Client.stale_connection_message?(e.message)

        raise PGMQ::Errors::ConnectionError, "#{MARKER} (#{mid_flight.message.strip}); re-run: #{e.message}"
      end

      private

      # The pool's checkout is re-entrant per fiber, so this is the outermost
      # checkout's connection. A PG::Error is wrapped as pgmq-ruby wraps it.
      def with_nested_connection(&)
        pool.with(&)
      rescue PG::Error => e
        raise PGMQ::Errors::ConnectionError, "Database connection error: #{e.message}"
      end
    end
  end
end
