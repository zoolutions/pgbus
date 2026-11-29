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
    # block, so it stays retryable. State lives in the call's locals only.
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

      # Hooked on the Connection, not the Client: PGMQ::Client#transaction
      # checks out through @connection.with_connection directly.
      def self.install(pgmq)
        pgmq.connection.extend(self)
        pgmq
      end

      # include?, not start_with?: PGMQ::Client#transaction re-raises as
      # "Transaction failed: <message>".
      def self.lost?(error)
        defined?(PGMQ::Errors::ConnectionError) && error.is_a?(PGMQ::Errors::ConnectionError) &&
          error.message.include?(MARKER)
      end

      def with_connection
        mid_flight = nil
        super do |conn|
          yield conn
        rescue PG::Error => e
          mid_flight ||= e unless SEND_REFUSED.match?(e.message)
          raise
        end
      rescue PGMQ::Errors::ConnectionError => e
        raise unless mid_flight && Client.stale_connection_message?(e.message)

        raise PGMQ::Errors::ConnectionError, "#{MARKER} (#{mid_flight.message.strip}); re-run: #{e.message}"
      end
    end
  end
end
