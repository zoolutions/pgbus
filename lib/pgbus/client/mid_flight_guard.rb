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
    # The guard remembers the first block error that is not a stale pattern
    # and, when the error raised at the end is one, raises it again marked
    # with MARKER, which stale_connection_error? never retries. It is still a
    # PGMQ::Errors::ConnectionError, so the executor's own completion retry
    # rescues it and reads a gone message as :ambiguous. State lives in the
    # call's locals only.
    module MidFlightGuard
      MARKER = "Database connection lost while a statement ran, then again on pgmq-ruby's re-run: " \
               "the first run may have committed"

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
          mid_flight ||= e unless Client.stale_connection_message?(e.message)
          raise
        end
      rescue PGMQ::Errors::ConnectionError => e
        raise unless mid_flight && Client.stale_connection_message?(e.message)

        raise PGMQ::Errors::ConnectionError, "#{MARKER} (#{mid_flight.message.strip}); re-run: #{e.message}"
      end
    end
  end
end
