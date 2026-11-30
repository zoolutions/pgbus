# frozen_string_literal: true

require "spec_helper"
require "pg"
require "connection_pool"

# pgmq-ruby's auto_reconnect runs a with_connection block once more after a
# lost-connection error and raises only that second run's error. When the
# first run died mid-statement (it may have committed) and the second found a
# stale socket, the raised text matched pgbus's stale-connection patterns and
# with_stale_connection_retry ran the call a third time (issue #692 review).
# These examples run pgmq-ruby's real PGMQ::Connection over a stubbed socket.
RSpec.describe Pgbus::Client::MidFlightGuard do
  before(:all) do # rubocop:disable RSpec/BeforeAfterAll
    real_pgmq_connection_class
  end

  let(:raw_conn) { double("PG::Connection", finished?: false, status: PG::CONNECTION_OK, reset: nil) }
  let(:connection) { PGMQ::Connection.new(-> { raw_conn }, pool_size: 1, pool_timeout: 1) }
  let(:pgmq) { described_class.install(PGMQ::Client.new(connection)) }
  let(:dropped) { PG::ConnectionBad.new("server closed the connection unexpectedly") }
  # The pg gem prefixes libpq's text with the function that refused the send.
  let(:stale) { PG::UnableToSend.new("PQsendQueryParams no connection to the server\n") }

  # One entry per run of the block, so each example can assert pgmq-ruby
  # really re-ran it: a single run raising the final error would be marked
  # the same way.
  let(:runs) { [] }

  def run_with(*outcomes)
    result = pgmq.with_connection do |_conn|
      outcome = outcomes.fetch(runs.size)
      runs << outcome
      raise outcome if outcome.is_a?(Exception)

      outcome
    end
    [result, runs.size]
  end

  it "marks a stale re-run whose first run was lost mid-statement" do
    expect { run_with(dropped, stale) }.to raise_error(PGMQ::Errors::ConnectionError) { |e|
      expect(described_class.lost?(e)).to be(true)
      expect(e.message).to include("server closed the connection unexpectedly", "no connection to the server")
    }
    expect(runs.size).to eq(2)
  end

  it "leaves two refused sends unmarked: nothing was sent, so pgbus may retry it" do
    closed = PG::ConnectionBad.new("connection is closed")
    expect { run_with(stale, closed) }.to raise_error(PGMQ::Errors::ConnectionError) { |e|
      expect(described_class.lost?(e)).to be(false)
    }
    expect(runs.size).to eq(2)
  end

  # Every wording pg raises for a refused send: libpq's text after the
  # function name (pg_connection.c), bare from a synchronous PQexec, or pg's
  # own "connection is closed".
  [
    "PQsendQuery no connection to the server\n",
    "PQsendQueryParams no connection to the server\n",
    "PQsendQueryPrepared no connection to the server\n",
    "PQsendPrepare no connection to the server\n",
    "no connection to the server\n",
    "connection is closed"
  ].each do |message|
    it "counts #{message.inspect} as refused" do
      expect(described_class::SEND_REFUSED).to match(message)
    end
  end

  # The TLS EOF wordings are stale-connection patterns, but libpq raises them
  # reading the reply, after the send.
  it "marks a TLS EOF on both runs" do
    eof = PG::ConnectionBad.new("PQconsumeInput() SSL SYSCALL error: EOF detected")
    expect { run_with(eof, eof) }.to raise_error(PGMQ::Errors::ConnectionError) { |e|
      expect(described_class.lost?(e)).to be(true)
    }
    expect(runs.size).to eq(2)
  end

  it "marks a refused send followed by a TLS EOF on the re-run" do
    eof = PG::ConnectionBad.new("PQconsumeInput() SSL error: unexpected eof while reading")
    expect { run_with(stale, eof) }.to raise_error(PGMQ::Errors::ConnectionError) { |e|
      expect(described_class.lost?(e)).to be(true)
    }
    expect(runs.size).to eq(2)
  end

  # In pipeline mode libpq appends to a queued command's error text, so a
  # refused-send wording after a read-side one does not prove nothing was sent.
  it "marks a read-side error whose text has a refused-send wording appended" do
    appended = PG::ConnectionBad.new("SSL SYSCALL error: EOF detected\nno connection to the server")
    expect { run_with(appended, stale) }.to raise_error(PGMQ::Errors::ConnectionError) { |e|
      expect(described_class.lost?(e)).to be(true)
    }
    expect(runs.size).to eq(2)
  end

  it "leaves a TLS failure in the checkout health check unmarked: it never ran the block" do
    allow(raw_conn).to receive(:status).and_return(PG::CONNECTION_BAD)
    allow(raw_conn).to receive(:reset).and_raise(PG::ConnectionBad, "SSL SYSCALL error: EOF detected")
    ran = false

    expect { pgmq.with_connection { ran = true } }.to raise_error(PGMQ::Errors::ConnectionError) { |e|
      expect(described_class.lost?(e)).to be(false)
    }
    expect(ran).to be(false)
  end

  it "leaves a mid-statement error unmarked: pgbus never retries it anyway" do
    expect { run_with(dropped, dropped) }.to raise_error(PGMQ::Errors::ConnectionError) { |e|
      expect(described_class.lost?(e)).to be(false)
      expect(e.message).to include("server closed the connection")
    }
    expect(runs.size).to eq(2)
  end

  it "returns a re-run that succeeds after a mid-statement loss" do
    expect(run_with(dropped, :ok)).to eq([:ok, 2])
  end

  it "guards PGMQ::Client#transaction, which checks out through the connection directly" do
    calls = 0
    allow(raw_conn).to receive(:transaction) do
      calls += 1
      raise(calls == 1 ? dropped : stale) # the COMMIT's reply lost, then a stale socket
    end

    expect { pgmq.transaction { |_txn| nil } }.to raise_error(PGMQ::Errors::ConnectionError) { |e|
      expect(e.message).to start_with("Transaction failed:")
      expect(described_class.lost?(e)).to be(true)
    }
    expect(calls).to eq(2)
  end

  # pgmq-ruby 0.10.0 gives a checkout nested inside another on the same fiber
  # (every call inside PGMQ::Client#transaction) the full auto_reconnect
  # recovery: it resets the transaction's connection and re-runs the call on
  # the new session, outside the transaction (mensfeld/pgmq-ruby#234).
  describe "nested checkouts" do
    it "does not re-run a nested checkout's block by itself" do
      inner_runs = 0

      expect do
        pgmq.with_connection { connection.with_connection { (inner_runs += 1) && raise(dropped) } }
      end.to raise_error(PGMQ::Errors::ConnectionError, /server closed the connection unexpectedly/)
      expect(inner_runs).to eq(1)
    end

    it "neither health-checks nor resets the connection of a nested checkout" do
      allow(raw_conn).to receive(:status).and_return(PG::CONNECTION_OK, PG::CONNECTION_BAD)

      pgmq.with_connection { connection.with_connection { nil } }

      expect(raw_conn).not_to have_received(:reset)
    end

    it "runs each call of a transaction once per run of the whole transaction" do
      transaction_runs = 0
      call_runs = 0
      allow(raw_conn).to receive(:transaction) do |&block|
        transaction_runs += 1
        block.call(raw_conn)
      rescue PGMQ::Errors::ConnectionError
        # pg's ROLLBACK, sent on the dead connection
        raise PG::ConnectionBad, "PQsocket() can't get socket descriptor"
      end

      expect do
        pgmq.transaction { |txn| txn.connection.with_connection { (call_runs += 1) && raise(dropped) } }
      end.to raise_error(PGMQ::Errors::ConnectionError, /\ATransaction failed:/)
      expect(transaction_runs).to eq(2)
      expect(call_runs).to eq(transaction_runs)
    end

    { "fiber" => ->(&blk) { Fiber.new(&blk).resume }, "thread" => ->(&blk) { Thread.new(&blk).join } }.each do |kind, hop| # rubocop:disable ThreadSafety/NewThread -- joined at once
      it "still re-runs a checkout another #{kind} makes while this one holds one, and not this one's block" do
        shared = PGMQ::Connection.new(-> { raw_conn }, pool_size: 2, pool_timeout: 1).extend(described_class)
        inner_runs = 0
        outer_runs = 0

        shared.with_connection do
          outer_runs += 1
          hop.call { shared.with_connection { (inner_runs += 1) == 1 && raise(dropped) } }
        end

        expect(inner_runs).to eq(2)
        expect(outer_runs).to eq(1)
      end
    end

    it "clears the nested-checkout flag when an interrupt ends the block" do
      key = pgmq.connection.instance_variable_get(:@pgbus_checkout_key)
      interrupted = Class.new(StandardError)
      caller_thread = Thread.current

      expect do
        pgmq.with_connection do
          expect(Thread.current[key]).to be(true)
          caller_thread.raise(interrupted) # an async interrupt, as Timeout delivers it
          sleep 1
        end
      end.to raise_error(interrupted)
      expect(Thread.current[key]).to be_nil
    end
  end

  it "is not lost? for other errors" do
    expect(described_class.lost?(PGMQ::Errors::ConnectionError.new("no connection to the server"))).to be(false)
    expect(described_class.lost?(RuntimeError.new(described_class::MARKER))).to be(false)
  end
end
