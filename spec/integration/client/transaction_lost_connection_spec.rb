# frozen_string_literal: true

require_relative "../../integration_helper"

# A dead-letter move runs produce (DLQ) and delete (source) in one PGMQ
# transaction. pgmq-ruby 0.10.0 re-runs a call nested in a transaction on a
# reset connection after a lost connection, outside the transaction: the
# delete committed on its own, the DLQ copy rolled back with the lost session,
# and the move returned normally, so the message was gone from both queues
# (mensfeld/pgmq-ruby#234). The backend is killed after the DLQ produce, the
# way a failover or a pooler restart drops it between the two statements.
RSpec.describe "A connection lost inside a PGMQ transaction (integration)", :integration do
  let(:client) { Pgbus.client }
  let(:queue) { "txn_lost_conn" }
  let(:pgmq) { client.instance_variable_get(:@pgmq) }
  let(:source_table) { Pgbus.configuration.queue_name(queue) }
  let(:dlq_table) { Pgbus.configuration.dead_letter_queue_name(queue) }

  before do
    client.ensure_queue(queue)
    client.ensure_dead_letter_queue(queue)
  end

  def stored(queue_name)
    ActiveRecord::Base.connection.select_value("SELECT count(*) FROM pgmq.q_#{queue_name}").to_i
  end

  # Kill the transaction's backend right after each DLQ produce in the listed
  # runs of the transaction, and wait until it is gone.
  def lose_connection_after_produce(on_runs:)
    produces = 0
    allow(pgmq).to receive(:produce).and_wrap_original do |original, *args, **kwargs|
      result = original.call(*args, **kwargs)
      produces += 1
      if on_runs.include?(produces)
        pid = pgmq.connection.with_connection(&:backend_pid)
        ActiveRecord::Base.connection.select_value("SELECT pg_terminate_backend(#{Integer(pid)}, 5000)")
      end
      result
    end
    -> { produces }
  end

  it "leaves the message in the source queue when every run of the move loses the connection" do
    client.send_message(queue, { "job_class" => "FailingJob" })
    message = client.read_batch(queue, qty: 1, vt: 0).first
    produces = lose_connection_after_produce(on_runs: [1, 2, 3, 4, 5, 6])

    expect { client.move_to_dead_letter(queue, message) }.to raise_error(PGMQ::Errors::ConnectionError)

    expect(stored(source_table)).to eq(1)
    expect(stored(dlq_table)).to eq(0)
    expect(produces.call).to be >= 2
  end

  it "moves the message once when only the first run loses the connection" do
    client.send_message(queue, { "job_class" => "FailingJob" })
    message = client.read_batch(queue, qty: 1, vt: 0).first
    produces = lose_connection_after_produce(on_runs: [1])

    client.move_to_dead_letter(queue, message)

    expect(stored(source_table)).to eq(0)
    expect(stored(dlq_table)).to eq(1)
    expect(produces.call).to eq(2)
  end

  # The shared path: a Proc handing out ActiveRecord's raw connection (pool
  # size 1, serialized by the client's mutex). pgmq-ruby never resets a
  # callable's connection after a failure; its health check resets it on the
  # re-run. The backend is killed from a separate admin connection, because it
  # is ActiveRecord's own.
  context "with ActiveRecord's raw connection shared through a Proc" do
    let(:admin) { PG.connect(ENV.fetch("PGBUS_DATABASE_URL")) }
    let(:client) do
      config = Pgbus.configuration.dup
      config.database_url = nil
      config.connection_params = -> { ActiveRecord::Base.connection.raw_connection }
      Pgbus::Client.new(config)
    end

    before { expect(client).to be_shared_connection } # rubocop:disable RSpec/ExpectInHook

    # Shut the client's pool down before ActiveRecord reconnects: the pool
    # holds ActiveRecord's old raw connection, and connection_pool's
    # after_fork hook would otherwise finish it again in a later spec's fork.
    after do
      client.close
      admin.close
      ActiveRecord::Base.connection.reconnect!
    end

    def stored(queue_name)
      admin.exec("SELECT count(*) FROM pgmq.q_#{queue_name}").getvalue(0, 0).to_i
    end

    def lose_connection_after_produce(on_runs:)
      produces = 0
      allow(pgmq).to receive(:produce).and_wrap_original do |original, *args, **kwargs|
        result = original.call(*args, **kwargs)
        produces += 1
        if on_runs.include?(produces)
          pid = pgmq.connection.with_connection(&:backend_pid)
          admin.exec_params("SELECT pg_terminate_backend($1, 5000)", [pid])
        end
        result
      end
      -> { produces }
    end

    it "moves the message once when only the first run loses the connection" do
      client.send_message(queue, { "job_class" => "FailingJob" })
      message = client.read_batch(queue, qty: 1, vt: 0).first
      produces = lose_connection_after_produce(on_runs: [1])

      client.move_to_dead_letter(queue, message)

      expect(stored(source_table)).to eq(0)
      expect(stored(dlq_table)).to eq(1)
      expect(produces.call).to eq(2)
    end

    it "leaves the message in the source queue when every run of the move loses the connection" do
      client.send_message(queue, { "job_class" => "FailingJob" })
      message = client.read_batch(queue, qty: 1, vt: 0).first
      lose_connection_after_produce(on_runs: [1, 2, 3, 4, 5, 6])

      expect { client.move_to_dead_letter(queue, message) }.to raise_error(PGMQ::Errors::ConnectionError)

      expect(stored(source_table)).to eq(1)
      expect(stored(dlq_table)).to eq(0)
    end
  end
end
