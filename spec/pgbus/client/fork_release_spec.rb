# frozen_string_literal: true

require "spec_helper"

# Issue #708: the connections a fork must never PQfinish on the parent's
# socket. Before each fork the supervisor empties a shared-AR client's pool
# without closing ActiveRecord's connection; inside a child, an inherited
# client's idle connections get their sockets repointed at /dev/null.
RSpec.describe Pgbus::Client do
  before do
    allow(described_class).to receive(:load_pgmq_gem!)
    stub_const("PGMQ::Client", Class.new { def initialize(*args, **kwargs); end })
    real_pgmq_connection_error
    stub_pg_library_version
  end

  # A PGMQ::Client double whose connection pool yields +idle+ to #reload.
  def pgmq_with_pool(idle)
    pool = double("ConnectionPool")
    allow(pool).to receive(:reload) { |&block| idle.each(&block) }
    build_mock_pgmq.tap do |pgmq|
      allow(pgmq).to receive(:connection).and_return(double("PGMQ::Connection", pool: pool).as_null_object)
    end
  end

  def pg_connection(finished: false)
    socket = instance_double(IO, reopen: nil)
    double("PG::Connection", socket_io: socket, finished?: finished, close: nil)
  end

  describe "#discard_inherited_connections!" do
    let(:job_conn) { pg_connection }
    let(:streams_conn) { pg_connection }
    let(:finished_conn) { pg_connection(finished: true) }
    let(:client) do
      allow(PGMQ::Client).to receive(:new)
        .and_return(pgmq_with_pool([job_conn, finished_conn]), pgmq_with_pool([streams_conn]))
      described_class.new(Pgbus::Configuration.new.tap { |c| c.database_url = "postgres://localhost/x" },
                          schema_ensured: true)
    end

    it "repoints each live pooled socket at /dev/null and never closes a connection" do
      client.discard_inherited_connections!

      expect(job_conn.socket_io).to have_received(:reopen).with(IO::NULL)
      expect(streams_conn.socket_io).to have_received(:reopen).with(IO::NULL)
      expect(finished_conn.socket_io).not_to have_received(:reopen)
      expect(job_conn).not_to have_received(:close)
      expect(streams_conn).not_to have_received(:close)
    end

    it "logs and goes on when a socket cannot be repointed" do
      allow(job_conn.socket_io).to receive(:reopen).and_raise(IOError, "closed stream")
      allow(Pgbus.logger).to receive(:warn)

      expect { client.discard_inherited_connections! }.not_to raise_error
      expect(streams_conn.socket_io).to have_received(:reopen).with(IO::NULL)
      expect(Pgbus.logger).to have_received(:warn)
    end
  end

  describe "#release_shared_connection!" do
    let(:ar_conn) { pg_connection }
    let(:client) do
      allow(PGMQ::Client).to receive(:new).and_return(pgmq_with_pool([ar_conn]))
      described_class.new(Pgbus::Configuration.new.tap { |c| c.connection_params = -> { ar_conn } },
                          schema_ensured: true)
    end

    it "empties the pool without closing ActiveRecord's connection" do
      client.release_shared_connection!

      expect(client.pgmq.connection.pool).to have_received(:reload)
      expect(ar_conn).not_to have_received(:close)
      expect(ar_conn.socket_io).not_to have_received(:reopen)
    end
  end
end
