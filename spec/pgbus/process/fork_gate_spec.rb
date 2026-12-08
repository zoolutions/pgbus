# frozen_string_literal: true

require "spec_helper"

# Issue #708: a supervisor thread holds the gate around a connect, TLS
# handshake or query, and the main thread forks only when no such thread is
# mid-call, so a child never inherits a libpq/OpenSSL lock or a half-built
# connection. A wedged holder must never block a restart for good.
RSpec.describe Pgbus::Process::ForkGate do
  subject(:gate) { described_class.new(wait_seconds: wait_seconds, logger: logger) }

  let(:wait_seconds) { 5 }
  let(:logger) { instance_double(Logger, warn: nil) }

  it "runs the fork block once the holder releases the gate" do
    events = Queue.new
    holder = Thread.new do # rubocop:disable ThreadSafety/NewThread -- joined below
      gate.hold do
        events << :held
        sleep 0.3
        events << :released
      end
    end
    sleep 0.05 until events.size.positive?

    gate.around_fork { events << :fork }
    holder.join

    expect(Array.new(events.size) { events.pop }).to eq(%i[held released fork])
  end

  it "keeps the gate for the whole fork block, so a holder waits for it" do
    events = Queue.new
    holder = nil
    gate.around_fork do
      holder = Thread.new { gate.hold { events << :held } } # rubocop:disable ThreadSafety/NewThread -- joined below
      sleep 0.2
      events << :forked
    end
    holder.join

    expect(Array.new(events.size) { events.pop }).to eq(%i[forked held])
  end

  context "when the holder outlasts the bounded wait" do
    let(:wait_seconds) { 0.2 }

    it "forks anyway and logs a warning" do
      release = Queue.new
      holder = Thread.new { gate.hold { release.pop } } # rubocop:disable ThreadSafety/NewThread -- joined below
      sleep 0.05 until gate.held?

      forked = false
      gate.around_fork { forked = true }
      release << :go
      holder.join

      expect(forked).to be true
      expect(logger).to have_received(:warn).with(no_args) do |&block|
        expect(block.call).to include("fork gate still held after 0.2s")
      end
    end
  end

  it "returns the fork block's value and releases the gate when it raises" do
    expect(gate.around_fork { 42 }).to eq(42)
    expect { gate.around_fork { raise "boom" } }.to raise_error("boom")
    expect(gate.held?).to be false
  end
end
