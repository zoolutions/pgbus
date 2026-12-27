# frozen_string_literal: true

require "spec_helper"

RSpec.describe Pgbus::Process::SignalHandler do
  let(:handler_class) do
    Class.new do
      include Pgbus::Process::SignalHandler

      attr_reader :graceful_called, :immediate_called

      def initialize
        @graceful_called = false
        @immediate_called = false
      end

      def graceful_shutdown
        @graceful_called = true
      end

      def immediate_shutdown
        @immediate_called = true
      end
    end
  end

  let(:handler) { handler_class.new }

  after { handler.restore_signals }

  describe "#setup_signals" do
    it "creates a signal_queue" do
      handler.setup_signals
      expect(handler.signal_queue).to be_a(Queue)
    end

    it "stores previous signal handlers for restoration" do
      handler.setup_signals
      expect(handler.handled_signals).to contain_exactly("INT", "TERM", "QUIT")
    end
  end

  describe "#process_signals" do
    before { handler.setup_signals }

    it "calls graceful_shutdown when INT is in the queue" do
      handler.signal_queue << "INT"
      handler.process_signals
      expect(handler.graceful_called).to be true
    end

    it "calls graceful_shutdown when TERM is in the queue" do
      handler.signal_queue << "TERM"
      handler.process_signals
      expect(handler.graceful_called).to be true
    end

    it "calls immediate_shutdown when QUIT is in the queue" do
      handler.signal_queue << "QUIT"
      handler.process_signals
      expect(handler.immediate_called).to be true
    end

    it "processes multiple signals in order" do
      handler.signal_queue << "INT"
      handler.signal_queue << "QUIT"
      handler.process_signals
      expect(handler.graceful_called).to be true
      expect(handler.immediate_called).to be true
    end

    it "does nothing when the queue is empty" do
      handler.process_signals
      expect(handler.graceful_called).to be false
      expect(handler.immediate_called).to be false
    end
  end

  # A trap cannot set a WakeSignal (its event takes a mutex), so a process that
  # idles on one has a thread watch the self-pipe (issue #712).
  describe "#setup_signals with a wake signal" do
    let(:wake_signal) { Pgbus::Process::WakeSignal.new }

    before { handler.setup_signals(wake_signal: wake_signal) }

    %w[TERM INT QUIT].each do |signal|
      it "ends the wait on the wake signal when #{signal} arrives" do
        Process.kill(signal, Process.pid)

        expect(wake_signal.wait(timeout: 5)).to be true
        expect(handler.signal_queue.pop(true)).to eq(signal)
      end
    end

    it "ends the wait again for a second signal" do
      2.times do
        Process.kill("TERM", Process.pid)
        expect(wake_signal.wait(timeout: 5)).to be true
      end
    end

    it "ends with restore_signals" do
      watcher = Thread.list.find { |thread| thread.name == "pgbus-signals" }
      expect(watcher).to be_alive

      handler.restore_signals

      expect(watcher).not_to be_alive
    end
  end

  describe "#restore_signals" do
    it "restores previous signal handlers" do
      handler.setup_signals
      expect { handler.restore_signals }.not_to raise_error
    end

    it "does nothing when setup_signals was never called" do
      expect { handler.restore_signals }.not_to raise_error
    end
  end
end
