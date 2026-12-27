# frozen_string_literal: true

module Pgbus
  module Process
    module SignalHandler
      def self.included(base)
        base.attr_reader :signal_queue
      end

      # The signals setup_signals has installed handlers for (and will restore on
      # restore_signals). Empty until setup_signals runs.
      def handled_signals
        (@previous_handlers || {}).keys
      end

      # `wake_signal` is for a loop that idles on a WakeSignal instead of
      # interruptible_sleep: a signal then ends that wait too. Not both in one
      # process, since each drains the self-pipe.
      def setup_signals(wake_signal: nil)
        @signal_queue = Queue.new
        @previous_handlers = {}
        @self_pipe_r, @self_pipe_w = IO.pipe

        %w[INT TERM QUIT].each do |sig|
          @previous_handlers[sig] = trap(sig) do
            @signal_queue << sig
            # Wake any IO.select / interruptible_sleep call
            @self_pipe_w.write_nonblock(".", exception: false)
          end
        end
        watch_signals(wake_signal) if wake_signal
      end

      def restore_signals
        @previous_handlers&.each do |sig, handler|
          trap(sig, handler || "DEFAULT")
        end
        # Before the pipe closes under it.
        @signal_watcher&.kill&.join
        @self_pipe_r&.close unless @self_pipe_r&.closed?
        @self_pipe_w&.close unless @self_pipe_w&.closed?
      end

      def process_signals
        while (sig = begin
          @signal_queue.pop(true)
        rescue StandardError
          nil
        end)
          case sig
          when "INT", "TERM"
            graceful_shutdown
          when "QUIT"
            immediate_shutdown
          end
        end
      end

      # Sleep that can be interrupted by signals. Use this instead of Kernel#sleep
      # in any loop that needs to respond to INT/TERM/QUIT promptly.
      def interruptible_sleep(seconds)
        @self_pipe_r.wait_readable(seconds)
        drain_self_pipe
      end

      def graceful_shutdown
        raise NotImplementedError
      end

      def immediate_shutdown
        raise NotImplementedError
      end

      private

      # The trap cannot set a WakeSignal itself (issue #712): its event takes a
      # mutex, and a Thread::Queue pushed from a trap does not wake the thread
      # the trap interrupted. So a thread waits on the self-pipe and does it.
      def watch_signals(wake_signal)
        @signal_watcher = Thread.new do # rubocop:disable ThreadSafety/NewThread -- one per process, ended by restore_signals
          loop do
            interruptible_sleep(nil)
            wake_signal.notify!
          end
        end
        @signal_watcher.name = "pgbus-signals"
      end

      def drain_self_pipe
        loop { @self_pipe_r.read_nonblock(256) }
      rescue IO::WaitReadable, EOFError
        # pipe drained
      end
    end
  end
end
