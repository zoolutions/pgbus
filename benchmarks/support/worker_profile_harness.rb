# frozen_string_literal: true

require "json"

# Worker profiling harness (issue #484).
#
# Answers "where does a job's wall time go?" for a REAL Pgbus::Process::Worker
# draining a real PGMQ queue, not an executor called in a loop. It runs the
# drain twice per cell: once unprofiled for an honest jobs/s, once under
# vernier for the split. Vernier is used (not stackprof) because the job work
# happens on the Concurrent::FixedThreadPool threads while the worker's main
# loop sits in a wait; vernier samples every thread and tags each sample as
# running, idle (GVL released: blocked on a socket or a condition variable) or
# stalled (runnable but waiting for the GVL).
#
# Two thread groups are split separately so neither swamps the other: the
# job-pool threads ("worker-N") and the worker's main loop thread (the one that
# reads batches and hands them to the pool). Each sample lands in one bucket:
#
#   db_wait    idle inside libpq (via pgmq-ruby or ActiveRecord) — waiting on Postgres
#   pool_wait  idle waiting to check out a connection (connection_pool or AR pool)
#   idle       idle anywhere else — a pool thread waiting for work, the loop's wake wait
#   gvl_wait   runnable but waiting for the GVL (often right after libpq returns)
#   pgbus      running; the deepest non-stdlib frame is pgbus code
#   driver     running inside pg / pgmq-ruby / connection_pool code
#   rails      running inside ActiveJob / ActiveSupport / ActiveRecord / GlobalID
#   ruby       running in stdlib, concurrent-ruby or the bench's own job
#
# Issue #618 splits the on-CPU `rails` bucket by who owns the work (the
# "inside rails" table). The leaf rails frame names it when it is specific
# (ActiveJob's log subscriber and any ActiveSupport log subscriber or logger
# frame: aj_log, which in the bench only ActiveJob's lines reach; argument deserialization
# and GlobalID: aj_arguments). Otherwise the nearest owner frame, leaf first,
# names it: Rails.application.executor's wrap (executor_wrap, its hooks
# included); ActiveJob (aj_callbacks for a callbacks leaf, notif:activejob for
# a notifications leaf, aj_other for its own code and a job's own ActiveRecord
# work); pgbus (notif:pgbus for a notifications leaf, pgbus_rails for the Rails
# code pgbus itself calls: the stat buffer's INSERT, the heartbeat's
# process row). A leaf with no owner is aj_other.
#
# The pure pieces (classification, share math, JIT label) carry no DB or
# profiler dependency and are pinned by spec/benchmarks/worker_profile_harness_spec.rb.
module WorkerProfileHarness
  BUCKETS = %i[db_wait pool_wait idle gvl_wait pgbus driver rails ruby].freeze
  # The on-CPU buckets: "of the time some thread held the GVL, whose code ran?"
  # Under the GVL a worker process runs at most one core of Ruby, so when
  # CPU/wall nears 100% this composition — not the per-thread wall split — says
  # what a CPU saving would buy.
  CPU_BUCKETS = %i[pgbus driver rails ruby].freeze
  ANY_THREAD = //

  DRIVER_PATTERNS = %w[/pg- /pgmq-ruby- /connection_pool-].freeze
  RAILS_PATTERNS = %w[/activejob- /activesupport- /activerecord- /activemodel- /railties- /globalid-].freeze
  PGBUS_PATTERN = "/lib/pgbus/"
  # libpq calls are C-function frames with no source path; their label is the tell.
  DRIVER_LABEL_PREFIX = "PG::"
  POOL_WAIT_LABELS = ["ConnectionPool::TimedStack#pop", "ConnectionPool::Queue#wait_poll"].freeze

  RAILS_SUB_BUCKETS = %w[aj_log aj_arguments aj_callbacks notif:activejob notif:pgbus executor_wrap pgbus_rails
                         aj_other].freeze
  AJ_LOG_LEAF = Regexp.union(%r{/active_job/log(?:_subscriber|ging)\.rb},
                             %r{/active_support/(?:log_subscriber|tagged_logging|broadcast_logger|logger[^/]*)\.rb})
  AJ_ARGUMENTS_LEAF = %r{/active_job/(?:arguments\.rb|serializers)|/globalid-}
  GENERIC_LEAVES = {
    callbacks: %r{/active_support/callbacks\.rb},
    notifications: %r{/active_support/notifications}
  }.freeze
  WRAP_OWNER = %r{/active_support/execution_wrapper\.rb}
  ACTIVEJOB_OWNER = "/activejob-"
  OWNED_SUB_BUCKETS = {
    executor: Hash.new("executor_wrap").freeze,
    active_job: Hash.new("aj_other").merge(callbacks: "aj_callbacks", notifications: "notif:activejob").freeze,
    pgbus: Hash.new("pgbus_rails").merge(notifications: "notif:pgbus").freeze
  }.freeze

  # vernier's per-sample category ids (Vernier::Output::Firefox::Thread::SAMPLE_CATEGORY_NAMES).
  SAMPLE_CATEGORIES = { 1 => :idle, 2 => :stalled }.freeze

  POOL_THREAD_NAME = /\Aworker-\d+\z/
  LOOP_THREAD_NAME = "pgbus-bench-worker-loop"

  Frame = Struct.new(:filename, :label, keyword_init: true)

  # The fleet cell (issue #602) also fills processes, start_skew_ms, the pg_*
  # cost fields and skip_reason; the worker and consumer cells leave them nil.
  Cell = Struct.new(:role, :location, :jit, :jobs, :wall_s, :cpu_s, :gc_s, :jobs_per_s, :pool_shares, :loop_shares,
                    :cpu_shares, :rails_sub_shares, :profile_path, :processes, :start_skew_ms, :pg_ms_per_job, :pg_statements_per_job,
                    :pg_busy_backends, :pg_top, :pg_waits, :pg_unavailable_reason, :peak_connections,
                    :budgeted_connections, :skip_reason, :ar_pool, keyword_init: true) do
    def to_h = super.transform_keys(&:to_s)
  end

  module_function

  def classify_frame(frame)
    filename = frame.filename
    return :driver if frame.label.to_s.start_with?(DRIVER_LABEL_PREFIX)
    return :ruby if filename.nil?
    return :pgbus if filename.include?(PGBUS_PATTERN)
    return :driver if DRIVER_PATTERNS.any? { |p| filename.include?(p) }
    return :rails if RAILS_PATTERNS.any? { |p| filename.include?(p) }

    :ruby
  end

  # frames: leaf first, root last; each responds to #filename and #label.
  def classify_sample(frames, category:)
    case category
    when :idle
      return :pool_wait if frames.any? { |f| pool_wait_frame?(f) }

      frames.any? { |f| classify_frame(f) == :driver } ? :db_wait : :idle
    when :stalled
      :gvl_wait
    else
      frames.each do |f|
        bucket = classify_frame(f)
        return bucket unless bucket == :ruby
      end
      :ruby
    end
  end

  # frames: a running sample's stack, leaf first, whose bucket is :rails.
  # Returns one of RAILS_SUB_BUCKETS.
  def classify_rails_frame(frames)
    index = frames.index { |f| classify_frame(f) == :rails }
    return "aj_other" unless index

    leaf = frames[index].filename.to_s
    return "aj_log" if AJ_LOG_LEAF.match?(leaf)
    return "aj_arguments" if AJ_ARGUMENTS_LEAF.match?(leaf)

    owner = rails_owner(frames.drop(index))
    return "aj_other" unless owner

    kind, = GENERIC_LEAVES.find { |_, pattern| pattern.match?(leaf) }
    OWNED_SUB_BUCKETS.fetch(owner)[kind]
  end

  # The nearest frame, leaf first, that says whose work a rails leaf is
  # doing; nil when none does.
  def rails_owner(frames)
    frames.each do |f|
      filename = f.filename.to_s
      return :pgbus if filename.include?(PGBUS_PATTERN)
      return :executor if WRAP_OWNER.match?(filename)
      return :active_job if filename.include?(ACTIVEJOB_OWNER)
    end
    nil
  end

  # [sub_bucket, weight] for a running sample in the rails bucket, else nil.
  def rails_sub_pair(frames, category, weight)
    return unless category == :running && classify_sample(frames, category: :running) == :rails

    [classify_rails_frame(frames), weight]
  end

  # The "inside rails" table: each sub-bucket as a share of the rails bucket
  # and of all on-CPU time. Cells without sub-shares (fleet rows) are skipped.
  def rails_sub_table(cells)
    lines = ["| cell | #{RAILS_SUB_BUCKETS.join(" | ")} |", "|---|#{RAILS_SUB_BUCKETS.map { "---:" }.join("|")}|"]
    cells.each do |c|
      subs = c["rails_sub_shares"] or next
      rails = c["cpu_shares"]["rails"]
      shares = RAILS_SUB_BUCKETS.map { |b| "#{percent(subs[b])} / #{percent(subs[b] * rails)}" }
      lines << "| #{c["role"]} / #{c["location"]} / #{c["jit"]} | #{shares.join(" | ")} |"
    end
    lines
  end

  def percent(share) = format("%.1f%%", share * 100)

  def pool_wait_frame?(frame)
    label = frame.label.to_s
    POOL_WAIT_LABELS.any? { |l| label.end_with?(l) }
  end

  def sample_category(id)
    SAMPLE_CATEGORIES.fetch(id, :running)
  end

  # pairs: enumerable of [bucket, weight]. Returns every bucket in `buckets`
  # order; pairs outside `buckets` are dropped before normalising.
  def shares(pairs, buckets: BUCKETS)
    totals = buckets.to_h { |b| [b, 0.0] }
    pairs.each { |bucket, weight| totals[bucket] += weight if totals.key?(bucket) }
    sum = totals.values.sum
    return totals if sum.zero?

    totals.transform_values { |v| v / sum }
  end

  # WP_BENCH_COMPLETION_BATCHING (issue #606): "1" runs every cell with
  # config.completion_batching on; unset or "0" leaves it off.
  def completion_batching?(env = ENV)
    value = env.fetch("WP_BENCH_COMPLETION_BATCHING", nil)
    return false if value.nil? || value == "0"
    return true if value == "1"

    raise ArgumentError, "WP_BENCH_COMPLETION_BATCHING must be 0 or 1 (got #{value})"
  end

  # WP_BENCH_COMPLETED_JOBS (issue #607): "archive" or "delete" sets
  # config.completed_jobs in every cell; unset leaves the setting alone (nil),
  # so the bench still runs on a branch whose Configuration predates it.
  def completed_jobs(env = ENV)
    value = env.fetch("WP_BENCH_COMPLETED_JOBS", nil)
    return if value.nil?
    return value.to_sym if %w[archive delete].include?(value)

    raise ArgumentError, "WP_BENCH_COMPLETED_JOBS must be archive or delete (got #{value})"
  end

  # WP_BENCH_COMPLETION_COMMIT (issue #619): "sync" or "async" sets
  # config.completion_synchronous_commit (true / false) in every cell; unset
  # leaves the setting alone (nil), so the bench still runs on main.
  def completion_commit(env = ENV)
    value = env.fetch("WP_BENCH_COMPLETION_COMMIT", nil)
    return if value.nil?
    return value == "sync" if %w[sync async].include?(value)

    raise ArgumentError, "WP_BENCH_COMPLETION_COMMIT must be sync or async (got #{value})"
  end

  # WP_BENCH_JITS: the JITs each cell runs under, comma-separated; YJIT and no
  # JIT when unset. zjit needs a Ruby built with it (4.1 calls it production
  # ready).
  JIT_ARGS = { "yjit" => %w[--yjit], "zjit" => %w[--zjit], "none" => [] }.freeze

  def jits(env = ENV)
    value = env.fetch("WP_BENCH_JITS", "yjit,none")
    jits = value.split(",", -1).map(&:strip)
    return jits if jits.any? && jits.uniq == jits && (jits - JIT_ARGS.keys).empty?

    raise ArgumentError, "WP_BENCH_JITS must list yjit, zjit or none, each at most once (got #{value})"
  end

  def jit_args(jit) = JIT_ARGS.fetch(jit)

  # WP_BENCH_AJ_LOGS (issue #618): how ActiveJob's per-job log lines are
  # handled in every worker cell. default keeps the bench's ActiveJob logger
  # (a plain Logger to IO::NULL: lines formatted, never written); warn gives
  # ActiveJob a TaggedLogging logger at warn (the throughput checklist's
  # recipe); quiet sets config.quiet_active_job_logs.
  AJ_LOGS_MODES = %w[default warn quiet].freeze

  def aj_logs(env = ENV)
    value = env.fetch("WP_BENCH_AJ_LOGS", "default")
    return value if AJ_LOGS_MODES.include?(value)

    raise ArgumentError, "WP_BENCH_AJ_LOGS must be default, warn or quiet (got #{value})"
  end

  # WP_BENCH_RAILS_APP (issue #618): "1" boots a minimal Rails::Application in
  # each cell so the executor runs jobs inside Rails.application.executor.wrap,
  # as it does in a host app; unset or "0" leaves Rails out and the job runs
  # bare (the shape #484 measured).
  def rails_app?(env = ENV)
    value = env.fetch("WP_BENCH_RAILS_APP", nil)
    return false if value.nil? || value == "0"
    return true if value == "1"

    raise ArgumentError, "WP_BENCH_RAILS_APP must be 0 or 1 (got #{value})"
  end

  # WP_BENCH_JOB_SHAPE (issue #649): the job every worker cell (and fleet drain)
  # runs. plain is the no-op job of #484; unique adds ensures_uniqueness
  # :until_executed with a key per job; limited adds limits_concurrency with a
  # key per job (nothing parks: every job pays the acquire and the signal);
  # batch enqueues each slice inside one Pgbus.batch.
  JOB_SHAPES = %w[plain unique limited batch].freeze

  def job_shape(env = ENV)
    value = env.fetch("WP_BENCH_JOB_SHAPE", "plain")
    return value if JOB_SHAPES.include?(value)

    raise ArgumentError, "WP_BENCH_JOB_SHAPE must be one of #{JOB_SHAPES.join(", ")} (got #{value})"
  end

  # WP_BENCH_EXECUTION_MODE (issue #649): threads (the default) or async, which
  # sets fiber isolation and runs the Worker with execution_mode: :async.
  EXECUTION_MODES = %w[threads async].freeze

  def execution_mode(env = ENV)
    value = env.fetch("WP_BENCH_EXECUTION_MODE", "threads")
    return value if EXECUTION_MODES.include?(value)

    raise ArgumentError, "WP_BENCH_EXECUTION_MODE must be threads or async (got #{value})"
  end

  # The "ActiveRecord pool" table (issue #649): the pool's stat at the moment
  # the timed drain finished (before the worker's shutdown reclaims anything),
  # and the PostgreSQLAdapter#reset! calls during the drain and the shutdown.
  def ar_pool_table(cells)
    lines = ["| cell | busy | dead | connections | resets (drain) | resets (shutdown) |",
             "|---|---:|---:|---:|---:|---:|"]
    cells.each do |c|
      pool = c["ar_pool"] or next
      lines << "| #{c["role"]} / #{c["location"]} / #{c["jit"]} | #{pool["busy"]} | #{pool["dead"]} | " \
               "#{pool["connections"]} | #{pool["resets"]} | #{pool["shutdown_resets"]} |"
    end
    lines
  end

  def jit_label
    return "yjit" if defined?(RubyVM::YJIT) && RubyVM::YJIT.enabled?
    return "zjit" if defined?(RubyVM::ZJIT) && RubyVM::ZJIT.enabled?

    "none"
  end

  # Walks a Vernier::Result and yields [bucket, weight] for every sample taken
  # on a thread whose name matches `thread_name` (a Regexp or an exact String).
  def bucket_pairs(result, thread_name)
    return enum_for(__method__, result, thread_name) unless block_given?

    each_sample(result, thread_name) do |frames, category, weight|
      yield classify_sample(frames, category: category), weight
    end
  end

  # [sub_bucket, weight] for every running rails sample on any thread (issue #618).
  def rails_sub_pairs(result)
    return enum_for(__method__, result) unless block_given?

    each_sample(result, ANY_THREAD) do |frames, category, weight|
      pair = rails_sub_pair(frames, category, weight)
      yield pair if pair
    end
  end

  # Yields [frames, category, weight] for every sample on a matching thread.
  def each_sample(result, thread_name)
    result.threads.each_value do |thread|
      next unless thread_name === thread[:name].to_s # rubocop:disable Style/CaseEquality

      categories = thread[:sample_categories] || []
      thread[:samples].each_with_index do |stack_idx, i|
        yield result.stack(stack_idx).frames, sample_category(categories[i]), thread[:weights][i]
      end
    end
  end

  def pool_shares(result) = shares(bucket_pairs(result, POOL_THREAD_NAME))
  def loop_shares(result) = shares(bucket_pairs(result, LOOP_THREAD_NAME))
  def cpu_shares(result) = shares(bucket_pairs(result, ANY_THREAD), buckets: CPU_BUCKETS)
  def rails_sub_shares(result) = shares(rails_sub_pairs(result), buckets: RAILS_SUB_BUCKETS)
end
