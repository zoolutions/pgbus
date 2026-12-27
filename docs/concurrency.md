# Concurrency in pgbus

pgbus runs threads by design: a worker process has a claim loop, an execution
pool and several helper threads, and a web process running streams has a LISTEN
thread and a dispatcher. This page lists them, says which state is shared and
how it is guarded, what is fiber-local, and how far pgbus is from running parts
of itself inside a Ractor. It is held to these rules by
[conformance-kit](https://github.com/zoolutions/conformance-kit) (issue #527):
the `rubocop-thread_safety` cops, thread and fiber race specs, a Ractor canary
and `conformance-audit --strict`.

## Threads per process

Every thread has one owner that starts it once and a `stop`/`shutdown` that
ends it. Those joins are bounded, and what happens past the budget is the
owner's: an immediate shutdown kills the pool's remaining jobs and the health
server kills its accept loop, while the streamer and the notify listener leave
a thread stuck in a slow call to exit on its own (the streamer logs any that
outlive its budget). The process heartbeat's timer is shut down without
waiting for a beat in flight. The inline `# rubocop:disable
ThreadSafety/NewThread` next to each `Thread.new` names the owner and how it
stops the thread.

| Process | Thread | Owner, and how it stops |
|---|---|---|
| Worker, consumer | the claim loop (main thread) | `Worker#run` / `Consumer#run`; TERM drains, QUIT stops |
| | execution pool: N pool threads (`:threads`) or one Async reactor thread (`:async`) | `ExecutionPools::ThreadPool` / `AsyncPool`; `shutdown` + `wait_for_termination`, `kill` as the last resort |
| | `pgbus-visibility-heartbeat` | `VisibilityHeartbeat`, started by the first tracked job; `Worker#shutdown` calls `stop` |
| | `pgbus-completer` (worker, `completion_batching` only) | `Process::Completer`, one per worker; `Worker#shutdown` calls `stop` after the pool terminated, `Worker#immediate_shutdown` before it kills the pool. `stop` flushes what is pending and joins; job threads wait on a per-job `Waiter` (Mutex + ConditionVariable) |
| | notify listener (fork scope) or wake pipe watcher (supervisor scope) | `Process::NotifyListener` / `Process::WakePipe`; `stop` joins it |
| | `pgbus-signals`, which waits on the signal self-pipe and ends the claim loop's idle wait (the trap cannot take the wake signal's mutex) | `Process::SignalHandler#setup_signals`; `restore_signals` kills and joins it before the pipe closes |
| | process heartbeat (`Concurrent::TimerTask`) | `Process::Heartbeat`; `stop` shuts the timer down (a beat in flight finishes on its own) |
| Supervisor | the notify hub's one listener (supervisor scope: one LISTEN connection per host, forks are woken over pipes) | `Process::NotifyHub`; `stop` joins it |
| | process heartbeat (`Concurrent::TimerTask`) | `Process::Heartbeat`; `stop` shuts the timer down |
| | health server accept loop | `Web::HealthServer`; `stop` joins it, then kills it if it hangs |
| Supervisor and its children | a short-lived thread per `TTIN`, logging the thread dump the trap snapshotted (the trap cannot take the logger's lock) and flushing the log devices | `Process::Supervisor#install_thread_dump_trap`; ends when the dump is written |
| Web (streams) | LISTEN thread (parked in `IO.select` on its PG socket and a wake pipe; the PG connection is listener-thread-only, while callers hand LISTEN/UNLISTEN commands over through a queue, get their ack through a per-call queue, and signal the thread through the pipe, which `stop` uses too after clearing `@running`), dispatcher, heartbeat, peer-close watcher, outbound pump writers | `Web::Streamer::Instance`, built once per process under `Streamer`'s lock; `shutdown!` stops them and joins each within a budget, logging any still running past it. The heartbeat passes `streams_fanout_write_deadline_ms` (250 ms) to each socket write, as the dispatcher's fan-out does; it bounds the write once the heartbeat holds the connection's mutex, and a concurrent dispatcher or pump write on that connection can delay its turn beyond 250 ms |
| | hub client reader (Puma cluster mode) | `Web::Streamer::HubClient`; ends with its socket |
| Puma master | hub accept / fanout / status loops, one reader and writer per worker | `Web::Streamer::MasterHub`; `stop` joins the three hub loops and closes the worker sockets, which ends their readers and writers |

**Immediate shutdown (QUIT).** A worker or consumer stops taking work, gives the
running jobs `config.immediate_shutdown_grace` seconds (default 2) to finish,
and only then kills the pool. Both pool types wait for the killed jobs to
unwind, and every ActiveRecord connection whose thread or fiber is gone is
reaped, so none stays checked out by a dead job.

## Shared state, and how it is guarded

- **Built at load, never by a lazy `||=`.** A memo two first callers can race
  builds two objects: two clients (one pool orphaned), two filter registries
  (a registered filter lost), two Mutexes (no exclusion at all). Module state
  is created in the module body: `Pgbus.configuration`, the stream cache, the
  loaders, `Streams.filters` and `.coalescer`, `VisibilityHeartbeat`'s lock and
  entry table, every handler class's dedup cache. `Pgbus.client` is the one
  lazy memo left (it resolves connection options, which a `rake db:` task must
  not need), and it is built under a lock.
- **Locks live in class or module instance variables, never in constants**: a
  constant holding a Mutex cannot be read from a non-main Ractor.
- **Check-then-act is atomic**: installing the metrics and AppSignal
  subscribers, `DedupCache#mark!`, the process-wide warn-once flags (the
  dashboard's, the batch probes', `StreamQueue`'s). A `Configuration`'s own
  deprecation warnings are deduped without a lock: at worst one is logged twice.
- **Memos handed to other threads are frozen and replaced whole**, never
  mutated in place (`StreamQueue.all_names`, the streamer `Registry`'s
  per-stream and all-connection snapshots), so a caller iterating one can
  never see it change.
- **No fork inside a supervisor thread's connect or heartbeat write**, within a
  bounded wait (issue #708). `fork()` copies only the calling thread, so a fork
  during another thread's connect, TLS handshake or query hands the child a lock
  or a half-built connection that thread owned. The hub listener (connect to
  publish, each reconnect attempt, never its backoff sleep) and the supervisor's
  heartbeat (each write) hold the supervisor's `Process::ForkGate`; every
  `fork_*` forks inside it, waiting at most 15 s before it logs and forks
  anyway. The listener's published connection (LISTEN, `wait_for_notify`, the
  health check) runs outside the gate: holding it there would stall every fork
  for a health-check cycle, and the child scrubs that connection with
  `close_inherited_socket!`. Lock order is always the gate, then
  the heartbeat's own mutex.
- **Idempotent schema probes** (does this table or column exist yet?) may race:
  both callers store the same answer. Their inline disables say so.

## Fiber-local state, and the hop rule

`Thread.current[]` is fiber-local on every Ruby, and pgbus relies on that for
state that belongs to one unit of work:

- the broadcast options a Turbo helper passes down (`Streams::BroadcastOpts`:
  `durable:`, `exclude:`, `visible_to:`, `event:`, `coalesce:`);
- the batch a job is enqueued into, and a job's retry bookkeeping
  (`Batch`);
- the uniqueness key an enqueue acquired (`ActiveJob::Adapter`);
- the per-request watermark cache (`Streams::WatermarkCacheMiddleware`);
- a block-form `Pgbus::Testing.fake! { }`;
- whether this fiber holds a checkout of a PGMQ connection, so a call nested
  in it (every call inside a PGMQ transaction) reuses that connection without
  pgmq-ruby's reconnect re-run (`Client::MidFlightGuard`; set and cleared with
  async interrupts deferred).

**The hop rule**: these values are visible only in the fiber (and thread) that
set them. Hop to another fiber or thread between setting and reading, for
example by broadcasting from an `Async` task spawned inside a `BroadcastOpts`
block, and the options are gone. That is by design: a sibling Async task must
not see another task's options. Set them in the fiber that broadcasts.

Process-wide settings are the opposite: the test mode set by `fake!` without a
block, the configuration, the filter registry. They are visible from every
thread and fiber.

Async execution mode needs `config.active_support.isolation_level = :fiber`
(see the README's "Async execution mode"), so ActiveRecord connections and
`CurrentAttributes` are fiber-scoped too.
pgbus's own ActiveRecord work on a job fiber (the uniqueness, concurrency,
batch, failed-event and job-stat bookkeeping) runs inside
`connection_pool.with_connection`, so it returns its connection before the
fiber ends instead of leaving it for the pool's reaper (issue #649).

## Ractor readiness

Nothing in pgbus runs in a non-main Ractor today, and nothing has to: jobs are
ActiveRecord-bound, and the loops are IO-bound and release the GVL. What is in
place:

- **Finalized at boot.** `Pgbus.finalize!` freezes every plain-data setting
  into a Ractor-shareable value, with no app code calling it: the engine's
  `after_initialize` runs it in a Rails app, the end of each `Pgbus.configure`
  without Rails, and `pgbus start` again after its flags. Callables, the logger
  and anything else that cannot be made shareable stay as they are, on the main
  Ractor; they never make finalizing raise.
- **A snapshot for non-main Ractors.** `Pgbus.configuration` stays on the main
  Ractor. Each finalize also publishes `Pgbus.configuration_snapshot`, a
  Ractor-shareable `Configuration::Snapshot` of the settings pgbus's
  Ractor-safe code reads (today the `queue_prefix`), which any Ractor can read.
  `Pgbus.stream_key`, `Pgbus.stream_key!` and `Pgbus.stream_name_budget` read
  the live configuration on the main Ractor and the snapshot elsewhere, so a
  non-main Ractor sees the prefix as the last finalize left it (`Pgbus.finalize!`,
  or a `Pgbus.configure` that finalizes: not one a Rails app runs while it
  boots, which the engine's `after_initialize` publishes), and `Pgbus.reset!`
  publishes the defaults. A setter alone does not publish.
- **A shareable seam.** The values the LISTEN thread hands the dispatcher, and
  the frames the dispatcher hands a connection (`WakeMessage`,
  `StreamEnvelope`, `ReadAfter::Envelope`, and since #621 the frozen Hash of
  prebuilt SSE frames, msg_id → frozen String, built once per wake), are
  `Ractor.shareable?`, so a future Ractor dispatcher could pass them by
  reference.
- **A canary** (`spec/pgbus/ractor_canary_spec.rb`, Ruby 4.0): stream names,
  full stream keys and their queue-name budget, durable and presence pattern
  resolution, the event serializer and the dispatch seam run inside a non-main
  Ractor.
- **A kino smoke** (CI's report-only `kino-smoke` job, `script/kino_smoke.sh`):
  [kino](https://github.com/yaroslav/kino) serves the dummy app, and the job
  sends `GET /up` and opens one SSE subscription, in streaming-body mode since
  kino has no `rack.hijack`. A threaded run is the control; the Ractor run,
  through `ractor-rails-shim`, records the first blocker in the job summary.
  Today that blocker is in Rails, before pgbus handles the request: making the
  app shareable freezes Rails' routes reloader, which loads the routes lazily
  on the first request, so every request answers 500 with a `FrozenError`
  from it. kino names the first frame inside the project as the error's site,
  which is pgbus's `Streams::WatermarkCacheMiddleware#call` handing the
  request on, not where the error is raised. The smoke runs with reloading off,
  as in production, but with eager loading off too: with eager loading on,
  making the app shareable freezes STDOUT and kino cannot boot.
- **The audit**: `bundle exec conformance-audit --strict` reports every constant
  and class/module instance variable under `Pgbus` that is not shareable. What
  is main-only by design is listed in `.conformance.yml` with its reason.

The blockers, in order:

1. `Pgbus.configuration` is main-only: it holds the logger and the app's
   callables. Code that reads a setting from it runs in a non-main Ractor only
   once it reads that setting through `Pgbus.configuration_snapshot`, as the
   stream keys do; the snapshot gains a setting when such code needs it.
2. The PGMQ client and its connection pools are per process.
3. ActiveRecord itself is reachable from non-main Ractors only through Rails'
   own proxying, which is not there yet.
