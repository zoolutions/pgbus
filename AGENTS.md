# Pgbus

PostgreSQL-native job processing and event bus for Rails, built on PGMQ.

Project instructions for every agent: Claude Code (`CLAUDE.md` imports this file); Grok, Cursor,
Copilot and Codex read this file directly. Claude's workflow comes from the `flow` and `ruby-gem`
plugins (`.claude/settings.json`), which act on the facts in `## Workflow` below.

## Tech Stack

- **Ruby**: >= 3.3 | **Rails**: >= 7.1
- **Transport**: pgmq-ruby (PGMQ — extension or embedded SQL)
- **Concurrency**: concurrent-ruby
- **Autoloading**: zeitwerk
- **Testing**: RSpec
- **Linting**: RuboCop

## Critical Rules

### Never Do
1. **NO direct PGMQ calls** — always go through `Pgbus::Client`
2. **NO hardcoded queue names** — use `config.queue_name()`
3. **NO raw SQL in dashboard** — use `Web::DataSource`
4. **NO `Marshal.load`** — JSON serialization only
5. **NO unsynchronized shared state** — use Mutex or Concurrent primitives, built at load (never an unguarded `@x ||=` on module state); a `ThreadSafety/*` disable only with the reason it is safe next to it. See `docs/concurrency.md`
6. **NO swallowing errors** — log via `Pgbus.logger`, track in `pgbus_failed_events`
7. **NO `Record` suffix on model classes** — see Model Naming below
8. **NO hand-formatted time in the dashboard** — no raw `*_at`/`vt`/`*_age_sec` output, no `strftime`/`time_ago_in_words`: use `pgbus_time` / `pgbus_timestamp` / `pgbus_absolute_time` for moments, `pgbus_duration` for seconds and `pgbus_ms_duration` for milliseconds (`Pgbus::Web::TimeFormat`; full mapping in `docs/dashboard.md`). Enforced by `Pgbus/DashboardTimeFormatting` (Ruby) and `spec/pgbus/web/time_conventions_spec.rb` (ERB)

### Always Do
1. **TDD**: Write tests BEFORE implementation
2. **Worker recycling**: Configure `max_jobs`, `max_memory_mb`, `max_lifetime`
3. **Dead letter routing**: Check `read_ct` > `max_retries`
4. **LISTEN/NOTIFY**: Use `enable_notify_insert` for instant wake-up
5. **Queue prefix**: All queues through `config.queue_name()`
6. **Visibility timeout**: Always pass `vt:` parameter on reads
7. **Performance**: Measure before/after for hot-path changes (`/ruby-gem:perf`); no speed claim without a same-machine baseline; see `docs/performance.md`
8. **Coverage**: target 80% overall, 100% for the ActiveJob adapter, event bus, process model, `Client`, `Configuration`, `Web::DataSource` and `Web::Authentication` (enforced SimpleCov floors today: 89% line, 75% branch, `spec/spec_helper.rb`). Unit specs mock `Pgbus::Client`; a real PGMQ only in `spec/integration/`

## Commands

```bash
bundle exec rspec          # Run tests
bundle exec rubocop        # Lint (includes conformance-kit's ThreadSafety cops)
bundle exec rbs -I sig validate           # RBS signatures in sig/ (spec/pgbus/rbs_spec.rb checks they cover the code)
bundle exec conformance-kit check         # The conformance gate on Ruby 4.0: doctor, bin/conformance-db, the Ractor canary, conformance-audit --strict
bundle exec rake           # Both
bundle exec rake bench     # Unit benchmarks (serialization, client, executor)
bundle exec rake bench:one[client_bench]  # Single benchmark by name
bundle exec rake bench:memory             # Detailed memory profiling
bundle exec rake bench:integration        # Real DB benchmarks (requires PGBUS_DATABASE_URL)
bundle exec rake bench:streams            # SSE streaming benchmarks (requires PGBUS_DATABASE_URL)
bundle exec rake bench:streams_scale      # 100 / 1 000 SSE clients on one Puma process (requires PGBUS_DATABASE_URL)
bundle exec rake bench:worker_profile     # Real Worker: jobs/s + where a job's time goes (requires PGBUS_DATABASE_URL)
bundle exec rake bench:queue_metrics      # Web::DataSource#queues_with_metrics at 100 / 1 000 / 5 000 queues (requires PGBUS_DATABASE_URL)
bundle exec rake frontend:css             # Rebuild app/frontend/pgbus/style.css after adding a Tailwind class to a view
bundle exec rake frontend:js              # Rebuild the committed .min.js + .min.js.map after editing app/frontend/pgbus/**/*.js or the stream element
bundle exec rake frontend:js_check        # CI drift guard: fails when a committed .min.js is stale
bundle exec rake dummy:server            # Dashboard on http://localhost:3003/pgbus with stub sample data (no database)
bundle exec rspec spec/system/accessibility_spec.rb  # axe WCAG 2.1 AA (+ 2.2 target size) gate, every dashboard page, light + dark
bin/lighthouse [-i N] [--pages /pgbus,…]  # Lighthouse scores per page, against a running dummy:server
bin/release list                          # Last releases + next patch/minor/major version
bin/release [minor|major|X.Y.Z] [-n]      # Cut a release (patch by default) via rake release (rakelib/release.rake, shared across the zoolutions gems); -n = dry run
```

Command output is condensed by rtk (PreToolUse hook). `.rtk/filters.toml` covers this repo's
scripts (`rake build`); every edit to it needs `rtk trust --yes` + `rtk verify`. Write commands in
hook-rewritable shapes: no `for`/subshell wrappers, no `| head` on rtk-handled commands,
`bundle exec rubocop` not `bin/rubocop`.

## Workflow

- **Verify:** `bundle exec rubocop app benchmarks config gemfiles lib spec Gemfile Rakefile pgbus.gemspec` · `bundle exec rbs -I sig validate` · `bun run lint:herb` · after JS / a new Tailwind class: `bundle exec rake frontend:js` / `frontend:css` · `docs/**`: `cd docs && bin/rails g rails_icons:sync --library=lucide --force --quiet && bun install && bun run build:css && bundle exec rake lint && bundle exec rspec`
- **Specs:** fast loop `bundle exec rspec <file>`; full suite `bundle exec rspec spec/pgbus/ spec/generators/ spec/requests/ spec/rubocop/ spec/benchmarks/ spec/i18n_spec.rb spec/pgbus_spec.rb`, `spec/integration/` (`PGBUS_DATABASE_URL`), `spec/system/` (Playwright); two worktrees at once: yes, integration with a database each
- **CI:** required `Lint`, `Lint (Ruby 3.3 floor)`, the five `Ruby … (Rails …)` legs on 3.3–4.0, `Integration (PG 17|18)`, `System Tests`, both `conformance / …`, `cubic · AI code reviewer`; `Security` (`bundle-audit`) fails the job but is not in the ruleset, so keep it green; the Ruby 4.1 legs (`Ruby 4.1 (Rails …)`, `Integration (PG 18, Ruby 4.1)`) are not in the ruleset either, so keep them green; `Benchmarks`, `kino smoke` report only; `Build & test` on `docs/**` only; full suite on the PR; failure report none
- **Review bot:** cubic
- **Merge:** squash — `gh pr merge <PR> --squash --delete-branch`
- **PR contract:** `## Summary` (`Closes #N`), `## Test plan`; labels per `## Labels`; dashboard change: before/after screenshots, light + dark; hot-path change: the before/after bench
- **Conflicts:** `CHANGELOG.md` — both sides' bullets under `[Unreleased]`, by category, no duplicate subheads; `lib/pgbus/version.rb` — main's (only `bin/release` bumps it); `Gemfile.lock` `gemfiles/rails_7_1.gemfile.lock` `docs/Gemfile.lock` — main's, `pgbus (X.Y.Z)` pin set to `version.rb` by hand, dependency changes via `bundle install`, never `bundle lock`; `bun.lock` `docs/bun.lock` — main's + `bun install`; `style.css` `*.min.js` — rebuild with `rake frontend:css` / `frontend:js`; `vendor/turbo.js` `vendor/apexcharts.js` — one side whole; routes files, `docs/app/models/doc.rb` — both, main's first
- **Worktree setup:** `bun install --frozen-lockfile`; undo none
- **Release:** `bin/release <v>`; changelog `CHANGELOG.md`, heading `## [X.Y.Z] - YYYY-MM-DD` under `## [Unreleased]`; prep none; lockfiles `Gemfile.lock` `gemfiles/rails_7_1.gemfile.lock` `docs/Gemfile.lock`; docs `deploy-docs.yml` on release; human none
- **Main health:** `gh run list --workflow main.yml --branch main --event push --limit 1 --json conclusion,headSha`
- **Upstream:** libraries we own `zoolutions/*` except pgmq-ruby, a fork whose upstream (`mensfeld/pgmq-ruby`) is a third party: draft only, the operator files it; scrub none
- **Bench:** `bundle exec rake bench`, one `bundle exec rake bench:one[<name>]`; hot paths `docs/performance.md`; CI holds none

## Agent commands

Plugins (`.claude/settings.json`): `/flow:lfg`, `/flow:plan`, `/flow:follow-through`, `/flow:finish-prs`,
`/flow:github-review-pr` (`-failures`, `-comments`), `/flow:review-pr`, `/flow:tdd`, `/flow:debug-flaky`,
the `flow:fable-validator` agent; `/ruby-gem:release`, `/ruby-gem:perf`. Local (`.claude/commands/`):
`/architect` (layer order), `/security` (PGMQ ops, connections, auth, deserialization).

**Models.** Sessions run on `opus` with `fable` as the advisor (`.claude/settings.json`); consult it
before choosing an approach, a schema or public API, a migration, a dependency, anything
irreversible, and when a failure repeats. Every spawned agent names its `model:`; one that does not
runs on `sonnet` (`CLAUDE_CODE_SUBAGENT_MODEL`), never on the session's model.

## Architecture

```
Layer 6: Dashboard       app/controllers/pgbus/, app/views/pgbus/
Layer 5: CLI             lib/pgbus/cli.rb
Layer 4: Process Model   lib/pgbus/process/ (supervisor, worker, dispatcher, consumer)
         Execution Pools lib/pgbus/execution_pools/ (thread_pool, async_pool)
Layer 3: Event Bus       lib/pgbus/event_bus/ (publisher, subscriber, registry, handler)
Layer 3b: Workflows      lib/pgbus/workflow.rb, lib/pgbus/workflow/ (DSL, States, runner, StepJob, signals, fan_out, sweep)
Layer 2: ActiveJob       lib/pgbus/active_job/ (adapter, executor)
Layer 1: Client          lib/pgbus/client.rb (PGMQ wrapper)
Layer 0: Config          lib/pgbus/configuration.rb, config_loader.rb
```

## Model Naming

ActiveRecord models live in `app/models/pgbus/` and inherit from `Pgbus::ApplicationRecord`.
**Never use a `Record` suffix.** Resolve naming conflicts as follows:

| Model Class | Table | Why not the obvious name |
|---|---|---|
| `Pgbus::BusRecord` | (abstract) | Base class in `lib/pgbus/` — loaded by Zeitwerk gem loader, avoids engine boot-order issues |
| `Pgbus::ApplicationRecord` | (abstract) | Backward-compatible alias for `BusRecord` in `app/models/` |
| `Pgbus::BatchEntry` | `pgbus_batches` | `Pgbus::Batch` is the batch API class |
| `Pgbus::BlockedExecution` | `pgbus_blocked_executions` | — |
| `Pgbus::ProcessEntry` | `pgbus_processes` | `Process` conflicts with Ruby's `Process` module |
| `Pgbus::ProcessedEvent` | `pgbus_processed_events` | — |
| `Pgbus::RecurringExecution` | `pgbus_recurring_executions` | — |
| `Pgbus::RecurringTask` | `pgbus_recurring_tasks` | `Pgbus::Recurring::Task` is a different namespace |
| `Pgbus::Semaphore` | `pgbus_semaphores` | `Pgbus::Concurrency::Semaphore` is a different namespace |
| `Pgbus::WorkflowEntry` | `pgbus_workflows` | `Pgbus::Workflow` is the DSL base class |
| `Pgbus::WorkflowStep` | `pgbus_workflow_steps` | — |
| `Pgbus::WorkflowEvent` | `pgbus_workflow_events` | — |
| `Pgbus::WorkflowSignal` | `pgbus_workflow_signals` | — |

When a model name collides with a service/module name, prefer `Entry` suffix or a descriptive alternative over `Record`.

## Separate Database Support

Pgbus supports running in the primary database or a dedicated database (like SolidQueue).

**Configuration** (`config.connects_to`):
- `nil` (default) — uses the primary Rails database
- `{ database: { writing: :pgbus } }` — uses a separate database

**Generator flags**:
- `rails generate pgbus:install --database=pgbus` — migrations go to `db/pgbus_migrate/`
- `rails generate pgbus:add_recurring --database=pgbus` — recurring migrations also go to `db/pgbus_migrate/`
- `rails generate pgbus:upgrade_pgmq --database=pgbus` — upgrade migrations also go to `db/pgbus_migrate/`
- `rails generate pgbus:tune_fillfactor --database=pgbus` — fillfactor tuning for existing installations
- Without `--database` — migrations go to `db/migrate/` (default)

**database.yml example**:
```yaml
production:
  primary:
    <<: *default
    database: myapp_production
  pgbus:
    <<: *default
    database: myapp_pgbus_production
    migrations_paths: db/pgbus_migrate
```

## Key Design Decisions

- Worker recycling via `max_jobs_per_worker`, `max_memory_mb`, `max_worker_lifetime` — fixes solid_queue's memory leak problem
- LISTEN/NOTIFY via PGMQ's `enable_notify_insert` for instant wake-up (polling as fallback only)
- Dead letter queues: after `max_retries` failed reads (tracked by PGMQ's `read_ct`), move to `_dlq` queue
- Idempotent events: `pgbus_processed_events` table with (event_id, handler_class) unique index
- Dashboard via Tailwind CDN + Turbo CDN — zero npm dependency
- PGMQ schema install: extension-first with embedded SQL fallback (`pgmq_schema_mode: :auto | :extension | :embedded`)
- Fillfactor=70 on queue tables: reserves 30% page space to reduce page density during PGMQ's heavy read UPDATE churn
- Proactive table maintenance: dispatcher periodically checks pg_stat_user_tables for bloated tables and vacuums them (inspired by pgque)

## PGMQ Schema Management

PGMQ can be installed via PostgreSQL extension or embedded SQL (no extension required).

**Configuration** (`config.pgmq_schema_mode`):
- `:auto` (default) — tries extension, falls back to embedded SQL
- `:extension` — requires the pgmq PostgreSQL extension
- `:embedded` — uses vendored SQL, no extension needed

**Generators**:
- `rails generate pgbus:install --pgmq-schema-mode=auto` — initial setup
- `rails generate pgbus:upgrade_pgmq` — upgrade PGMQ schema to latest vendored version

**Rake tasks**:
- `rake pgbus:pgmq:status` — show installed vs available PGMQ version
- `rake pgbus:pgmq:versions` — list vendored PGMQ versions

**Key files**: `lib/pgbus/pgmq_schema.rb`, `lib/pgbus/pgmq_schema/pgmq_v*.sql`

## Queue Naming

All PGMQ queues are prefixed: `{queue_prefix}_{name}` (default: `pgbus_default`).
DLQ queues append `_dlq` suffix.

## Labels

Every pull request carries exactly one `type` label and at least one `area`
label from `.github/labels.yml` — never a `status` label. `/flow:plan` labels the
issue (`plan` + type + areas), `/flow:lfg` copies the issue's `type` and `area` labels onto the PR (never
`plan` or another status label). Without an issue, the type comes from the
change's conventional-commit prefix and the areas from
`bin/labels infer $(git diff --name-only origin/main...HEAD)`. Labels change in
the manifest and reach GitHub with `bin/labels sync`, never through the UI.
Rules: `.github/LABELS.md`. `bin/labels` + `.github/LABELS.md` are the shared
labels kit (canonical copy in docs-kit): never edit them in place.

## Dashboard changes (quality gates)

Every change to a dashboard view, its CSS, its JS or the badge helpers is tested in this order.
The long form, with the token rules and how to read a violation, is `docs/dashboard.md`.

1. **System spec first.** Assert in words: state words, reasons, what-happens-next text, the empty
   state, the pager, bulk actions. Anything visual is checked in both themes (`visit_dark(path)`).
2. **Sample data.** Every new data-source method goes into `Pgbus::Test::StubDataSource` (sparse
   default) and its `SampleData` module (`fill_sample_data!`), so `rake dummy:server`, the axe gate,
   Lighthouse and the screenshots all show it. There is one stub; the dummy server uses it.
3. **Contrast.** `spec/pgbus/web/dark_mode_contrast_spec.rb` (static) and
   `spec/system/accessibility_spec.rb` (axe, light + dark) stay green. No `except:`, no accepted debt:
   a red page is fixed.
4. **Build + lint.** `bundle exec rake frontend:css` after any new Tailwind class, `bundle exec rake frontend:js`
   after any JS edit (the dashboard and the stream element load only the committed `.min.js`; ApexCharts
   is served as vendored, `vendor/apexcharts.js`), `bun run lint:herb`.
   Every timestamp, age and duration goes through the `TimeFormat` helpers (`pgbus_time`,
   `pgbus_timestamp`, `pgbus_absolute_time`, `pgbus_duration` for seconds, `pgbus_ms_duration` for
   milliseconds; table in `docs/dashboard.md`); the time cop and
   `time_conventions_spec.rb` fail on anything else.
5. **New page?** Add its URL to `lighthouserc.dashboard.json` — the route-coverage example fails
   otherwise, and that file is the page list for both gates.
6. **Screenshots.** Before/after, light + dark, on the PR with `gh pr create --attach` (next section).
7. **Lighthouse** on demand with `bin/lighthouse` against `rake dummy:server`; it also runs monthly
   in Actions (`.github/workflows/lighthouse.yml`, report-only).

## Screenshots on PRs and issues (always)

The dashboard (`app/controllers/pgbus/`, `app/views/pgbus/*.html.erb`, `app/frontend/pgbus/`) is
a real UI — Tailwind + Turbo + ApexCharts. Any change to a dashboard view, its CSS, or its JS
ships with before/after pictures **on the PR**, attached from the terminal. Never a local path, a
base64 blob, or "screenshot available on request".

```bash
gh pr create --attach './after.png#Queue detail page with retry counts' --title … --body …   # picture in hand already
gh pr comment <n> --attach './after.png#Queue detail page with retry counts' --body 'Before/after for the queue detail page.'
gh pr comment <n> --attach ./before.png --attach ./after.png   # repeat the flag, up to 50 files
gh issue comment <n> --attach ./repro.mp4                       # video renders as a player
```

- Quote the whole argument: the alt text has spaces and bare `<`/`>` would redirect. `<file>#<alt text>`
  sets the alt text; without it the filename is used. A body that already
  references the file (`![alt](./after.png)`) gets that reference rewritten to the uploaded
  asset, so images can sit inline; unreferenced attachments are appended at the end.
- `create`, `edit` and `comment` all take `--attach` (all three landed in gh 2.99). Attach at create time when
  the picture already exists; comment when it comes later, as it does after a verification run
  against `rake dummy:server`.
- Capture with the tool already in hand: `agent-browser screenshot <file>` or the Playwright MCP
  `browser_take_screenshot`. Save under the scratchpad, never in the repo.
- No `--attach` flag means an old `gh`: `brew upgrade gh`.

## More Documentation

See `docs/` directory:
- `docs/performance.md` — Hot paths, measuring guide, allocation budgets, CI integration
- `docs/dashboard.md` — Dashboard checks, button/table/pager conventions, time helpers, contrast tokens, axe and Lighthouse
- `docs/concurrency.md` — Shared state, thread and Ractor safety
