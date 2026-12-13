# Jobs.cr

[![CI](https://github.com/radbas/jobs.cr/actions/workflows/ci.yml/badge.svg)](https://github.com/radbas/jobs.cr/actions/workflows/ci.yml)

A durable job queue for Crystal in SQLite, with workers, retries and schedules. No Redis or other queue service: the jobs live in a table of your database, and a job is enqueued in your own transaction, together with the write that causes it.

It needs Crystal 1.22 or later and works with SQLite only, 3.45 or later. Its only dependency is [crystal-sqlite3](https://github.com/crystal-lang/crystal-sqlite3), and it takes the [crystal-db](https://github.com/crystal-lang/crystal-db) types that come with it (`DB::Database`, `DB::Connection`). Its SQL is SQLite's: other adapters aren't supported.

## Installation

1. Add the dependency to your `shard.yml`:

   ```yaml
   dependencies:
     radbas-jobs:
       github: radbas/jobs.cr
       version: ~> 0.3
   ```

2. Run `shards install`

## Usage

```crystal
require "radbas-jobs"

db = DB.open("sqlite3:./data.db?journal_mode=wal&busy_timeout=5000")
db.using_connection { |connection| Radbas::Jobs::Schema.create(connection) }

connector = Radbas::Jobs::DatabaseConnector.new(db)
queue = Radbas::Jobs::Queue.new

# A job type: its JSON is the payload.
struct SendMail
  include Radbas::Jobs::Payload

  getter to : String

  def initialize(@to : String)
  end
end

# Run the jobs of each type with a handler; return to succeed, raise to fail.
runner = Radbas::Jobs::Runner.new(connector, queue, workers: 2)
runner.handle(SendMail) do |mail, job|
  send_mail(mail.to)
end
runner.start

# Enqueue a job, in a transaction of yours.
connector.transaction do |connection|
  connection.exec "INSERT INTO orders (id) VALUES (?)", 42
  queue.enqueue(connection, SendMail.new("john@example.com"))
end
runner.notify # look now instead of at the next poll

# Enqueue a job at 17 minutes past every hour. Storing it at every start moves nothing.
connector.transaction do |connection|
  queue.schedule(connection, "cleanup", Radbas::Jobs::Interval.new(1.hour, 17.minutes), Cleanup.new)
end
scheduler = Radbas::Jobs::Scheduler.new(connector, queue)
scheduler.start

# On shutdown, stop enqueueing, then wait up to 25 seconds for running jobs.
scheduler.stop
runner.stop
```

There are four parts, each with one job:

- A **`Payload`** type defines a job: its data and its settings.
- **`Queue`** is what your application calls: enqueue, schedule, inspect and manage jobs.
- **`Runner`** runs jobs.
- **`Scheduler`** handles time: it enqueues the jobs of schedules and deletes old jobs.

## Job types

A type that includes `Radbas::Jobs::Payload` is a job type, and is `JSON::Serializable`. It is the one place for a job's settings, each a method you may override:

| Method | Default | |
| --- | --- | --- |
| `self.job_kind` | the type's name | The kind stored with each job. Keep it stable when you rename the type. |
| `self.job_backoff` | `Backoff.new` | The delay before a failed job runs again: 10 seconds, doubling up to an hour, ±20%. |
| `job_priority` | `0` | Jobs run by priority, highest first, then by `run_at`. |
| `job_max_attempts` | `5` | After this many failed attempts, the job is `dead`. |
| `job_key` | `nil` | At most one active job per key, see Keys. |

The instance methods may depend on the payload:

```crystal
# One pending sync per user; syncs of paying users first.
struct SyncUser
  include Radbas::Jobs::Payload

  def self.job_kind : String
    "sync_user"
  end

  getter user_id : Int64
  getter? paying : Bool

  def initialize(@user_id : Int64, @paying : Bool = false)
  end

  def job_priority : Int32
    paying? ? 10 : 0
  end

  def job_key : String?
    "sync_user:#{user_id}"
  end
end
```

## The queue

`Queue` is stateless SQL on a `DB::Connection` you hand in, and it never starts a transaction itself:

- `enqueue(connection, payload, run_at = now)` adds the job and returns its id, or `nil` if its key is taken.
- `schedule`, `unschedule`, `schedules` and `find_schedule` manage the stored schedules, see The scheduler.
- `find`, `list`, `counts`, `retry` and `cancel` inspect and manage jobs, see below.

Its tables are `jobs` and `jobs_schedules`. `Schema.create` skips the tables and indexes that exist, so it can run on every start. For others, pass the name to `Queue.new("…")` and `Schema.create(connection, "…")`: the schedules table is the name with `_schedules`. `Queue.new(clock: …)` sets the clock of every write, e.g. a fixed one in specs.

A job is `scheduled` until its `run_at` has come, then `queued`, then `running` while a worker holds its lease, and ends `succeeded`, `dead` or `cancelled`. An attempt that failed with attempts left makes it `scheduled` again, after the backoff of its type, with the error kept in `last_error`.

### Keys

With a `job_key`, a job is not added while another job with the same key is active, i.e. `scheduled`, `queued` or `running`: `enqueue` returns `nil`. Once that job ended, the key is free. That gives one pending job per key, e.g. `"sync_user:42"`. For at most one job per time window, put the window in the key, e.g. `"digest:user:42:#{Time.utc.to_unix // 3600}"` for one an hour.

### Inspecting and managing jobs

- `find(connection, id)` returns a `JobInfo`, and `list(connection, status:, kind:, limit:, before_id:)` the newest jobs, page by page.
- `counts(connection)` tells how many jobs there are of each kind and status.
- `retry(connection, id)` runs a scheduled, dead or cancelled job now, with at least one attempt left. It returns `false` if an active job has its key.
- `cancel(connection, id)` cancels a job that didn't end. A running job's run is cancelled within a third of its lease, when its worker next extends the lease, from any process.

## The runner

`Runner` claims jobs with one dispatcher fiber and runs them with *workers* fibers, in the execution context that creates the runner. Fibers suit I/O-bound jobs; a CPU-heavy handler holds its thread until it yields, and blocks the other fibers there. For parallelism, pass `context: Fiber::ExecutionContext::Parallel.new("jobs", 4)`.

> [!WARNING]
> crystal-db's statements on a `DB::Database` itself (`db.exec`, `db.query`, `db.scalar`) aren't safe across threads: with crystal-db 0.15 they crashed under a `Parallel` context. With one, the whole process, handlers *and* the rest of your application, must use explicit connections: `db.using_connection`, or `connector.transaction` and `connector.read`. The runner and the scheduler only use those.

A handler gets the payload and the `Job`: its `id`, `kind`, `attempt`, `max_attempts`, `last_attempt?`, and the control of the run. How a run ends:

- The handler returns: the job `succeeded`.
- It raises `Radbas::Jobs::Discard`: the job is `dead` at once, without the attempts it has left; retrying won't help.
- It raises `Radbas::Jobs::Snooze.new(5.minutes)`: the job runs again then, without using up an attempt.
- It raises while the run is cancelled: the job runs again, without using up an attempt.
- It raises anything else: the job runs again after the backoff of its type, or is `dead` after its last attempt.

A payload that doesn't parse as the type ends the job `dead` at once.

- Jobs are claimed only for kinds with a handler, one per kind. Other kinds wait for a runner that handles them.
- While idle, the runner reads when the next job is due and sleeps until then, at most `poll` (default 1 second): one read per poll, no writes. `notify` wakes it, after the transaction that enqueued a job committed.
- Every running job holds a lease (default 60 seconds), extended every third of it. If a worker crashes, its lease expires and the job runs again, or ends `dead` if that was its last attempt.
- Every claim of a job has its own number, which fences the run: a worker that lost its lease, or whose job was cancelled, can't extend it or record the job's end, and the run is cancelled. A long handler checks `job.cancelled?`, or calls `job.check!`, which raises.
- `stop` stops claiming, cancels the running jobs and waits for them, at most 25 seconds or `stop(timeout: …)`. Jobs still running then run again once their lease expires.
- A handler's logs carry the job's `job_id`, `job_kind` and `attempt` in their context.

To limit how many jobs of a kind run at once, run it in a runner of its own. Runners, and the scheduler, can share a context:

```crystal
context = Fiber::ExecutionContext::Parallel.new("jobs", 4)
reports = Radbas::Jobs::Runner.new(connector, queue, workers: 1, context: context)
reports.handle(Report) { |report| render(report) }
others = Radbas::Jobs::Runner.new(connector, queue, workers: 8, context: context)
others.handle(SendMail) { |mail| send_mail(mail.to) }
```

### Completing in your transaction

A handler whose work is writes to the same database can record the job's end in the same transaction with `job.complete(connection)`: both commit together, so the job's effect happens once. If the lease was lost, `complete` raises `Cancelled` and the transaction rolls back.

```crystal
runner.handle(Archive) do |archive, job|
  connector.transaction do |connection|
    connection.exec "UPDATE documents SET archived = 1 WHERE id = ?", archive.document_id
    job.complete(connection)
  end
end
```

### Around every job

`Runner#around` wraps every run of every kind in a block, which runs the handler with `call.call`, for what concerns all jobs: timing, tracing, error reporting. The first block wraps the others. A block sees what the handler raises, and what it raises itself counts like that:

```crystal
runner.around do |job, call|
  begin
    call.call
  rescue exception : Radbas::Jobs::Snooze | Radbas::Jobs::Cancelled
    raise exception
  rescue exception
    report_error(exception, job.id, final: job.last_attempt? || exception.is_a?(Radbas::Jobs::Discard))
    raise exception
  end
end

# Rate limits and other gates: try again later instead of running the handler.
runner.around do |job, call|
  raise Radbas::Jobs::Snooze.new(1.second) unless rate_limiter.allow?(job.kind)
  call.call
end
```

## The scheduler

`Scheduler` enqueues the jobs of stored schedules and deletes old jobs. Run one, in at least one process; several are safe.

### Schedules

A schedule is a row of `jobs_schedules`: a payload with a `Schedule` and the next time it is due. Since schedules are data, any process can add, change and delete them while the scheduler runs, in the same transaction as the write they belong to:

- `schedule(connection, name, schedule, payload, catch_up = false)` adds the schedule *name*, or replaces it. If the `Schedule` stays the same, so does the next time: storing your schedules at every start moves nothing. A new or changed one is next due at its first time from now.
- `unschedule(connection, name)` deletes it. `schedules(connection)` and `find_schedule(connection, name)` return `ScheduleInfo`s, for an admin page.

A schedule's jobs take the settings of its payload's type, the key included: while the job of an earlier time is still active, a time is skipped, so runs don't overlap. To run a schedule's job now, enqueue its payload.

There are two kinds of `Schedule`:

- `Interval.new(every, offset)` runs every *every*, aligned to the Unix epoch in UTC and shifted by *offset*, so all processes and restarts agree on its times: `Interval.new(1.hour, 17.minutes)` at 17 minutes past every hour.
- `Calendar.new(at:, days:, weekdays:, months:, location:)` runs at the times of day *at*, as the clock in *location* (default UTC) shows them, on the days that are in *days* (of the month), *weekdays* and *months*. Each one that is given narrows the days; one left out allows any.

```crystal
berlin = Time::Location.load("Europe/Berlin")
workdays = Time::DayOfWeek.values.first(5)
Radbas::Jobs::Calendar.new(at: [9.hours, 17.hours + 30.minutes])               # daily at 09:00 and 17:30 UTC
Radbas::Jobs::Calendar.new(at: [9.hours], weekdays: workdays, location: berlin) # at 09:00 in Berlin on workdays
Radbas::Jobs::Calendar.new(at: (8.hours..18.hours).step(15.minutes))            # every 15 minutes from 08:00 to 18:00
Radbas::Jobs::Calendar.new(at: [3.hours], days: [1], months: [1, 4, 7, 10])     # quarterly
```

Where daylight saving time skips an hour, a `Calendar`'s times in it don't come that day; where it repeats one, they come twice, an hour apart, as two jobs. Pick times outside of the switch, or UTC, if that matters. A location other than UTC needs the time zone database on every host that runs a `Scheduler`.

A schedule is stored as JSONB, e.g. `{"every":3600,"offset":1020,"type":"interval"}` or `{"at":[32400],"weekdays":["monday","friday"],"location":"Europe/Berlin","type":"calendar"}` (times in seconds), which `Schedule.from_json` reads back, so every process reads every schedule the same way. For cron or a notation of your own, convert it to an `Interval` or a `Calendar` before you call `schedule`, which refuses a `Schedule` of another type.

The scheduler reads when the next schedule is due and sleeps until then, at most `poll` (default 1 second), so it sees new schedules soon. When one is due, it moves the schedule's next time on and enqueues the job, in one transaction of at most 100 schedules. The move only succeeds from the time it read, so two processes never enqueue the same time twice, and since the next time is stored, a restart doesn't either.

A time missed by more than `grace` (default 1 minute), e.g. while no process ran, is skipped. With `catch_up: true` the schedule enqueues the first missed time instead, once. Either way it goes on with the first time from now.

A schedule the scheduler can't enqueue, e.g. one a newer version stored, one in a time zone it doesn't have, or one whose insert fails, is logged and left as it is, without holding up the others; it tries again after `retry` (default 10 seconds).

### Retention

Every `prune_every` (default 5 minutes), the scheduler deletes the jobs that finished longer ago than `retention` keeps them, in short batches:

```crystal
Radbas::Jobs::Scheduler.new(connector, queue, retention: Radbas::Jobs::Retention.new(succeeded: 1.hour, dead: 30.days))
```

`Retention.new` keeps `succeeded` and `cancelled` jobs for a day and `dead` ones for 7 days; `nil` for a status keeps those jobs, and `retention: nil` keeps all.

## Connecting to your storage

Runner and scheduler call the queue through a `Connector`, with each call in a transaction of its own: `transaction` for writes and `read` for reads. `DatabaseConnector` starts write transactions with `BEGIN IMMEDIATE`, since in WAL mode a deferred transaction that reads and then writes fails with `SQLITE_BUSY`, and it serializes the process's writes with a fiber-aware lock. If your application has its own storage layer and write lock, implement `Connector` on it, so the jobs' writes take the same lock.

## Testing

In specs, open `sqlite3::memory:?max_pool_size=1` (each connection to `:memory:` gets a database of its own) and create the schema in it. Assert what your code enqueued with `queue.list`, then run it with `runner.drain`: it runs the due jobs one after another in the calling fiber, through the same handlers and `around` blocks, and returns how many ran. `scheduler.drain` enqueues the due schedules' jobs and prunes the same way. A queue with a fixed clock, `Queue.new(clock: -> { time })`, makes times predictable.

Both drains also suit a process that only works off what is due and exits, e.g. from cron. `runner.drain(limit: 100)` runs at most *limit* jobs, so a job that snoozes without delay can't keep it busy. Neither can be called on a started runner or scheduler.

## At least once

A job runs at least once, not exactly once: a worker can crash after the work and before recording it, or lose its lease while it runs. Make handlers idempotent, so running one twice has the effect of running it once; the job's id, a key, or `job.complete` in your transaction help with that.

## Development

The specs need the SQLite library, 3.45 or later (e.g. `libsqlite3-dev` on Debian and Ubuntu).

```sh
shards install
mkdir -p bin && crystal build -o bin/ameba lib/ameba/bin/ameba.cr

crystal spec
crystal tool format --check
bin/ameba
crystal docs
```

## Contributing

1. Fork it (<https://github.com/radbas/jobs.cr/fork>)
2. Create your feature branch (`git checkout -b my-new-feature`)
3. Commit your changes (`git commit -am 'Add some feature'`)
4. Push to the branch (`git push origin my-new-feature`)
5. Create a new Pull Request

## Contributors

- [Johannes Rabausch](https://github.com/jrabausch) - creator and maintainer
