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
       version: ~> 0.1
   ```

2. Run `shards install`

## Usage

```crystal
require "radbas-jobs"

db = DB.open("sqlite3:./data.db?journal_mode=wal&busy_timeout=5000")
db.using_connection { |connection| Radbas::Jobs::Schema.create(connection) }

connector = Radbas::Jobs::DatabaseConnector.new(db)
queue = Radbas::Jobs::Queue.new

# A job type is its own payload.
struct SendMail
  include JSON::Serializable
  include Radbas::Jobs::Payload

  getter to : String

  def initialize(@to : String)
  end
end

# Run the jobs of each type with a handler; return to succeed, raise to fail.
runner = Radbas::Jobs::Runner.new(connector, queue, workers: 2)
runner.handle(SendMail) do |mail, job, context|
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
  queue.schedule(connection, "cleanup", Radbas::Jobs::Interval.new(1.hour, 17.minutes), "cleanup")
end
scheduler = Radbas::Jobs::Scheduler.new(connector, queue)
scheduler.start

# On shutdown, stop enqueueing, then wait up to 25 seconds for running jobs.
scheduler.stop
runner.stop
```

### The queue

`Queue` is stateless SQL on a `DB::Connection` you hand in, and it never starts a transaction itself:

- `enqueue(connection, payload, run_at:, priority:, max_attempts:, key:, unique:)` adds a typed job and returns its id. `enqueue(connection, kind, payload, …)` does the same for a kind and a `JSON::Any`.
- `claim`, `extend`, `succeed`, `fail`, `discard` and `snooze` are what the runner uses. `next_due` tells when the next job is due, with a read only.
- `prune(connection, finished_before, limit:)` deletes the jobs that succeeded, are dead or cancelled. Call it now and then, e.g. from a scheduled job. With `limit`, it deletes at most that many, so a large backlog goes in batches that each hold the write lock briefly:

  ```crystal
  loop do
    pruned = 0_i64
    connector.transaction { |connection| pruned = queue.prune(connection, 30.days.ago, limit: 1000) }
    break if pruned < 1000
  end
  ```
- `schedule`, `unschedule` and the other schedule methods manage the stored schedules, see The scheduler.

Its tables are `jobs` and `jobs_schedules`. For others, pass the name to `Queue.new(table: "…")` and `Schema.create(connection, "…")`: the schedules table is the name with `_schedules`.

A job is `queued`, `running` while a worker holds its lease, and ends `succeeded` or `dead`. In between it is `failed` when an attempt failed and a retry is scheduled: after 10 seconds, doubling up to an hour, ±20% (see `Backoff`). After `max_attempts` (default 5) it is `dead`, with the last error kept. A job cancelled before it ran is `cancelled`.

### Typed jobs

A type that includes `JSON::Serializable` and `Radbas::Jobs::Payload` is a job of its own kind: `enqueue` stores it as the payload, and `runner.handle(Type) { |payload, job, context| … }` gets it back as that type. A payload that doesn't parse as the type ends the job `dead` at once.

Its kind is the type's name. Define `self.job_kind` to keep the kind stable when you rename the type, and `self.job_priority` or `self.job_max_attempts` to change the defaults for it. Define `job_key` to give its jobs a key by default, and `self.job_unique` for how long it holds (see Keys):

```crystal
# One pending sync per user.
struct SyncUser
  include JSON::Serializable
  include Radbas::Jobs::Payload

  getter user_id : Int64

  def initialize(@user_id : Int64)
  end

  def job_key : String?
    "sync:user:#{user_id}"
  end
end
```

A `key:` given to `enqueue` replaces it, `key: nil` included. The scheduler keys its jobs by time instead. `Runner#handle("kind") { |job, context| … }` with `job.payload` as `JSON::Any` works as well.

### Keys

With a `key`, a second job with the same key is not added: `enqueue` returns `nil`. How long the key holds is up to `unique`:

- `Unique::WhileActive` (the default): while the first job is queued, failed or running. Once it ended, the key is free: one pending job per key, e.g. `"sync:user:42"`.
- `Unique::UntilPruned`: until the first job is pruned, also after it ended: a job that runs once, ever. Scheduler keys work this way.

For at most one job per time window, put the window in the key, e.g. `"digest:user:42:#{now.to_unix // 3600}"` for one an hour.

### Inspecting and managing jobs

- `find(connection, id)` returns a `JobInfo`, and `list(connection, status:, kind:, limit:, before_id:)` the newest jobs, page by page.
- `counts(connection)` tells how many jobs there are of each kind and status.
- `retry(connection, id)` runs a dead, failed or cancelled job again now, with at least one attempt left. It returns `false` if the job's `WhileActive` key is taken.
- `cancel(connection, id)` cancels a queued or failed job. A running job can't be cancelled: its handler decides.

### The runner

`Runner` claims jobs with one dispatcher fiber and runs them with *workers* fibers, in the execution context that creates the runner. Fibers suit I/O-bound jobs; a CPU-heavy handler holds its thread until it yields, and blocks the other fibers there. For parallelism, pass `context: Fiber::ExecutionContext::Parallel.new("jobs", 4)`.

> [!WARNING]
> crystal-db's statements on a `DB::Database` itself (`db.exec`, `db.query`, `db.scalar`) aren't safe across threads: with crystal-db 0.15 they crashed under a `Parallel` context. With one, the whole process, handlers *and* the rest of your application, must use explicit connections: `db.using_connection`, or `connector.transaction` and `connector.read`. The runner and the scheduler only use those.

- Jobs are claimed only for kinds with a handler. Other kinds wait for a runner that handles them.
- While idle, the runner reads when the next job is due and sleeps until then, at most `poll` (default 1 second): one read per poll, no writes.
- Every running job holds a lease (default 60 seconds), extended every third of it. If a worker crashes, its lease expires and the job runs again, or ends `dead` if that was its last attempt.
- Every claim of a job has its own number, which fences the run: a worker that lost its lease can't extend it or record the job's end, and its `RunContext` is cancelled. A long handler checks `context.cancelled?`, or calls `context.check!`, which raises.
- A worker that can't extend its lease, e.g. while the database is unavailable, cancels the run once the lease expired.
- `stop` stops claiming, cancels the running jobs' contexts and waits for them, at most 25 seconds or `stop(timeout: …)`. A run that ends with `Cancelled` doesn't use up an attempt. Jobs still running then run again once their lease expires.
- `handle(kind, handler, backoff)` sets the backoff for that kind, instead of the queue's.
- A handler's logs carry the job's `job_id`, `job_kind` and `attempt` in their context.

To limit how many jobs of a kind run at once, run it in a runner of its own. Runners, and the scheduler, can share a context:

```crystal
context = Fiber::ExecutionContext::Parallel.new("jobs", 4)
reports = Radbas::Jobs::Runner.new(connector, queue, workers: 1, context: context)
reports.handle(Report) { |report| render(report) }
others = Radbas::Jobs::Runner.new(connector, queue, workers: 8, context: context)
others.handle(SendMail) { |mail| send_mail(mail.to) }
```

### Around every job

`Runner#around` wraps every run of every kind in a block, which runs the handler with `call.call`, for what concerns all jobs: timing, tracing, error reporting. The first block wraps the others. A block sees what the handler raises, and what it raises itself counts like that:

```crystal
runner.around do |job, context, call|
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
runner.around do |job, context, call|
  raise Radbas::Jobs::Snooze.new(1.second) unless rate_limiter.allow?(job.kind)
  call.call
end
```

### Giving up and trying later

A handler that raises `Radbas::Jobs::Discard` ends the job `dead` at once, without the attempts it has left: retrying won't help. One that raises `Radbas::Jobs::Snooze.new(5.minutes)` puts it back to run then, without using up an attempt.

### The scheduler

A schedule is a row of `jobs_schedules`: a job template with a `Schedule` and the next time it is due. `Scheduler` enqueues its job at each time, and a `Runner` runs it. Since schedules are data, any process can add, change and delete them while the scheduler runs, in the same transaction as the write they belong to:

- `schedule(connection, name, schedule, kind, payload = {}, priority:, max_attempts:, catch_up:)` adds the schedule *name*, or replaces it; `schedule(connection, name, schedule, payload, …)` does the same for a typed job. If the `Schedule` stays the same, so does the next time: storing your schedules at every start moves nothing. A new or changed one is next due at its first time from now.
- `unschedule(connection, name)` deletes it. `schedules(connection)` and `find_schedule(connection, name)` return `ScheduleInfo`s, for an admin page.
- `tick(connection, name, at)` enqueues the schedule's job for a time of your choice and leaves its next time as it is.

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

A schedule is stored as JSONB, e.g. `{"every":3600,"offset":1020,"type":"interval"}` or `{"at":[32400],"weekdays":["monday","friday"],"location":"Europe/Berlin","type":"calendar"}` (times in seconds), which `Schedule.from_json` reads back, so every process reads every schedule the same way. `ScheduleInfo#raw_schedule` is that JSON and `ScheduleInfo#schedule` reads it. For cron or a notation of your own, convert it to an `Interval` or a `Calendar` before you call `schedule`, which refuses a `Schedule` of another type. A scheduler that can't read a stored schedule, e.g. one a newer version stored, or one in a time zone it doesn't have, logs it and leaves the schedule as it is, so one that can read it enqueues it on time; it tries again after `retry` (default 10 seconds).

The scheduler reads when the next schedule is due and sleeps until then, at most `poll` (default 1 second), so it sees new schedules soon. When one is due, it moves the schedule's next time on and enqueues the job, in one transaction of at most 100 schedules, with the key `schedule:<name>:<Unix time>`. The move only succeeds from the time it read, so two processes never enqueue the same time twice, and since the next time is stored, a restart doesn't either, also after the job was pruned.

A time missed by more than `grace` (default 1 minute), e.g. while no process ran, is skipped. With `catch_up: true` the schedule enqueues the first missed time instead, once. Either way it goes on with the first time from now.

### Connecting to your storage

Runner and scheduler call the queue through a `Connector`, with each call in a transaction of its own: `transaction` for writes and `read` for reads. `DatabaseConnector` starts write transactions with `BEGIN IMMEDIATE`, since in WAL mode a deferred transaction that reads and then writes fails with `SQLITE_BUSY`, and it serializes the process's writes with a fiber-aware lock. If your application has its own storage layer and write lock, implement `Connector` on it, so the jobs' writes take the same lock.

### Testing

In specs, open `sqlite3::memory:?max_pool_size=1` (each connection to `:memory:` gets a database of its own) and create the schema in it. Assert what your code enqueued with `queue.list`, then run it with `runner.drain`: it runs the due jobs one after another in the calling fiber, through the same handlers and `around` blocks, and returns how many ran.

`drain(limit: 100)` also suits a process that only works off what is due and exits, e.g. from cron. It runs at most *limit* jobs, so a job that snoozes without delay can't keep it busy, and can't be called on a started runner.

### At least once

A job runs at least once, not exactly once: a worker can crash after the work and before recording it, or lose its lease while it runs. Make handlers idempotent, so running one twice has the effect of running it once; the job's id and a key of your own help with that.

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
