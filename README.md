# jobs.cr

[![CI](https://github.com/radbas/jobs.cr/actions/workflows/ci.yml/badge.svg)](https://github.com/radbas/jobs.cr/actions/workflows/ci.yml)

A durable job queue for Crystal in SQLite, with workers, retries and schedules. No Redis or other queue service: the jobs live in a table of your database, and a job is enqueued in your own transaction, together with the write that causes it.

It builds on [crystal-db](https://github.com/crystal-lang/crystal-db) and needs SQLite 3.45 or later, through [crystal-sqlite3](https://github.com/crystal-lang/crystal-sqlite3).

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
require "sqlite3"
require "radbas-jobs"

db = DB.open("sqlite3:./data.db?journal_mode=wal&busy_timeout=5000")
db.using_connection { |connection| Radbas::Jobs::Schema.create(connection) }

queue = Radbas::Jobs::Queue.new
connector = Radbas::Jobs::DatabaseConnector.new(db)

# Run the jobs of each kind with a handler; return to succeed, raise to fail.
runner = Radbas::Jobs::Runner.new(queue, connector, workers: 2)
runner.handle("mail") do |job, context|
  send_mail(job.payload["to"].as_s)
end
runner.start

# Enqueue a job, in a transaction of yours.
connector.transaction do |connection|
  connection.exec "INSERT INTO orders (id) VALUES (?)", 42
  queue.enqueue(connection, "mail", JSON.parse(%({"to": "ada@example.com"})), Time.utc)
end
runner.notify # look now instead of at the next poll

# Enqueue a job at 17 minutes past every hour.
scheduler = Radbas::Jobs::Scheduler.new(queue, connector)
scheduler.every("cleanup", Radbas::Jobs::Interval.new(1.hour, 17.minutes), "cleanup")
scheduler.start(runner.context)

# On shutdown, stop enqueueing, then wait up to 25 seconds for running jobs.
scheduler.stop
runner.stop
```

### The queue

`Queue` is stateless SQL on a `DB::Connection` you hand in, and it never starts a transaction itself:

- `enqueue(connection, kind, payload, now, run_at:, priority:, max_attempts:, key:)` adds a job and returns its id. With a `key`, a second job with the same key is not added (`nil`) until the first is pruned.
- `claim`, `extend`, `succeed` and `fail` are what the runner uses. `next_due` tells when the next job is due, with a read only.
- `prune(connection, finished_before)` deletes the jobs that succeeded or are dead. Call it now and then, e.g. from a scheduled job.

A job is `queued`, `running` while a worker holds its lease, and ends `succeeded` or `dead`. In between it is `failed` when an attempt failed and a retry is scheduled: after 10 seconds, doubling up to an hour, ±20% (see `Backoff`). After `max_attempts` (default 5) it is `dead`, with the last error kept.

`Schema.sql` is the DDL. If you manage your schema with migrations, copy it into one as it is. A later version that changes the table needs another migration.

### The runner

`Runner` claims jobs with one dispatcher fiber and runs them with *workers* fibers, in an execution context of its own (`Fiber::ExecutionContext::Parallel`).

- Jobs are claimed only for kinds with a handler. Other kinds wait for a runner that handles them.
- While idle, the runner reads when the next job is due and sleeps until then, at most `poll` (default 1 second): one read per poll, no writes.
- Every running job holds a lease (default 60 seconds), extended every third of it. If a worker crashes, its lease expires and the job runs again, or ends `dead` if that was its last attempt.
- The attempt number fences a run: a worker that lost its lease can't extend it or record the job's end, and its `RunContext` is cancelled. A long handler checks `context.cancelled?`, or calls `context.check!`, which raises.
- `stop` stops claiming, cancels the running jobs' contexts and waits for them, at most 25 seconds. Jobs still running then run again once their lease expires.

### The scheduler

`Scheduler#every(name, schedule, kind, payload)` enqueues a job at every time of a `Schedule`. `Interval.new(every, offset)` is aligned to the Unix epoch in UTC, so all processes and restarts agree on its times. Each job gets the key `schedule:<name>:<Unix time>`, so a time is never enqueued twice, even by two processes. Times missed while no scheduler ran are skipped. Your own `Schedule` only needs `next(after : Time) : Time`.

### Connecting to your storage

Runner and scheduler call the queue through a `Connector`, with each call in a transaction of its own: `transaction` for writes and `read` for reads. `DatabaseConnector` starts write transactions with `BEGIN IMMEDIATE`, since in WAL mode a deferred transaction that reads and then writes fails with `SQLITE_BUSY`, and it serializes the process's writes with a fiber-aware lock. If your application has its own storage layer and write lock, implement `Connector` on it, so the jobs' writes take the same lock.

### At least once

A job runs at least once, not exactly once: a worker can crash after the work and before recording it, or lose its lease while it runs. Make handlers idempotent, so running one twice has the effect of running it once; the job's id and a key of your own help with that.

## Development

```sh
shards install
mkdir -p bin && crystal build -o bin/ameba lib/ameba/bin/ameba.cr

crystal spec
crystal tool format --check
bin/ameba
```

## License

MIT
