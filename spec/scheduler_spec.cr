require "./spec_helper"

private MINUTELY = Jobs::Interval.new(1.minute)
private BERLIN   = Time::Location.load("Europe/Berlin")

private def scheduler(
  db,
  clock : Clock,
  retention : Jobs::Retention? = nil,
  connector : Jobs::Connector? = nil,
  log = Jobs::Log,
) : Jobs::Scheduler
  Jobs::Scheduler.new(
    connector || Jobs::DatabaseConnector.new(db),
    Jobs::Queue.new(clock: clock.to_proc),
    poll: 10.milliseconds,
    retention: retention,
    log: log,
  )
end

# Stores *name* every minute with the job of *payload*, first due at the minute after *now*.
private def schedule(db, name, payload = Mail.new, now = NOW, catch_up = false, schedule : Jobs::Schedule = MINUTELY) : Nil
  db.write do |transaction|
    Jobs::Queue.new(clock: -> { now }).schedule(transaction.connection, name, schedule, payload, catch_up)
  end
end

private def find(db, name) : Jobs::ScheduleInfo
  db.read { |transaction| Jobs::Queue.new.find_schedule(transaction.connection, name) } || raise "no schedule #{name}"
end

private def next_at(db, name) : Time
  find(db, name).next_at
end

# The enqueued jobs, as the `n` of their payload and their `run_at`.
private def enqueued(db) : Array({Int64, Time})
  db.read(&.query_all("SELECT payload ->> 'n', run_at FROM jobs ORDER BY id", as: {Int64, String}))
    .map { |value, run_at| {value, Jobs.parse_time(run_at)} }
end

# A schedule of a type of its own, which `Schedule.from_json` can't read back.
private struct Stepping < Jobs::Schedule
  @[JSON::Field(converter: Radbas::Jobs::SecondsConverter)]
  getter step : Time::Span

  def initialize(@step : Time::Span)
  end

  def next(after time : Time) : Time
    time + @step
  end
end

# Counts the write transactions.
private class CountingConnector
  include Jobs::Connector

  getter transactions = Atomic(Int32).new(0)

  def initialize(@inner : Jobs::DatabaseConnector)
  end

  def transaction(& : Radbas::SQLite::Connection ->) : Nil
    @transactions.add(1)
    @inner.transaction { |connection| yield connection }
  end

  def read(& : Radbas::SQLite::Connection ->) : Nil
    @inner.read { |connection| yield connection }
  end
end

# Runs the block while *scheduler* is started.
private def running(scheduler, &)
  scheduler.start
  yield
ensure
  scheduler.stop
end

# A finished job of *status* that finished at *finished_at*.
private def finished(db, status, finished_at : Time) : Int64
  id = db.write { |transaction| Jobs::Queue.new.enqueue(transaction.connection, Mail.new) } || raise "not added"
  db.write(&.exec("UPDATE jobs SET status = ?, finished_at = ? WHERE id = ?", status, Jobs.format_time(finished_at), id))
  id
end

private def ids(db) : Array(Int64)
  db.read(&.query_all("SELECT id FROM jobs ORDER BY id", as: Int64))
end

describe Jobs::Scheduler do
  it "enqueues each time, also of a schedule added after the start" do
    with_db do |db|
      clock = Clock.new
      first = NOW + 1.minute
      running(scheduler(db, clock)) do
        schedule(db, "tick", Mail.new(1))
        next_at(db, "tick").should eq first
        clock.now = first
        eventually { enqueued(db) == [{1, first}] }
        clock.now = first + 1.minute
        eventually { enqueued(db).size == 2 }
      end
      enqueued(db).should eq [{1, first}, {1, first + 1.minute}]
      find(db, "tick").last_at.should eq first + 1.minute
    end
  end

  it "enqueues a time that is late within the grace" do
    with_db do |db|
      at = NOW + 1.minute
      schedule(db, "late")
      clock = Clock.new(at + 59.seconds)
      running(scheduler(db, clock)) do
        eventually { next_at(db, "late") == at + 1.minute }
      end
      enqueued(db).map(&.[1]).should eq [at]
    end
  end

  it "skips a missed time, or catches up on the first one, and goes on from now" do
    with_db do |db|
      schedule(db, "skip", Mail.new(1), catch_up: false)
      schedule(db, "catch_up", Mail.new(2), catch_up: true)
      clock = Clock.new(NOW + 1.hour + 30.seconds)
      running(scheduler(db, clock)) do
        eventually { next_at(db, "skip") > clock.now && next_at(db, "catch_up") > clock.now }
      end
      enqueued(db).should eq [{2, NOW + 1.minute}]
      next_at(db, "skip").should eq NOW + 1.hour + 1.minute
      next_at(db, "catch_up").should eq NOW + 1.hour + 1.minute
    end
  end

  it "enqueues a time once with two schedulers on one database" do
    with_db do |db|
      at = NOW + 1.minute
      schedule(db, "once")
      clock = Clock.new(at)
      running(scheduler(db, clock)) do
        running(scheduler(db, clock)) do
          eventually { next_at(db, "once") > at }
          sleep 50.milliseconds
        end
      end
      enqueued(db).map(&.[1]).should eq [at]
    end
  end

  it "doesn't enqueue a time again after its job was pruned" do
    with_db do |db|
      at = NOW + 1.minute
      schedule(db, "pruned")
      clock = Clock.new(at)
      running(scheduler(db, clock)) { eventually { enqueued(db).size == 1 } }
      db.write(&.exec("UPDATE jobs SET status = 'succeeded', finished_at = ?", Jobs.format_time(at)))
      clock.now = at + 30.seconds
      scheduler(db, clock, Jobs::Retention.new(succeeded: Time::Span.zero)).drain.should eq 0
      enqueued(db).should be_empty

      clock.now = at + 1.minute
      scheduler(db, clock).drain.should eq 1
      enqueued(db).map(&.[1]).should eq [at + 1.minute]
    end
  end

  it "skips a time while the job of an earlier one is active, with the schedule's key" do
    with_db do |db|
      at = NOW + 1.minute
      schedule(db, "keyed", Mail.new(key: "keyed"))
      clock = Clock.new(at)
      scheduler(db, clock).drain.should eq 1
      clock.now = at + 1.minute
      scheduler(db, clock).drain.should eq 0
      next_at(db, "keyed").should eq at + 2.minutes
      db.write(&.exec("UPDATE jobs SET status = 'succeeded', finished_at = ?", Jobs.format_time(clock.now)))
      clock.now = at + 2.minutes
      scheduler(db, clock).drain.should eq 1
      enqueued(db).map(&.[1]).should eq [at, at + 2.minutes]
    end
  end

  it "logs a schedule it can't read, leaves it as it is and tries it again later" do
    with_db do |db|
      at = NOW + 1.minute
      schedule(db, "unknown")
      db.write(&.exec(%(UPDATE jobs_schedules SET schedule = jsonb('{"type":"cron","spec":"* * * * *"}'))))
      clock = Clock.new(at)
      backend = Log::MemoryBackend.new
      scheduler = scheduler(db, clock, log: Log.new("radbas.jobs", backend, :info))
      running(scheduler) do
        eventually { backend.entries.size == 1 }
        sleep 50.milliseconds
        backend.entries.size.should eq 1
        clock.now = at + 10.seconds
        eventually { backend.entries.size == 2 }
        sleep 50.milliseconds
      end
      backend.entries.map(&.message).should eq [%(could not enqueue the schedule unknown: {"type":"cron","spec":"* * * * *"})] * 2
      backend.entries.map(&.severity).should eq [Log::Severity::Error] * 2
      next_at(db, "unknown").should eq at
      find(db, "unknown").last_at.should be_nil
      enqueued(db).should be_empty
    end
  end

  it "enqueues the other schedules of a batch when one fails" do
    with_db do |db|
      db.write(&.exec(<<-SQL))
        CREATE TRIGGER refuse BEFORE INSERT ON jobs WHEN NEW.payload ->> 'n' = 13
        BEGIN SELECT RAISE(ABORT, 'refused'); END
        SQL
      at = NOW + 1.minute
      schedule(db, "a", Mail.new(1))
      schedule(db, "b", Mail.new(13))
      schedule(db, "c", Mail.new(3))
      scheduler(db, Clock.new(at)).drain.should eq 2
      enqueued(db).should eq [{1, at}, {3, at}]
      {next_at(db, "a"), next_at(db, "b"), next_at(db, "c")}.should eq({at + 1.minute, at, at + 1.minute})
    end
  end

  it "refuses a schedule that isn't one of its own" do
    with_db do |db|
      expect_raises(ArgumentError) { schedule(db, "own", schedule: Stepping.new(1.second)) }
      db.read(&.scalar("SELECT count(*) FROM jobs_schedules")).should eq 0
    end
  end

  it "enqueues a calendar at the times its location's clock shows" do
    with_db do |db|
      schedule(db, "daily", schedule: Jobs::Calendar.new(at: [9.hours], location: BERLIN))
      at = Time.utc(2026, 12, 2, 8)
      next_at(db, "daily").should eq at
      clock = Clock.new(at)
      running(scheduler(db, clock)) { eventually { enqueued(db).size == 1 } }
      enqueued(db).map(&.[1]).should eq [at]
      next_at(db, "daily").should eq at + 1.day
    end
  end

  it "enqueues many due schedules in batches" do
    with_db do |db|
      at = NOW + 1.minute
      250.times { |index| schedule(db, "s#{index}") }
      clock = Clock.new(at)
      connector = CountingConnector.new(Jobs::DatabaseConnector.new(db))
      running(scheduler(db, clock, connector: connector)) { eventually { enqueued(db).size == 250 } }
      connector.transactions.get.should eq 3
      db.read(&.scalar("SELECT count(*) FROM jobs_schedules WHERE next_at = ?", Jobs.format_time(at + 1.minute))).should eq 250
    end
  end

  it "drains the due schedules, and not while started" do
    with_db do |db|
      schedule(db, "a", Mail.new(1))
      schedule(db, "b", Mail.new(2), schedule: Jobs::Interval.new(1.hour))
      clock = Clock.new(NOW + 1.minute)
      scheduler = scheduler(db, clock)
      scheduler.drain.should eq 1
      scheduler.drain.should eq 0
      # a's time is missed by more than the grace, b's is on time
      clock.now = NOW + 30.minutes
      scheduler.drain.should eq 1
      enqueued(db).should eq [{1, NOW + 1.minute}, {2, NOW + 30.minutes}]
      next_at(db, "a").should eq NOW + 31.minutes
      running(scheduler) do
        expect_raises(ArgumentError) { scheduler.drain }
      end
    end
  end

  it "stops while it sleeps" do
    with_db do |db|
      scheduler = Jobs::Scheduler.new(Jobs::DatabaseConnector.new(db), Jobs::Queue.new)
      scheduler.start
      expect_raises(ArgumentError) { scheduler.start }
      scheduler.stop
      scheduler.stop
      enqueued(db).should be_empty
    end
  end
end

describe "Jobs::Scheduler retention" do
  it "deletes the finished jobs older than their status's age, by default" do
    with_db do |db|
      old = NOW - 8.days
      succeeded = finished(db, "succeeded", NOW - 2.hours)
      recent = finished(db, "succeeded", NOW - 1.minute)
      cancelled = finished(db, "cancelled", NOW - 2.days)
      dead = finished(db, "dead", NOW - 2.days)
      older = finished(db, "dead", old)
      active = [old, NOW + 1.day].map do |run_at|
        db.write { |transaction| Jobs::Queue.new.enqueue(transaction.connection, Mail.new, run_at) } || fail "not added"
      end

      Jobs::Scheduler.new(Jobs::DatabaseConnector.new(db), Jobs::Queue.new(clock: -> { NOW })).drain
      ids(db).should eq [succeeded, recent, dead] + active
      ids(db).should_not contain cancelled
      ids(db).should_not contain older

      scheduler(db, Clock.new, Jobs::Retention.new(succeeded: 1.hour, dead: nil)).drain
      ids(db).should eq [recent, dead] + active
    end
  end

  it "keeps every job without a retention" do
    with_db do |db|
      id = finished(db, "succeeded", NOW - 1.day * 365)
      scheduler(db, Clock.new, nil).drain
      ids(db).should eq [id]
    end
  end

  it "prunes in batches while it runs" do
    with_db do |db|
      db.write do |transaction|
        queue = Jobs::Queue.new
        2500.times { queue.enqueue(transaction.connection, Mail.new) }
      end
      db.write(&.exec("UPDATE jobs SET status = 'succeeded', finished_at = ?", Jobs.format_time(NOW - 2.days)))
      connector = CountingConnector.new(Jobs::DatabaseConnector.new(db))
      running(scheduler(db, Clock.new, Jobs::Retention.new, connector)) do
        eventually { ids(db).empty? }
      end
      # three batches of each status
      connector.transactions.get.should eq 9
    end
  end
end
