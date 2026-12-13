require "./spec_helper"
require "log/spec"

private MINUTELY = Jobs::Interval.new(1.minute)

# A clock the spec moves by hand.
private class Clock
  property now : Time

  def initialize(@now : Time = NOW)
  end

  def to_proc : Proc(Time)
    -> { @now }
  end
end

private def scheduler(db, clock : Clock) : Jobs::Scheduler
  Jobs::Scheduler.new(Jobs::DatabaseConnector.new(db), Jobs::Queue.new, clock: clock.to_proc, poll: 10.milliseconds)
end

# Stores *name* every minute, first due at the minute after *now*.
private def schedule(db, name, now = NOW, catch_up = false) : Nil
  db.using_connection do |connection|
    Jobs::Queue.new.schedule(connection, name, MINUTELY, name, payload, now, catch_up: catch_up)
  end
end

private def find(db, name) : Jobs::ScheduleInfo
  db.using_connection { |connection| Jobs::Queue.new.find_schedule(connection, name) } || raise "no schedule #{name}"
end

private def next_at(db, name) : Time
  find(db, name).next_at
end

private def keys(db) : Array(String)
  db.query_all("SELECT key FROM jobs ORDER BY id", as: String)
end

private def key(name, at : Time) : String
  "schedule:#{name}:#{at.to_unix}"
end

# A schedule that moves *step* on from the time it is given, which breaks the contract of `next`
# unless *step* is whole seconds, at least one. Counts the calls of `next`.
private class Stepping
  include Jobs::Schedule

  getter calls = Atomic(Int32).new(0)

  def initialize(@step : Time::Span)
  end

  def next(after time : Time) : Time
    @calls.add(1)
    time + @step
  end

  def spec : String
    "stepping #{@step.total_milliseconds.to_i}"
  end
end

# Counts the write transactions.
private class CountingConnector
  include Jobs::Connector

  getter transactions = Atomic(Int32).new(0)

  def initialize(@inner : Jobs::DatabaseConnector)
  end

  def transaction(& : DB::Connection ->) : Nil
    @transactions.add(1)
    @inner.transaction { |connection| yield connection }
  end

  def read(& : DB::Connection ->) : Nil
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

describe Jobs::Interval do
  it "computes the next time, aligned to the epoch in UTC" do
    hourly = Jobs::Interval.new(1.hour, 17.minutes)
    hourly.next(Time.utc(2026, 1, 1, 10, 16, 59, nanosecond: 500_000_000)).should eq Time.utc(2026, 1, 1, 10, 17)
    hourly.next(Time.utc(2026, 1, 1, 10, 17)).should eq Time.utc(2026, 1, 1, 11, 17)
    hourly.next(Time.utc(2026, 1, 1, 10, 17, 0, nanosecond: 1)).should eq Time.utc(2026, 1, 1, 11, 17)
    hourly.next(Time.local(2026, 1, 1, 10, 30, location: Time::Location.fixed(3600))).should eq Time.utc(2026, 1, 1, 10, 17)
    Jobs::Interval.new(1.day, 3.hours).next(Time.utc(2026, 1, 1, 3)).should eq Time.utc(2026, 1, 2, 3)
    Jobs::Interval.new(1.minute).next(Time.utc(2026, 1, 1, 10, 0, 30)).should eq Time.utc(2026, 1, 1, 10, 1)
  end

  it "takes whole seconds and an offset below the interval" do
    expect_raises(ArgumentError) { Jobs::Interval.new(Time::Span.zero) }
    expect_raises(ArgumentError) { Jobs::Interval.new(1.5.seconds) }
    expect_raises(ArgumentError) { Jobs::Interval.new(1.hour, 1.hour) }
    expect_raises(ArgumentError) { Jobs::Interval.new(1.hour, -1.second) }
    expect_raises(ArgumentError) { Jobs::Interval.new(1.hour, 0.5.seconds) }
  end

  it "round-trips through its spec" do
    hourly = Jobs::Interval.new(1.hour, 17.minutes)
    hourly.spec.should eq "interval 3600 1020"
    Jobs::Schedule.parse(hourly.spec).should eq hourly
    Jobs::Schedule.parse(MINUTELY.spec).should eq MINUTELY
  end

  it "refuses a spec it can't read" do
    expect_raises(ArgumentError) { Jobs::Schedule.parse("cron * * * * *") }
    expect_raises(ArgumentError) { Jobs::Schedule.parse("interval") }
    expect_raises(ArgumentError) { Jobs::Schedule.parse("interval 60") }
    expect_raises(ArgumentError) { Jobs::Schedule.parse("interval 60 x") }
    expect_raises(ArgumentError) { Jobs::Schedule.parse("interval 60 60") }
  end
end

describe Jobs::Scheduler do
  it "enqueues each time, also of a schedule added after the start" do
    with_db do |db|
      clock = Clock.new
      first = NOW + 1.minute
      running(scheduler(db, clock)) do
        schedule(db, "tick")
        next_at(db, "tick").should eq first
        clock.now = first
        eventually { keys(db) == [key("tick", first)] }
        clock.now = first + 1.minute
        eventually { keys(db).size == 2 }
      end
      keys(db).should eq [key("tick", first), key("tick", first + 1.minute)]
      db.query_one("SELECT run_at FROM jobs ORDER BY id LIMIT 1", as: String).should eq Jobs.format_time(first)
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
      keys(db).should eq [key("late", at)]
    end
  end

  it "skips a missed time, or catches up on the first one, and goes on from now" do
    with_db do |db|
      schedule(db, "skip", catch_up: false)
      schedule(db, "catch_up", catch_up: true)
      clock = Clock.new(NOW + 1.hour + 30.seconds)
      running(scheduler(db, clock)) do
        eventually { next_at(db, "skip") > clock.now && next_at(db, "catch_up") > clock.now }
      end
      keys(db).should eq [key("catch_up", NOW + 1.minute)]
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
      keys(db).should eq [key("once", at)]
    end
  end

  it "doesn't enqueue a time again after its job was pruned" do
    with_db do |db|
      at = NOW + 1.minute
      schedule(db, "pruned")
      clock = Clock.new(at)
      running(scheduler(db, clock)) { eventually { keys(db).size == 1 } }
      db.exec "UPDATE jobs SET status = 'succeeded', finished_at = ?", Jobs.format_time(at)
      db.using_connection { |connection| Jobs::Queue.new.prune(connection, at + 1.second) }
      keys(db).should be_empty

      running(scheduler(db, clock)) do
        clock.now = at + 1.minute
        eventually { keys(db).size == 1 }
      end
      keys(db).should eq [key("pruned", at + 1.minute)]
    end
  end

  it "logs a schedule it can't read, leaves it as it is and tries it again later" do
    with_db do |db|
      at = NOW + 1.minute
      schedule(db, "unknown")
      db.exec "UPDATE jobs_schedules SET schedule = 'cron * * * * *'"
      clock = Clock.new(at)
      reads = Atomic(Int32).new(0)
      parse = ->(spec : String) : Jobs::Schedule { reads.add(1); Jobs::Schedule.parse(spec) }
      connector = Jobs::DatabaseConnector.new(db)
      scheduler = Jobs::Scheduler.new(connector, Jobs::Queue.new, clock: clock.to_proc, poll: 10.milliseconds, parse: parse)
      Log.capture("radbas.jobs") do |logs|
        running(scheduler) do
          eventually { reads.get == 1 }
          sleep 50.milliseconds
          reads.get.should eq 1
          clock.now = at + 10.seconds
          eventually { reads.get == 2 }
          sleep 50.milliseconds
        end
        logs.check(:error, /could not read the schedule unknown/)
        logs.check(:error, /could not read the schedule unknown/)
        logs.empty
      end
      reads.get.should eq 2
      next_at(db, "unknown").should eq at
      find(db, "unknown").last_at.should be_nil
      keys(db).should be_empty
    end
  end

  it "leaves a schedule it can't read to a scheduler that can" do
    with_db do |db|
      at = NOW + 1.minute
      schedule(db, "custom")
      db.exec "UPDATE jobs_schedules SET schedule = 'every minute'"
      clock = Clock.new(at)
      parse = ->(spec : String) : Jobs::Schedule { spec == "every minute" ? MINUTELY : Jobs::Schedule.parse(spec) }
      connector = Jobs::DatabaseConnector.new(db)
      reader = Jobs::Scheduler.new(connector, Jobs::Queue.new, clock: clock.to_proc, poll: 10.milliseconds, parse: parse)
      running(scheduler(db, clock)) do
        sleep 50.milliseconds
        running(reader) do
          eventually { keys(db).size == 1 }
          sleep 50.milliseconds
        end
      end
      keys(db).should eq [key("custom", at)]
      next_at(db, "custom").should eq at + 1.minute
    end
  end

  it "refuses a schedule whose next time isn't a later whole second, and skips one stored anyway" do
    with_db do |db|
      same = Stepping.new(Time::Span.zero)
      half = Stepping.new(500.milliseconds)
      db.using_connection do |connection|
        expect_raises(ArgumentError) { Jobs::Queue.new.schedule(connection, "same", same, "same", payload, NOW) }
        expect_raises(ArgumentError) { Jobs::Queue.new.schedule(connection, "half", half, "half", payload, NOW) }
      end
      schedule(db, "same")
      schedule(db, "half")
      db.exec "UPDATE jobs_schedules SET schedule = 'stepping ' || CASE name WHEN 'same' THEN 0 ELSE 500 END"
      at = NOW + 1.minute
      clock = Clock.new(at)
      parse = ->(spec : String) : Jobs::Schedule { spec == same.spec ? same : half }
      connector = Jobs::DatabaseConnector.new(db)
      scheduler = Jobs::Scheduler.new(connector, Jobs::Queue.new, clock: clock.to_proc, poll: 10.milliseconds, parse: parse)
      Log.capture("radbas.jobs") do |logs|
        running(scheduler) { sleep 100.milliseconds }
        logs.check(:error, /could not read the schedule half/)
        logs.check(:error, /could not read the schedule same/)
        logs.empty
      end
      {same.calls.get, half.calls.get}.should eq({2, 2})
      {next_at(db, "same"), next_at(db, "half")}.should eq({at, at})
      keys(db).should be_empty
    end
  end

  it "enqueues many due schedules in batches" do
    with_db do |db|
      at = NOW + 1.minute
      250.times { |index| schedule(db, "s#{index}") }
      clock = Clock.new(at)
      connector = CountingConnector.new(Jobs::DatabaseConnector.new(db))
      scheduler = Jobs::Scheduler.new(connector, Jobs::Queue.new, clock: clock.to_proc, poll: 10.milliseconds)
      running(scheduler) { eventually { keys(db).size == 250 } }
      connector.transactions.get.should eq 3
      db.scalar("SELECT count(*) FROM jobs_schedules WHERE next_at = ?", Jobs.format_time(at + 1.minute)).should eq 250
    end
  end

  it "reads schedules of its own with its parser" do
    with_db do |db|
      schedule(db, "custom")
      db.exec "UPDATE jobs_schedules SET schedule = 'every minute'"
      at = NOW + 1.minute
      clock = Clock.new(at)
      parse = ->(spec : String) : Jobs::Schedule { spec == "every minute" ? MINUTELY : Jobs::Schedule.parse(spec) }
      connector = Jobs::DatabaseConnector.new(db)
      scheduler = Jobs::Scheduler.new(connector, Jobs::Queue.new, clock: clock.to_proc, poll: 10.milliseconds, parse: parse)
      running(scheduler) { eventually { keys(db).size == 1 } }
      keys(db).should eq [key("custom", at)]
    end
  end

  it "stops while it sleeps" do
    with_db do |db|
      scheduler = Jobs::Scheduler.new(Jobs::DatabaseConnector.new(db), Jobs::Queue.new)
      scheduler.start
      expect_raises(ArgumentError) { scheduler.start }
      scheduler.stop
      scheduler.stop
      keys(db).should be_empty
    end
  end
end
