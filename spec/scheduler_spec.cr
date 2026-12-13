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

  it "logs a schedule it can't read and tries it again later" do
    with_db do |db|
      schedule(db, "unknown")
      db.exec "UPDATE jobs_schedules SET schedule = 'cron * * * * *'"
      clock = Clock.new(NOW + 1.minute)
      Log.capture("radbas.jobs") do |logs|
        running(scheduler(db, clock)) do
          eventually { next_at(db, "unknown") == clock.now + 10.seconds }
          sleep 50.milliseconds
        end
        logs.check(:error, /could not read the schedule unknown/)
        logs.empty
      end
      keys(db).should be_empty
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
