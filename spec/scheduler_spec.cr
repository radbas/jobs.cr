require "./spec_helper"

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

  it "round-trips through JSON" do
    hourly = Jobs::Interval.new(1.hour, 17.minutes)
    hourly.to_json.should eq %({"every":3600,"offset":1020,"type":"interval"})
    Jobs::Schedule.from_json(hourly.to_json).should eq hourly
    Jobs::Schedule.from_json(MINUTELY.to_json).should eq MINUTELY
  end

  it "refuses JSON it can't read" do
    expect_raises(JSON::SerializableError) { Jobs::Schedule.from_json(%({"type":"cron","spec":"* * * * *"})) }
    expect_raises(JSON::SerializableError) { Jobs::Schedule.from_json(%({"every":60,"offset":0})) }
    expect_raises(JSON::SerializableError) { Jobs::Schedule.from_json(%({"type":"interval","every":60})) }
    expect_raises(JSON::SerializableError) { Jobs::Schedule.from_json(%({"type":"interval","every":60,"offset":"x"})) }
    expect_raises(ArgumentError) { Jobs::Schedule.from_json(%({"type":"interval","every":60,"offset":60})) }
  end
end

private BERLIN = Time::Location.load("Europe/Berlin")

describe Jobs::Calendar do
  it "computes the next time of day, on the days of all its sets" do
    twice = Jobs::Calendar.new(at: [17.hours + 30.minutes, 9.hours])
    twice.next(Time.utc(2026, 1, 1, 8, 59, 59, nanosecond: 500_000_000)).should eq Time.utc(2026, 1, 1, 9)
    twice.next(Time.utc(2026, 1, 1, 9)).should eq Time.utc(2026, 1, 1, 17, 30)
    twice.next(Time.utc(2026, 1, 1, 17, 30)).should eq Time.utc(2026, 1, 2, 9)

    friday = Jobs::Calendar.new(at: [12.hours], days: [13], weekdays: [Time::DayOfWeek::Friday], months: 3..5)
    friday.next(Time.utc(2026, 1, 1)).should eq Time.utc(2026, 3, 13, 12)
    friday.next(Time.utc(2026, 3, 13, 12)).should eq Time.utc(2029, 4, 13, 12)

    Jobs::Calendar.new(at: [12.hours], days: [31]).next(Time.utc(2026, 1, 31, 12)).should eq Time.utc(2026, 3, 31, 12)
    Jobs::Calendar.new(at: [12.hours], days: [29], months: [2]).next(Time.utc(2026, 1, 1)).should eq Time.utc(2028, 2, 29, 12)
  end

  it "computes the next time where the clock of its location shows it" do
    workdays = Jobs::Calendar.new(at: [9.hours], weekdays: Time::DayOfWeek.values.first(5), location: BERLIN)
    # Friday, 10:00 in Berlin, then Monday, 09:00 in Berlin
    workdays.next(Time.utc(2026, 12, 11, 9)).should eq Time.utc(2026, 12, 14, 8)
    workdays.next(Time.local(2026, 12, 14, 9, 30, location: Time::Location.fixed(3600))).should eq Time.utc(2026, 12, 15, 8)
    workdays.next(Time.utc(2026, 7, 1)).should eq Time.utc(2026, 7, 1, 7)

    night = Jobs::Calendar.new(at: [2.hours + 30.minutes], location: BERLIN)
    # 02:30 doesn't come when the clock skips from 02:00 to 03:00
    night.next(Time.utc(2026, 3, 28, 12)).should eq Time.utc(2026, 3, 30, 0, 30)
    # and comes twice when it goes back from 03:00 to 02:00
    first = night.next(Time.utc(2026, 10, 24, 12))
    first.should eq Time.utc(2026, 10, 25, 0, 30)
    night.next(first).should eq Time.utc(2026, 10, 25, 1, 30)
    night.next(first + 1.hour).should eq Time.utc(2026, 10, 26, 1, 30)
  end

  it "takes times of day within a day, values in range and days that come" do
    expect_raises(ArgumentError) { Jobs::Calendar.new(at: [] of Time::Span) }
    expect_raises(ArgumentError) { Jobs::Calendar.new(at: [1.day]) }
    expect_raises(ArgumentError) { Jobs::Calendar.new(at: [-1.second]) }
    expect_raises(ArgumentError) { Jobs::Calendar.new(at: [0.5.seconds]) }
    expect_raises(ArgumentError) { Jobs::Calendar.new(at: [0.hours], days: [0]) }
    expect_raises(ArgumentError) { Jobs::Calendar.new(at: [0.hours], days: [32]) }
    expect_raises(ArgumentError) { Jobs::Calendar.new(at: [0.hours], months: [13]) }
    expect_raises(ArgumentError) { Jobs::Calendar.new(at: [0.hours], months: [] of Int32) }
    expect_raises(ArgumentError) { Jobs::Calendar.new(at: [0.hours], weekdays: [] of Time::DayOfWeek) }
    expect_raises(ArgumentError) { Jobs::Calendar.new(at: [0.hours], days: [30, 31], months: [2]) }
    expect_raises(ArgumentError) { Jobs::Calendar.new(at: [0.hours], location: Time::Location.fixed(3600)) }
  end

  it "round-trips through JSON, which is the same for equal calendars" do
    at = [17.hours + 30.minutes, 9.hours, 9.hours]
    workdays = Jobs::Calendar.new(at: at, weekdays: Time::DayOfWeek.values.first(5), location: BERLIN)
    workdays.to_json.should eq %({"at":[32400,63000],"weekdays":["monday","tuesday","wednesday","thursday","friday"],) \
                               %("location":"Europe/Berlin","type":"calendar"})
    Jobs::Schedule.from_json(workdays.to_json).should eq workdays

    quarterly = Jobs::Calendar.new(at: [3.hours + 5.seconds], days: [1], months: [10, 1, 7, 4])
    quarterly.to_json.should eq %({"at":[10805],"days":[1],"months":[1,4,7,10],"location":"UTC","type":"calendar"})
    Jobs::Schedule.from_json(quarterly.to_json).should eq quarterly

    every_day = Jobs::Calendar.new(at: [0.hours], days: 1..31, weekdays: Time::DayOfWeek.values, months: 1..12)
    every_day.should eq Jobs::Calendar.new(at: [0.hours])
    every_day.to_json.should eq %({"at":[0],"location":"UTC","type":"calendar"})
  end

  it "checks and sorts what it reads from JSON" do
    read = Jobs::Schedule.from_json(%({"type":"calendar","at":[63000,32400,32400],"months":[12,1],"weekdays":["sunday","monday"]}))
    sunday_monday = [Time::DayOfWeek::Monday, Time::DayOfWeek::Sunday]
    read.should eq Jobs::Calendar.new(at: [9.hours, 17.hours + 30.minutes], weekdays: sunday_monday, months: [1, 12])

    expect_raises(JSON::SerializableError) { Jobs::Schedule.from_json(%({"type":"calendar"})) }
    expect_raises(ArgumentError) { Jobs::Schedule.from_json(%({"type":"calendar","at":[]})) }
    expect_raises(ArgumentError) { Jobs::Schedule.from_json(%({"type":"calendar","at":[86400]})) }
    expect_raises(ArgumentError) { Jobs::Schedule.from_json(%({"type":"calendar","at":[0],"days":[0]})) }
    expect_raises(ArgumentError) { Jobs::Schedule.from_json(%({"type":"calendar","at":[0],"days":[30],"months":[2]})) }
    expect_raises(JSON::SerializableError) { Jobs::Schedule.from_json(%({"type":"calendar","at":[0],"weekdays":["someday"]})) }
    expect_raises(ArgumentError) { Jobs::Schedule.from_json(%({"type":"calendar","at":[0],"location":"Nowhere/Zone"})) }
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
      db.exec %(UPDATE jobs_schedules SET schedule = jsonb('{"type":"cron","spec":"* * * * *"}'))
      clock = Clock.new(at)
      backend = Log::MemoryBackend.new
      connector = Jobs::DatabaseConnector.new(db)
      log = Log.new("radbas.jobs", backend, :info)
      scheduler = Jobs::Scheduler.new(connector, Jobs::Queue.new, log: log, clock: clock.to_proc, poll: 10.milliseconds)
      running(scheduler) do
        eventually { backend.entries.size == 1 }
        sleep 50.milliseconds
        backend.entries.size.should eq 1
        clock.now = at + 10.seconds
        eventually { backend.entries.size == 2 }
        sleep 50.milliseconds
      end
      backend.entries.map(&.message).should eq [%(could not read the schedule unknown: {"type":"cron","spec":"* * * * *"})] * 2
      backend.entries.map(&.severity).should eq [Log::Severity::Error] * 2
      next_at(db, "unknown").should eq at
      find(db, "unknown").last_at.should be_nil
      keys(db).should be_empty
    end
  end

  it "refuses a schedule that isn't one of its own" do
    with_db do |db|
      db.using_connection do |connection|
        expect_raises(ArgumentError) { Jobs::Queue.new.schedule(connection, "own", Stepping.new(1.second), "own", payload, NOW) }
      end
      db.scalar("SELECT count(*) FROM jobs_schedules").should eq 0
    end
  end

  it "enqueues a calendar at the times its location's clock shows" do
    with_db do |db|
      daily = Jobs::Calendar.new(at: [9.hours], location: BERLIN)
      db.using_connection { |connection| Jobs::Queue.new.schedule(connection, "daily", daily, "daily", payload, NOW) }
      at = Time.utc(2026, 12, 2, 8)
      next_at(db, "daily").should eq at
      clock = Clock.new(at)
      running(scheduler(db, clock)) { eventually { keys(db).size == 1 } }
      keys(db).should eq [key("daily", at)]
      next_at(db, "daily").should eq at + 1.day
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
