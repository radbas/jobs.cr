require "./spec_helper"

private def scheduler(db, clock = -> { Time.utc }) : Jobs::Scheduler
  Jobs::Scheduler.new(Jobs::DatabaseConnector.new(db), Jobs::Queue.new, clock: clock)
end

private def keys(db) : Array(String)
  db.query_all("SELECT key FROM jobs ORDER BY id", as: String)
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
end

describe Jobs::Scheduler do
  it "enqueues a time once, also from a second scheduler" do
    with_db do |db|
      at = Time.utc(2026, 1, 1, 10, 17)
      first = scheduler(db).every("cleanup", Jobs::Interval.new(1.hour), "cleanup")
      second = scheduler(db).every("cleanup", Jobs::Interval.new(1.hour), "cleanup")
      first.tick("cleanup", at).should_not be_nil
      first.tick("cleanup", at).should be_nil
      second.tick("cleanup", at).should be_nil
      second.tick("cleanup", at + 1.hour).should_not be_nil
      keys(db).should eq ["schedule:cleanup:#{at.to_unix}", "schedule:cleanup:#{(at + 1.hour).to_unix}"]
      db.query_one("SELECT run_at FROM jobs ORDER BY id LIMIT 1", as: String).should eq Jobs.format_time(at)
    end
  end

  it "enqueues at each time from its start on" do
    with_db do |db|
      start = Time.utc
      scheduler = scheduler(db).every("tick", Jobs::Interval.new(1.second), "tick", payload({"a" => JSON::Any.new(1)}))
      scheduler.start
      eventually { keys(db).size >= 2 }
      scheduler.stop
      run_ats = db.query_all("SELECT run_at FROM jobs ORDER BY id", as: String).map { |value| Jobs.parse_time(value) }
      run_ats.all?(&.>(start)).should be_true
      (run_ats[1] - run_ats[0]).should eq 1.second
      db.query_one("SELECT json(payload) FROM jobs LIMIT 1", as: String).should eq %({"a":1})
    end
  end

  it "stops while it sleeps" do
    with_db do |db|
      scheduler = scheduler(db).every("daily", Jobs::Interval.new(1.day), "daily")
      scheduler.start
      scheduler.stop
      keys(db).should be_empty
    end
  end

  it "refuses duplicate names and entries after the start" do
    with_db do |db|
      scheduler = scheduler(db).every("a", Jobs::Interval.new(1.hour), "a")
      expect_raises(ArgumentError) { scheduler.every("a", Jobs::Interval.new(1.hour), "a") }
      expect_raises(ArgumentError) { scheduler.tick("b", Time.utc) }
      scheduler.start
      expect_raises(ArgumentError) { scheduler.every("b", Jobs::Interval.new(1.hour), "b") }
      scheduler.stop
    end
  end
end
