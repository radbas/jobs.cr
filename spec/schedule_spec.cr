require "./spec_helper"

private MINUTELY = Jobs::Interval.new(1.minute)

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
