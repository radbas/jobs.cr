# When a `Scheduler` enqueues the job of a stored schedule, see `Queue#schedule`.
#
# There are two: `Interval`, every so many seconds, and `Calendar`, at local times of day on the
# days it names. A schedule is stored as JSON, its type in `"type"`, and read back with
# `Schedule.from_json`, so every process reads every schedule the same way. For cron or a notation
# of your own, convert it to one of them before you store it.
abstract struct Radbas::Jobs::Schedule
  include JSON::Serializable

  use_json_discriminator "type", {interval: Interval, calendar: Calendar}

  # The first time of the schedule after *time*: strictly later, in whole seconds, in UTC.
  abstract def next(after time : Time) : Time

  # :nodoc:
  # `#next`, checked: raises `ArgumentError` unless the time is later than *time* and in whole
  # seconds. An earlier one would make the scheduler loop, and two times in one second would share
  # a job key.
  def self.next!(schedule : Schedule, after time : Time) : Time
    next_time = schedule.next(time)
    unless next_time > time && next_time.nanosecond == 0
      raise ArgumentError.new("the schedule #{schedule.to_json} gave #{next_time} after #{time}, not a later whole second")
    end
    next_time
  end
end

# :nodoc:
# A `Time::Span` as whole seconds.
module Radbas::Jobs::SecondsConverter
  def self.to_json(value : Time::Span, json : JSON::Builder) : Nil
    json.number(value.total_seconds.to_i64)
  end

  def self.from_json(pull : JSON::PullParser) : Time::Span
    pull.read_int.seconds
  end
end

# :nodoc:
# A `Time::Location` as its name. Raises `ArgumentError` for one this host doesn't have.
module Radbas::Jobs::LocationConverter
  def self.to_json(value : Time::Location, json : JSON::Builder) : Nil
    json.string(value.name)
  end

  def self.from_json(pull : JSON::PullParser) : Time::Location
    name = pull.read_string
    Calendar.load?(name) || raise ArgumentError.new("unknown location #{name.inspect}")
  end
end

# Every *every*, at the multiples of *every* since the Unix epoch in UTC, shifted by *offset*.
#
# The times don't depend on when the process started, so every process and every restart agrees
# on them. `Interval.new(1.hour, 17.minutes)` runs at 17 minutes past every hour,
# `Interval.new(1.day, 3.hours)` at 03:00 UTC. Stored as e.g.
# `{"every":3600,"offset":1020,"type":"interval"}`, both in seconds.
struct Radbas::Jobs::Interval < Radbas::Jobs::Schedule
  @[JSON::Field(converter: Radbas::Jobs::SecondsConverter)]
  getter every : Time::Span
  @[JSON::Field(converter: Radbas::Jobs::SecondsConverter)]
  getter offset : Time::Span

  # Both are whole seconds, *every* at least one, and *offset* less than *every*.
  def initialize(@every : Time::Span, @offset : Time::Span = Time::Span.zero)
    check!
  end

  protected def after_initialize : Nil
    check!
  end

  protected def on_to_json(json : JSON::Builder) : Nil
    json.field "type", "interval"
  end

  private def check! : Nil
    unless @every >= 1.second && @every.nanoseconds == 0
      raise ArgumentError.new("the interval must be whole seconds, at least one")
    end
    unless Time::Span.zero <= @offset < @every && @offset.nanoseconds == 0
      raise ArgumentError.new("the offset must be whole seconds, less than the interval")
    end
  end

  def next(after time : Time) : Time
    every = @every.total_seconds.to_i64
    offset = @offset.total_seconds.to_i64
    slot = (time.to_unix - offset) // every + 1
    Time.unix(slot * every + offset)
  end
end

# At the times of day *at* in *location*, on the days that are in *days*, *weekdays* and *months*:
# each one that is given narrows the days, one left out allows any.
#
# A time is due when the clock in *location* shows it. Where daylight saving time skips an hour,
# its times don't come that day; where it repeats one, they come twice, an hour apart. Pick times
# outside of the switch, or UTC, if that matters.
#
# ```
# berlin = Time::Location.load("Europe/Berlin")
# workdays = Time::DayOfWeek.values.first(5)
# Radbas::Jobs::Calendar.new(at: [9.hours, 17.hours + 30.minutes])                # daily at 09:00 and 17:30 UTC
# Radbas::Jobs::Calendar.new(at: [9.hours], weekdays: workdays, location: berlin) # at 09:00 in Berlin on workdays
# Radbas::Jobs::Calendar.new(at: (8.hours..18.hours).step(15.minutes))            # every 15 minutes from 08:00 to 18:00
# Radbas::Jobs::Calendar.new(at: [3.hours], days: [1], months: [1, 4, 7, 10])     # quarterly
# ```
#
# Stored as e.g. `{"at":[32400],"weekdays":["monday","tuesday"],"location":"Europe/Berlin","type":"calendar"}`,
# the times of day in seconds; a set that allows any is left out.
struct Radbas::Jobs::Calendar < Radbas::Jobs::Schedule
  # How many days `#next` looks ahead: the Gregorian calendar repeats every 400 years.
  private SEARCH_DAYS = 146_097 + 2

  # The times of day, sorted.
  @[JSON::Field(converter: JSON::ArrayConverter(Radbas::Jobs::SecondsConverter))]
  getter at : Array(Time::Span)
  # The days of the month, sorted; `nil` for any.
  getter days : Array(Int32)?
  # The days of the week, sorted; `nil` for any.
  getter weekdays : Array(Time::DayOfWeek)?
  # The months, sorted; `nil` for any.
  getter months : Array(Int32)?
  @[JSON::Field(converter: Radbas::Jobs::LocationConverter)]
  getter location : Time::Location = Time::Location::UTC

  # *at* are whole seconds within a day, at least one. *days* are 1 to 31 and *months* 1 to 12;
  # a set that has them all is the same as none. The days must come in the months at least once.
  # *location* is UTC or one that `Time::Location.load` reads by its name, so every process
  # loads the same.
  def initialize(
    at : Enumerable(Time::Span),
    days : Enumerable(Int32)? = nil,
    weekdays : Enumerable(Time::DayOfWeek)? = nil,
    months : Enumerable(Int32)? = nil,
    @location : Time::Location = Time::Location::UTC,
  )
    @at = at.to_a
    @days = days.try(&.to_a)
    @weekdays = weekdays.try(&.to_a)
    @months = months.try(&.to_a)
    check!
  end

  protected def after_initialize : Nil
    check!
  end

  protected def on_to_json(json : JSON::Builder) : Nil
    json.field "type", "calendar"
  end

  # Checks the fields and sorts them, so equal calendars are equal and have the same JSON.
  private def check! : Nil
    @at = @at.uniq.sort!
    raise ArgumentError.new("a calendar needs a time of day") if @at.empty?
    unless @at.all? { |time| Time::Span.zero <= time < 1.day && time.nanoseconds == 0 }
      raise ArgumentError.new("the times of day must be whole seconds within a day")
    end
    @days = Calendar.narrow(@days, 1..31, "days of the month")
    @weekdays = Calendar.narrow(@weekdays.try(&.map(&.value)), 1..7, "weekdays").try(&.map { |value| Time::DayOfWeek.from_value(value) })
    @months = Calendar.narrow(@months, 1..12, "months")
    unless @location.name != "Local" && Calendar.load?(@location.name) == @location
      raise ArgumentError.new("the location must be UTC or loadable by its name, not #{@location.name}")
    end
    raise ArgumentError.new("the days never come in the months") unless occurs?
  end

  # :nodoc:
  # *values* sorted, or `nil` if they are all of *range*. Raises `ArgumentError` if one is out of
  # *range*, or there are none.
  def self.narrow(values : Enumerable(Int32)?, range : Range(Int32, Int32), name : String) : Array(Int32)?
    return unless values
    sorted = values.to_a.uniq!.sort!
    raise ArgumentError.new("the #{name} must not be empty") if sorted.empty?
    raise ArgumentError.new("the #{name} must be within #{range}") unless sorted.all?(range)
    sorted unless sorted.size == range.size
  end

  # :nodoc:
  def self.load?(name : String) : Time::Location?
    Time::Location.load?(name)
  rescue Time::Error
    nil
  end

  def next(after time : Time) : Time
    local = time.in(@location)
    # the local dates, as midnight in UTC; from the day before, in case the clock went back past
    # midnight
    date = Time.utc(local.year, local.month, local.day) - 1.day
    SEARCH_DAYS.times do
      if found = first_on(date, time)
        # a time of the next day may come earlier, again if the clock goes back past midnight
        return [found, first_on(date + 1.day, time)].compact.min
      end
      date += 1.day
    end
    raise ArgumentError.new("the calendar #{to_json} has no time after #{time}")
  end

  # The first time on *date* later than *after*, `nil` if none: the times of day at each offset of
  # the location, where its clock shows them then.
  private def first_on(date : Time, after : Time) : Time?
    return unless matches?(date)
    offsets = @location.zones.map(&.offset).uniq!
    found : Time? = nil
    @at.each do |time|
      offsets.each do |offset|
        candidate = date + time - offset.seconds
        next unless candidate > after && candidate.in(@location).offset == offset
        found = candidate if found.nil? || candidate < found
      end
    end
    found
  end

  private def matches?(date : Time) : Bool
    return false if (months = @months) && !months.includes?(date.month)
    return false if (days = @days) && !days.includes?(date.day)
    return false if (weekdays = @weekdays) && !weekdays.includes?(date.day_of_week)
    true
  end

  # Whether a date of the calendar comes at all: within one cycle of 400 years, if ever.
  private def occurs? : Bool
    (2000...2400).any? do |year|
      (@months || (1..12)).any? do |month|
        (1..Time.days_in_month(year, month)).any? { |day| matches?(Time.utc(year, month, day)) }
      end
    end
  end
end
