# When a `Scheduler` enqueues the job of a stored schedule, see `Queue#schedule`.
#
# A schedule is stored as its `#spec`, which `Schedule.parse` reads back. A schedule of your own
# comes with a parser of its own, see `Scheduler.new`.
module Radbas::Jobs::Schedule
  # The first time of the schedule after *time*: strictly later, in whole seconds. *time* is in
  # UTC; a schedule in another zone converts it first.
  abstract def next(after time : Time) : Time

  # The stored form: its type, a space and its arguments, e.g. `"interval 3600 1020"`. Equal
  # schedules have the same spec, since `Queue#schedule` compares specs to tell a change.
  abstract def spec : String

  # :nodoc:
  # `#next`, checked: raises `ArgumentError` unless the time is later than *time* and in whole
  # seconds. An earlier one would make the scheduler loop, and two times in one second would share
  # a job key.
  def self.next!(schedule : Schedule, after time : Time) : Time
    next_time = schedule.next(time)
    unless next_time > time && next_time.nanosecond == 0
      raise ArgumentError.new(
        "the schedule #{schedule.spec.inspect} gave #{next_time} after #{time}, not a later whole second"
      )
    end
    next_time
  end

  # Reads a `#spec` back. Raises `ArgumentError` if it isn't one.
  def self.parse(spec : String) : Schedule
    type, _, arguments = spec.partition(' ')
    case type
    when "interval" then Interval.parse(arguments)
    else                 raise ArgumentError.new("unknown schedule #{spec.inspect}")
    end
  end
end

# Every *every*, at the multiples of *every* since the Unix epoch in UTC, shifted by *offset*.
#
# The times don't depend on when the process started, so every process and every restart agrees
# on them. `Interval.new(1.hour, 17.minutes)` runs at 17 minutes past every hour,
# `Interval.new(1.day, 3.hours)` at 03:00 UTC.
struct Radbas::Jobs::Interval
  include Schedule

  getter every : Time::Span
  getter offset : Time::Span

  # Both are whole seconds, *every* at least one, and *offset* less than *every*.
  def initialize(@every : Time::Span, @offset : Time::Span = Time::Span.zero)
    unless @every >= 1.second && @every.nanoseconds == 0
      raise ArgumentError.new("the interval must be whole seconds, at least one")
    end
    unless Time::Span.zero <= @offset < @every && @offset.nanoseconds == 0
      raise ArgumentError.new("the offset must be whole seconds, less than the interval")
    end
  end

  # Reads the arguments of `#spec`: *every* and *offset* in seconds, e.g. `"3600 1020"`.
  def self.parse(arguments : String) : self
    parts = arguments.split(' ').map(&.to_i64?)
    if parts.size == 2 && (every = parts[0]) && (offset = parts[1])
      return new(every.seconds, offset.seconds)
    end
    raise ArgumentError.new("invalid interval #{arguments.inspect}")
  end

  def next(after time : Time) : Time
    every = @every.total_seconds.to_i64
    offset = @offset.total_seconds.to_i64
    slot = (time.to_unix - offset) // every + 1
    Time.unix(slot * every + offset)
  end

  # `"interval <every> <offset>"`, both in seconds.
  def spec : String
    "interval #{@every.total_seconds.to_i64} #{@offset.total_seconds.to_i64}"
  end
end
