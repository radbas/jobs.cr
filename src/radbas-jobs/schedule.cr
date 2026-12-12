# When a `Scheduler` enqueues a job.
module Radbas::Jobs::Schedule
  # The first time of the schedule after *time*, never *time* itself.
  abstract def next(after time : Time) : Time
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

  def next(after time : Time) : Time
    every = @every.total_seconds.to_i64
    offset = @offset.total_seconds.to_i64
    slot = (time.to_unix - offset) // every + 1
    Time.unix(slot * every + offset)
  end
end
