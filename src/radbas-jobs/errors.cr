# Raised by `Job#check!` once the run is cancelled. A run cancelled by the runner's stop doesn't use
# up an attempt, whatever the handler raises then.
class Radbas::Jobs::Cancelled < Exception
end

# Raised by a handler to fail the job for good: it ends `dead` at once, without further attempts.
#
# ```
# raise Radbas::Jobs::Discard.new("the user was deleted")
# ```
class Radbas::Jobs::Discard < Exception
end

# Raised by a handler to run the job again after *delay*, without using up an attempt, e.g. while
# a resource it needs is busy.
#
# ```
# raise Radbas::Jobs::Snooze.new(5.minutes)
# ```
class Radbas::Jobs::Snooze < Exception
  getter delay : Time::Span

  def initialize(@delay : Time::Span = Time::Span.zero, message : String = "snoozed")
    raise ArgumentError.new("the delay must not be negative") if @delay.negative?
    super(message)
  end
end
