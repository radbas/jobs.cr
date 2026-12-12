# Runs the jobs of one kind, see `Runner#handle`.
#
# Returning means the job succeeded, raising that it failed and is retried. A job is delivered at
# least once, so a handler must be idempotent: running it twice has the effect of running it once.
module Radbas::Jobs::Handler
  abstract def call(job : Job, context : RunContext) : Nil
end

# Raised by `RunContext#check!` once the run is cancelled. The runner records it like a `Snooze`
# without delay, so a run cancelled by a shutdown doesn't use up an attempt.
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

# The state of one run of a job.
#
# The run is cancelled when the job's lease is lost, since another worker may then run the job,
# or when the runner stops. A long handler checks `#cancelled?` between steps and stops early by
# raising, e.g. with `#check!`; a handler that returns counts as succeeded.
class Radbas::Jobs::RunContext
  @cancelled = Atomic(Bool).new(false)

  def cancelled? : Bool
    @cancelled.get
  end

  # Raises `Cancelled` once the run is cancelled.
  def check! : Nil
    raise Cancelled.new("the run was cancelled") if cancelled?
  end

  # Cancels the run. Called by the runner.
  def cancel : Nil
    @cancelled.set(true)
  end
end

# A `Handler` from a block.
class Radbas::Jobs::ProcHandler
  include Handler

  def initialize(@block : Job, RunContext ->)
  end

  def call(job : Job, context : RunContext) : Nil
    @block.call(job, context)
  end
end
