# Runs the jobs of one kind, see `Runner#handle`.
#
# Returning means the job succeeded, raising that it failed and is retried. A job is delivered at
# least once, so a handler must be idempotent: running it twice has the effect of running it once.
module Radbas::Jobs::Handler
  abstract def call(job : Job, context : RunContext) : Nil
end

# Raised by `RunContext#check!` once the run is cancelled.
class Radbas::Jobs::Cancelled < Exception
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
