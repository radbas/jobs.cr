require "wait_group"

# Claims jobs and runs them with *workers* fibers, in an execution context of its own.
#
# One dispatcher fiber claims a job only while a worker is free, and hands it over. While nothing
# is due it reads when the next job will be, and sleeps until then, at most *poll*: an idle runner
# costs one read per *poll*, not a write per worker. `#notify` wakes it early, e.g. after a job was
# enqueued.
#
# A job runs outside of any transaction. While it runs, its lease is extended every third of
# *lease*; when that fails because another worker took the job over, its `RunContext` is
# cancelled. The runner records the job's end, and a database error never stops it: it logs the
# error and tries again.
#
# ```
# runner = Radbas::Jobs::Runner.new(queue, connector, workers: 2)
# runner.handle("mail", MailHandler.new)
# runner.start
# # …
# runner.stop
# ```
class Radbas::Jobs::Runner
  getter workers : Int32
  getter lease : Time::Span
  getter poll : Time::Span

  @handlers = {} of String => Handler
  @backoffs = {} of String => Backoff
  @running = Set(RunContext).new
  @running_lock = Mutex.new
  @ready : Channel(Nil)
  @jobs = Channel(Job).new
  @wake = Channel(Nil).new(1)
  @stopping = Atomic(Bool).new(false)
  @started = false
  @done = WaitGroup.new

  # *clock* is for specs. Starting requires *workers* to be positive.
  def initialize(@queue : Queue, @connector : Connector, @workers : Int32, @lease : Time::Span = 60.seconds,
                 @poll : Time::Span = 1.second, @log : ::Log = Jobs::Log, @clock : Proc(Time) = -> { Time.utc })
    raise ArgumentError.new("the lease must be positive") unless @lease.positive?
    raise ArgumentError.new("the poll interval must be positive") unless @poll.positive?
    # each worker has at most one free slot waiting, so sending never blocks
    @ready = Channel(Nil).new(Math.max(@workers, 1))
  end

  # The execution context the jobs run in, created on first use.
  getter(context : Fiber::ExecutionContext) { Fiber::ExecutionContext::Parallel.new("jobs", @workers) }

  # Runs the jobs of *kind* with *handler*. Jobs of kinds without a handler aren't claimed: they
  # wait for a runner that handles them. A failed job runs again after *backoff*, by default the
  # queue's.
  def handle(kind : String, handler : Handler, backoff : Backoff? = nil) : self
    raise ArgumentError.new("the runner was started already") if @started
    @handlers[kind] = handler
    if backoff
      @backoffs[kind] = backoff
    else
      @backoffs.delete(kind)
    end
    self
  end

  # :ditto:
  def handle(kind : String, backoff : Backoff? = nil, &block : Job, RunContext ->) : self
    handle(kind, ProcHandler.new(block), backoff)
  end

  # Runs the typed jobs of *type* with the block, which gets the payload as a *T*, see `Payload`.
  #
  # ```
  # runner.handle(SendMail) { |mail, job, context| send_mail(mail.to) }
  # ```
  def handle(type : T.class, backoff : Backoff? = nil, &block : T, Job, RunContext ->) : self forall T
    handle(type.job_kind, TypedHandler(T).new(block), backoff)
  end

  # The kinds that have a handler.
  def kinds : Array(String)
    @handlers.keys
  end

  def start : Nil
    raise ArgumentError.new("workers must be positive") unless @workers > 0
    raise ArgumentError.new("the runner was started already") if @started
    @started = true
    kinds = self.kinds
    @done.add(@workers + 1)
    context.spawn(name: "jobs.dispatcher") { dispatch(kinds) }
    @workers.times { |index| context.spawn(name: "jobs.worker.#{index}") { work } }
    @log.info { "the job runner started with #{@workers} workers for #{kinds.join(", ")}" }
  end

  # Wakes the runner to look for a due job now.
  def notify : Nil
    select
    when @wake.send(nil)
    else
    end
  rescue Channel::ClosedError
  end

  # Stops claiming jobs, cancels the running ones and waits for them to end, at most *limit*.
  # Jobs still running then are claimed again once their lease expires.
  def stop(timeout limit : Time::Span = 25.seconds) : Nil
    return if !@started || @stopping.swap(true)
    @wake.close
    @running_lock.synchronize { @running.each(&.cancel) }
    stopped = Channel(Nil).new
    spawn(name: "jobs.stop") do
      @done.wait
      stopped.close
    end
    select
    when stopped.receive?
      @log.info { "the job runner stopped" }
    when timeout(limit)
      @log.warn { "jobs still running after #{limit}, they run again once their lease expires" }
    end
  end

  def stopping? : Bool
    @stopping.get
  end

  private def dispatch(kinds : Array(String)) : Nil
    until stopping?
      select
      when @ready.receive
        if job = claim_next(kinds)
          @jobs.send(job)
        end
      when @wake.receive?
        # a notification while every worker is busy, or the stop
      end
    end
  ensure
    @jobs.close
    @done.done
  end

  # Waits for the next due job and claims it, `nil` once the runner stops.
  private def claim_next(kinds : Array(String)) : Job?
    until stopping?
      begin
        now = @clock.call
        due = next_due(kinds)
        if due && due <= now
          job = claim(kinds, now)
          return job if job
          # another process took it
          Fiber.yield
          next
        end
        pause(due ? (due - now).clamp(Time::Span.zero, @poll) : @poll)
      rescue exception
        @log.error(exception: exception) { "could not claim a job" }
        pause(@poll)
      end
    end
  end

  private def pause(span : Time::Span) : Nil
    select
    when @wake.receive?
    when timeout(span)
    end
  end

  private def next_due(kinds : Array(String)) : Time?
    due : Time? = nil
    @connector.read { |connection| due = @queue.next_due(connection, kinds) }
    due
  end

  private def claim(kinds : Array(String), now : Time) : Job?
    job : Job? = nil
    @connector.transaction { |connection| job = @queue.claim(connection, now, @lease, kinds) }
    job
  end

  private def work : Nil
    loop do
      @ready.send(nil)
      job = @jobs.receive? || break
      run(job)
    end
  ensure
    @done.done
  end

  private def run(job : Job) : Nil
    context = RunContext.new
    @running_lock.synchronize do
      @running << context
      context.cancel if stopping?
    end
    finished = Channel(Nil).new
    spawn(name: "jobs.heartbeat.#{job.id}") { heartbeat(job, context, finished) }
    begin
      error = execute(job, context)
      finish(job, context, error)
    ensure
      finished.close
      @running_lock.synchronize { @running.delete(context) }
    end
  end

  # Runs the handler of *job*, returns what it raised.
  private def execute(job : Job, context : RunContext) : Exception?
    @handlers[job.kind].call(job, context)
    nil
  rescue exception : Snooze | Cancelled
    @log.debug { "job #{job.id} (#{job.kind}) stopped early: #{exception.message}" }
    exception
  rescue exception
    @log.warn(exception: exception) do
      "job #{job.id} (#{job.kind}) failed on attempt #{job.attempt} of #{job.max_attempts}"
    end
    exception
  end

  private def heartbeat(job : Job, context : RunContext, finished : Channel(Nil)) : Nil
    loop do
      select
      when finished.receive?
        break
      when timeout(@lease / 3)
        kept = true
        begin
          @connector.transaction { |connection| kept = @queue.extend(connection, job, @clock.call + @lease) }
        rescue exception
          @log.error(exception: exception) { "could not extend the lease of job #{job.id}" }
          next
        end
        next if kept
        @log.warn { "job #{job.id} (#{job.kind}) lost its lease" }
        context.cancel
        break
      end
    end
  end

  # Records the end of *job*, retrying after database errors until the run is cancelled; then the
  # lease expires and the job runs again.
  private def finish(job : Job, context : RunContext, error : Exception?) : Nil
    loop do
      kept = false
      begin
        now = @clock.call
        @connector.transaction { |connection| kept = record_end(connection, job, error, now) }
      rescue exception
        @log.error(exception: exception) { "could not record the end of job #{job.id}" }
        break if context.cancelled?
        sleep @poll
        next
      end
      @log.warn { "job #{job.id} (#{job.kind}) lost its lease, its end isn't recorded" } unless kept
      break
    end
  end

  # A run cancelled by the stop, or by the lost lease, counts like a snooze: if the lease was lost,
  # the fence keeps it from being recorded anyway.
  private def record_end(connection : DB::Connection, job : Job, error : Exception?, now : Time) : Bool
    case error
    when nil
      @queue.succeed(connection, job, now)
    when Snooze
      @queue.snooze(connection, job, now + error.delay, now)
    when Cancelled
      @queue.snooze(connection, job, now, now)
    when Discard
      @queue.discard(connection, job, describe(error), now)
    else
      @queue.fail(connection, job, describe(error), now, @backoffs.fetch(job.kind) { @queue.backoff })
    end
  end

  private def describe(error : Exception) : String
    "#{error.message} (#{error.class})"
  end
end
