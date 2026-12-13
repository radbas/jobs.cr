require "wait_group"

# Claims jobs and runs them with *workers* fibers, by default in an execution context of its own.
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
# runner = Radbas::Jobs::Runner.new(connector, queue, workers: 2)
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
  @arounds = [] of Job, RunContext, Proc(Nil) -> Nil
  @running = Set(RunContext).new
  @running_lock = Mutex.new
  @ready : Channel(Nil)
  @jobs = Channel(Job).new
  @wake = Channel(Nil).new(1)
  @stopping = Atomic(Bool).new(false)
  @started = false
  @done = WaitGroup.new

  # The jobs run in *context*. Several runners, and the scheduler, may share one. *clock* is for
  # specs. Starting requires *workers* to be positive.
  def initialize(
    @connector : Connector,
    @queue : Queue,
    @workers : Int32,
    @lease : Time::Span = 60.seconds,
    @poll : Time::Span = 1.second,
    @log : ::Log = Jobs::Log,
    @clock : Proc(Time) = -> { Time.utc },
    @context : Fiber::ExecutionContext? = nil,
  )
    raise ArgumentError.new("the lease must be positive") unless @lease.positive?
    raise ArgumentError.new("the poll interval must be positive") unless @poll.positive?
    # each worker has at most one free slot waiting, so sending never blocks
    @ready = Channel(Nil).new(Math.max(@workers, 1))
  end

  # The execution context the jobs run in. Unless one was given, created on first use, with a
  # thread per worker up to one per CPU: workers are fibers, so I/O-bound jobs don't need more.
  getter(context : Fiber::ExecutionContext) do
    Fiber::ExecutionContext::Parallel.new("jobs", Math.max(1, Math.min(@workers, System.cpu_count.to_i)))
  end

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

  # Wraps every run of every kind in the block, which runs the handler with `call.call`, e.g. to
  # time jobs or report their errors. The first registered wraps the others.
  #
  # The block sees what the handler raises, and what it raises itself counts like that: it may
  # raise `Snooze` instead of calling the handler, e.g. while a rate limit is reached.
  #
  # ```
  # runner.around do |job, context, call|
  #   started = Time.instant
  #   call.call
  #   Log.info { "job #{job.id} took #{started.elapsed}" }
  # end
  # ```
  def around(&block : Job, RunContext, Proc(Nil) ->) : self
    raise ArgumentError.new("the runner was started already") if @started
    @arounds << block
    self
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

  # Runs the due jobs of the handled kinds one after another in the calling fiber, until none is
  # due or *limit* ran, and returns how many ran. For specs, and for a process that only works off
  # what is due and exits, e.g. from cron. Not while the runner is started.
  #
  # *limit* bounds a job that snoozes without delay, which would be due again at once. A database
  # error while claiming is raised.
  def drain(limit : Int32 = 100) : Int32
    raise ArgumentError.new("the runner was started already") if @started
    kinds = self.kinds
    ran = 0
    while ran < limit && (job = claim(kinds, @clock.call))
      run(job)
      ran += 1
    end
    ran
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

  # Logs in the handler carry the job's id, kind and attempt.
  private def run(job : Job) : Nil
    context = RunContext.new
    @running_lock.synchronize do
      @running << context
      context.cancel if stopping?
    end
    finished = Channel(Nil).new
    spawn(name: "jobs.heartbeat.#{job.id}") { heartbeat(job, context, finished) }
    begin
      ::Log.with_context(job_id: job.id, job_kind: job.kind, attempt: job.attempt) do
        error = execute(job, context)
        finish(job, context, error)
      end
    ensure
      finished.close
      @running_lock.synchronize { @running.delete(context) }
    end
  end

  # Runs the handler of *job* inside the `#around` blocks, returns what it raised.
  private def execute(job : Job, context : RunContext) : Exception?
    handler = @handlers[job.kind]
    call = @arounds.reverse.reduce(-> { handler.call(job, context) }) do |inner, wrap|
      -> { wrap.call(job, context, inner) }
    end
    call.call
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

  # Extends the lease of *job* until *finished* closes. The run is cancelled once the lease is lost,
  # or has expired since extending it failed: then another worker may claim the job.
  private def heartbeat(job : Job, context : RunContext, finished : Channel(Nil)) : Nil
    lease_until = job.lease_until
    loop do
      select
      when finished.receive?
        break
      when timeout(@lease / 3)
        kept = true
        extended = @clock.call + @lease
        begin
          @connector.transaction { |connection| kept = @queue.extend(connection, job, extended) }
        rescue exception
          @log.error(exception: exception) { "could not extend the lease of job #{job.id}" }
          next if @clock.call < lease_until
          @log.warn { "job #{job.id} (#{job.kind}) lost its lease, it expired" }
          context.cancel
          break
        end
        lease_until = extended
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
