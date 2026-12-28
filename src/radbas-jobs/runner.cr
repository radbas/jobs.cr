require "wait_group"

# Claims jobs and runs them with *workers* fibers in an execution context, by default the one that
# creates the runner.
#
# One dispatcher fiber claims a job only while a worker is free, and hands it over. While nothing
# is due it reads when the next job will be, and sleeps until then, at most *poll*: an idle runner
# costs one read per *poll*, not a write per worker. `#notify` wakes it early, e.g. after a job was
# enqueued.
#
# A job runs outside of any transaction. While it runs, its lease is extended every third of
# *lease*; once that fails, because another worker took the job over or it was cancelled, the run
# is cancelled. The runner records the job's end, and a database error never stops it: it logs the
# error and tries again.
#
# How a run ends:
# * the handler returns: the job `succeeded`
# * it raises `Discard`: the job is `dead`
# * it raises `Snooze`: the job runs again after its delay, without using up an attempt
# * it raises while the run is cancelled: the job runs again, without using up an attempt
# * it raises anything else: the job runs again after its type's backoff, or is `dead` after its
#   last attempt
#
# ```
# runner = Radbas::Jobs::Runner.new(connector, queue, workers: 4)
# runner.handle(SendMail) { |mail, job| deliver(mail.to) }
# runner.start
# # …
# runner.stop
# ```
class Radbas::Jobs::Runner
  # What runs the jobs of a kind.
  private record Registration, run : Proc(Job, Nil), backoff : Backoff

  getter workers : Int32
  getter lease : Time::Span
  getter poll : Time::Span
  # The execution context the jobs run in. Workers are fibers, so I/O-bound jobs share its threads
  # well; a CPU-bound job holds a thread until it yields, so give those a `Parallel` context.
  getter context : Fiber::ExecutionContext

  @registrations = {} of String => Registration
  @arounds = [] of Job, Proc(Nil) -> Nil
  @running = Set(Job).new
  @running_lock = Mutex.new
  @ready : Channel(Nil)
  @jobs = Channel(Job).new
  @wake = Channel(Nil).new(1)
  @stopping = Atomic(Bool).new(false)
  @started = false
  @done = WaitGroup.new

  # Several runners, and the scheduler, may share one *context*. Starting requires *workers* to be
  # positive; `#drain` needs none.
  def initialize(
    @connector : Connector,
    @queue : Queue,
    @workers : Int32,
    @lease : Time::Span = 60.seconds,
    @poll : Time::Span = 1.second,
    @log : ::Log = Jobs::Log,
    @context : Fiber::ExecutionContext = Fiber::ExecutionContext.current,
  )
    raise ArgumentError.new("the lease must be positive") unless @lease.positive?
    raise ArgumentError.new("the poll interval must be positive") unless @poll.positive?
    # each worker has at most one free slot waiting, so sending never blocks
    @ready = Channel(Nil).new(Math.max(@workers, 1))
  end

  # Runs the jobs of *type*, a `Payload`, with the block. Jobs of kinds without a handler aren't
  # claimed: they wait for a runner that handles them. A payload that isn't a *type* is discarded,
  # since retrying won't change it.
  #
  # ```
  # runner.handle(SendMail) { |mail, job| deliver(mail.to) }
  # ```
  def handle(type : T.class, &block : T, Job ->) : self forall T
    raise ArgumentError.new("the runner was started already") if @started
    kind = type.job_kind
    raise ArgumentError.new("the kind #{kind} has a handler already") if @registrations.has_key?(kind)
    run = ->(job : Job) do
      payload = begin
        T.from_json(job.raw_payload)
      rescue exception : JSON::ParseException
        raise Discard.new("the payload isn't a #{T}: #{exception.message}")
      end
      block.call(payload, job)
      nil
    end
    @registrations[kind] = Registration.new(run, type.job_backoff)
    self
  end

  # Wraps every run in the block, which runs the handler with `call.call`, e.g. to time jobs or
  # report their errors. The first registered wraps the others.
  #
  # The block sees what the handler raises, and what it raises itself counts like that: it may
  # raise `Snooze` instead of calling the handler, e.g. while a rate limit is reached.
  #
  # ```
  # runner.around do |job, call|
  #   started = Time.instant
  #   call.call
  #   Log.info { "job #{job.id} took #{started.elapsed}" }
  # end
  # ```
  def around(&block : Job, Proc(Nil) ->) : self
    raise ArgumentError.new("the runner was started already") if @started
    @arounds << block
    self
  end

  # The kinds that have a handler.
  def kinds : Array(String)
    @registrations.keys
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

  # Runs the due jobs one after another in the calling fiber, until none is due or *limit* ran,
  # and returns how many ran. For specs, and for a process that only works off what is due and
  # exits, e.g. from cron. Not while the runner is started.
  #
  # *limit* bounds a job that snoozes without delay, which would be due again at once. A database
  # error while claiming is raised.
  def drain(limit : Int32 = 100) : Int32
    raise ArgumentError.new("the runner was started already") if @started
    kinds = self.kinds
    ran = 0
    while ran < limit && (job = claim(kinds))
      run(job)
      ran += 1
    end
    ran
  end

  # Wakes the runner to look for a due job now. Call it after the transaction that enqueued the
  # job committed.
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
    @running_lock.synchronize { @running.each(&.stop) }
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
        now = @queue.now
        due = next_due(kinds)
        if due && due <= now
          job = claim(kinds)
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
    @connector.read { |transaction| due = @queue.next_due(transaction, kinds) }
    due
  end

  private def claim(kinds : Array(String)) : Job?
    job : Job? = nil
    @connector.transaction { |transaction| job = @queue.claim(transaction, kinds, @lease) }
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
    @running_lock.synchronize do
      @running << job
      job.stop if stopping?
    end
    # claimed while the runner stopped: put it back without running it
    return finish(job, Cancelled.new("the runner stopped")) if job.cancelled?
    finished = Channel(Nil).new
    spawn(name: "jobs.heartbeat.#{job.id}") { heartbeat(job, finished) }
    begin
      ::Log.with_context(job_id: job.id, job_kind: job.kind, attempt: job.attempt) do
        finish(job, execute(job))
      end
    ensure
      finished.close
    end
  ensure
    @running_lock.synchronize { @running.delete(job) }
  end

  # Runs the handler of *job* inside the `#around` blocks, returns what it raised.
  private def execute(job : Job) : Exception?
    registration = @registrations[job.kind]
    call = @arounds.reverse.reduce(-> { registration.run.call(job) }) do |inner, wrap|
      -> { wrap.call(job, inner) }
    end
    call.call
    nil
  rescue exception
    if exception.is_a?(Snooze) || job.cancelled?
      @log.debug { "job #{job.id} (#{job.kind}) stopped early: #{exception.message}" }
    else
      @log.warn(exception: exception) do
        "job #{job.id} (#{job.kind}) failed on attempt #{job.attempt} of #{job.max_attempts}"
      end
    end
    exception
  end

  # Extends the lease of *job* until *finished* closes. The run is cancelled once the lease is lost,
  # or has expired since extending it failed: then another worker may claim the job.
  private def heartbeat(job : Job, finished : Channel(Nil)) : Nil
    lease_until = job.lease_until
    loop do
      select
      when finished.receive?
        break
      when timeout(@lease / 3)
        kept = true
        extended = @queue.now + @lease
        begin
          @connector.transaction { |transaction| kept = @queue.extend(transaction, job, @lease) }
        rescue exception
          @log.error(exception: exception) { "could not extend the lease of job #{job.id}" }
          next if @queue.now < lease_until
          @log.warn { "job #{job.id} (#{job.kind}) lost its lease, it expired" }
          job.lose
          break
        end
        if kept
          lease_until = extended
          next
        end
        # `Job#complete` ended it
        break if job.completed?
        @log.warn { "job #{job.id} (#{job.kind}) lost its lease or was cancelled" }
        job.lose
        break
      end
    end
  end

  # Records the end of *job*, retrying after database errors until the lease is lost; then the job
  # runs again once the lease expires.
  private def finish(job : Job, error : Exception?) : Nil
    loop do
      kept = false
      begin
        @connector.transaction { |transaction| kept = record_end(transaction, job, error) }
      rescue exception
        @log.error(exception: exception) { "could not record the end of job #{job.id}" }
        break if job.lost?
        sleep @poll
        next
      end
      unless kept || job.completed?
        @log.warn { "job #{job.id} (#{job.kind}) lost its lease or was cancelled, its end isn't recorded" }
      end
      break
    end
  end

  # A cancelled run is put back as it was, whatever the handler raised: if the lease was lost, the
  # fence keeps it from being recorded anyway.
  private def record_end(transaction : Radbas::SQLite::Transaction, job : Job, error : Exception?) : Bool
    case error
    when nil
      @queue.succeed(transaction, job)
    when Discard
      @queue.discard(transaction, job, describe(error))
    when Snooze
      @queue.snooze(transaction, job, error.delay)
    else
      if job.cancelled?
        @queue.snooze(transaction, job, Time::Span.zero)
      else
        @queue.fail(transaction, job, describe(error), @registrations[job.kind].backoff.delay(job.attempt))
      end
    end
  end

  private def describe(error : Exception) : String
    "#{error.message} (#{error.class})"
  end
end
