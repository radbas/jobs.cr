# Enqueues jobs on a `Schedule`. A `Runner` runs them.
#
# One fiber sleeps until the next time of any entry and enqueues its job then, with the key
# `schedule:<name>:<Unix time>`. So a restart, or a second process with the same entries, never
# enqueues the same time twice. Times missed while no scheduler ran are skipped: it starts from
# now.
#
# ```
# scheduler = Radbas::Jobs::Scheduler.new(connector, queue)
# scheduler.every("cleanup", Radbas::Jobs::Interval.new(1.hour, 17.minutes), "cleanup")
# scheduler.start
# # …
# scheduler.stop
# ```
class Radbas::Jobs::Scheduler
  # A job enqueued on a schedule, see `#every`.
  record Entry,
    name : String,
    schedule : Schedule,
    kind : String,
    payload : JSON::Any,
    priority : Int32,
    max_attempts : Int32

  getter entries = [] of Entry
  @stop = Channel(Nil).new
  @stopped = Channel(Nil).new
  @started = false

  # After an error, the scheduler tries again after *retry*. *clock* is for specs.
  def initialize(
    @connector : Connector,
    @queue : Queue,
    @log : ::Log = Jobs::Log,
    @clock : Proc(Time) = -> { Time.utc },
    @retry : Time::Span = 10.seconds,
  )
  end

  # Enqueues a job of *kind* with *payload* at every time of *schedule*. *name* identifies the
  # entry in the jobs' keys, so it must be unique and stay the same across restarts.
  def every(
    name : String,
    schedule : Schedule,
    kind : String,
    payload : JSON::Any = JSON::Any.new({} of String => JSON::Any),
    priority : Int32 = 0,
    max_attempts : Int32 = 5,
  ) : self
    raise ArgumentError.new("the scheduler was started already") if @started
    raise ArgumentError.new("an entry #{name.inspect} exists already") if @entries.any?(&.name.== name)
    raise ArgumentError.new("max_attempts must be positive") unless max_attempts > 0
    @entries << Entry.new(name, schedule, kind, payload, priority, max_attempts)
    self
  end

  # Enqueues the typed job *payload* at every time of *schedule*, see `Payload`.
  def every(
    name : String,
    schedule : Schedule,
    payload : Payload,
    priority : Int32 = payload.class.job_priority,
    max_attempts : Int32 = payload.class.job_max_attempts,
  ) : self
    every(name, schedule, payload.class.job_kind, JSON.parse(payload.to_json), priority, max_attempts)
  end

  # Enqueues the job of the entry *name* for the time *at*. Returns its id, or `nil` if it was
  # enqueued already.
  def tick(name : String, at : Time) : Int64?
    entry = @entries.find(&.name.== name) || raise ArgumentError.new("no entry #{name.inspect}")
    id : Int64? = nil
    @connector.transaction do |connection|
      id = @queue.enqueue(
        connection,
        entry.kind,
        entry.payload,
        @clock.call,
        at,
        entry.priority,
        entry.max_attempts,
        key: "schedule:#{entry.name}:#{at.to_unix}",
      )
    end
    id
  end

  # Starts the fiber in *context*.
  def start(context : Fiber::ExecutionContext = Fiber::ExecutionContext.current) : Nil
    raise ArgumentError.new("the scheduler was started already") if @started
    @started = true
    return if @entries.empty?
    context.spawn(name: "jobs.scheduler") { run }
  end

  def stop : Nil
    return if !@started || @stop.closed?
    @stop.close
    @stopped.receive? unless @entries.empty?
  end

  private def run : Nil
    now = @clock.call
    times = @entries.map(&.schedule.next(now))
    loop do
      index = times.index!(times.min)
      at = times[index]
      wait = at - @clock.call
      if wait.positive?
        break unless pause(wait)
        next
      end
      entry = @entries[index]
      begin
        id = tick(entry.name, at)
        @log.debug { "enqueued job #{id} of the schedule #{entry.name} for #{at}" } if id
        times[index] = entry.schedule.next({at, @clock.call}.max)
      rescue exception
        @log.error(exception: exception) { "could not enqueue the job of the schedule #{entry.name}" }
        break unless pause(@retry)
      end
    end
  ensure
    @stopped.close
  end

  # Sleeps for *span*, `false` if stopped.
  private def pause(span : Time::Span) : Bool
    select
    when @stop.receive?
      false
    when timeout(span)
      true
    end
  end
end
