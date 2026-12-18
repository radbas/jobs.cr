# Handles time: enqueues the jobs of the stored schedules, see `Queue#schedule`, and deletes
# finished jobs by *retention*. A `Runner` runs the jobs. Without a scheduler, nothing does this;
# a process that runs from cron calls `#drain`.
#
# One fiber reads when the next schedule is due and sleeps until then, at most *poll*, so it picks
# up schedules that any process adds, changes or deletes while it runs. When a schedule is due, it
# moves the schedule's next time on and enqueues its job, both in one transaction. The move is
# fenced by the time it moves from, so a second process never enqueues the same time again, and
# since the next time is stored, a restart doesn't either.
#
# A time missed by more than *grace*, e.g. while no process ran, is skipped, unless the schedule
# catches up: then the first missed time is enqueued, once. Either way the schedule goes on from now.
#
# A schedule it can't enqueue, e.g. one a newer version stored or one in a time zone missing from
# the host, is logged and left as it is until *retry* has passed: a process that can read it
# enqueues it on time.
#
# Every *prune_every*, it deletes the finished jobs older than *retention* in short batches; `nil`
# keeps them all. Several schedulers may run at once.
#
# ```
# connector.transaction do |connection|
#   queue.schedule(connection, "cleanup", Radbas::Jobs::Interval.new(1.hour, 17.minutes), Cleanup.new)
# end
# scheduler = Radbas::Jobs::Scheduler.new(connector, queue)
# scheduler.start
# # …
# scheduler.stop
# ```
class Radbas::Jobs::Scheduler
  # How many due schedules one transaction enqueues at most.
  private BATCH = 100
  # How many jobs of a status one transaction deletes at most.
  private PRUNE_BATCH = 1000

  getter context : Fiber::ExecutionContext

  @stop = Channel(Nil).new
  @stopped = Channel(Nil).new
  @started = false
  # the schedules it couldn't enqueue, until when it leaves them alone; only one fiber uses it
  @parked = {} of String => Time
  # when it pruned last, `nil` while a backlog is left
  @pruned_at : Time? = nil

  def initialize(
    @connector : Connector,
    @queue : Queue,
    @poll : Time::Span = 1.second,
    @retry : Time::Span = 10.seconds,
    @grace : Time::Span = 1.minute,
    @retention : Retention? = Retention.new,
    @prune_every : Time::Span = 5.minutes,
    @log : ::Log = Jobs::Log,
    @context : Fiber::ExecutionContext = Fiber::ExecutionContext.current,
  )
    raise ArgumentError.new("the poll interval must be positive") unless @poll.positive?
    raise ArgumentError.new("the grace must not be negative") if @grace.negative?
  end

  def start : Nil
    raise ArgumentError.new("the scheduler was started already") if @started
    @started = true
    context.spawn(name: "jobs.scheduler") { run }
  end

  def stop : Nil
    return if !@started || @stop.closed?
    @stop.close
    @stopped.receive?
  end

  # Enqueues the jobs of the due schedules and prunes, in the calling fiber, then returns how many
  # jobs it enqueued. For specs, and for a process that runs from cron. Not while the scheduler is
  # started. A database error is raised.
  def drain : Int32
    raise ArgumentError.new("the scheduler was started already") if @started
    enqueued = 0
    loop do
      fired, added = fire_due(@queue.now)
      enqueued += added
      break if fired == 0
    end
    @pruned_at = nil
    while prune(@queue.now)
    end
    enqueued
  end

  private def run : Nil
    loop do
      wait = begin
        step
      rescue exception
        @log.error(exception: exception) { "could not enqueue the jobs of the schedules" }
        @retry
      end
      break unless pause(wait)
    end
  ensure
    @stopped.close
  end

  # Enqueues a batch of the due schedules' jobs, or prunes, and returns how long to sleep then.
  private def step : Time::Span
    now = @queue.now
    more = begin
      prune(now)
    rescue exception
      @log.error(exception: exception) { "could not prune the finished jobs" }
      # tries again after *retry*
      @pruned_at = now - @prune_every + @retry
      false
    end
    due = next_tick(now)
    return (more ? Time::Span.zero : @poll) unless due
    return (more ? Time::Span.zero : {due - now, @poll}.min) if due > now
    fire_due(now)
    Time::Span.zero
  end

  private def next_tick(now : Time) : Time?
    except = parked(now)
    due : Time? = nil
    @connector.read { |connection| due = @queue.next_tick(connection, except) }
    due
  end

  # The schedules left alone, after those whose time is up are let go.
  private def parked(now : Time) : Array(String)
    @parked.reject! { |_, until_at| until_at <= now }
    @parked.keys
  end

  # Handles a batch of due schedules in one transaction. Returns how many it handled, and how many
  # jobs it enqueued.
  private def fire_due(now : Time) : {Int32, Int32}
    except = parked(now)
    fired = 0
    enqueued = 0
    @connector.transaction do |connection|
      due = @queue.due_schedules(connection, now, except, BATCH)
      fired = due.size
      due.each { |info| enqueued += 1 if fire(connection, info, now) }
    end
    {fired, enqueued}
  end

  # Moves the schedule *info* past *now* and enqueues its job for its next time, unless that was
  # missed. Each schedule runs in a savepoint: one that fails is rolled back alone, logged, and
  # left alone until *retry* has passed. Returns whether it enqueued a job.
  private def fire(connection : Radbas::SQLite::Connection, info : ScheduleInfo, now : Time) : Bool
    at = info.next_at
    on_time = info.catch_up || now - at <= @grace
    connection.exec "SAVEPOINT radbas_jobs_fire"
    begin
      next_at = Schedule.next!(info.schedule, {at, now}.max)
      id = nil
      if @queue.advance(connection, info.name, at, next_at, on_time ? at : nil) && on_time
        id = @queue.enqueue_scheduled(connection, info, at)
        unless id
          @log.info { "skipped the time #{at} of the schedule #{info.name}: its job of an earlier time is active" }
        end
      elsif !on_time
        @log.info { "skipped the missed time #{at} of the schedule #{info.name}" }
      end
      connection.exec "RELEASE radbas_jobs_fire"
    rescue exception
      connection.exec "ROLLBACK TO radbas_jobs_fire"
      connection.exec "RELEASE radbas_jobs_fire"
      @log.error(exception: exception) { "could not enqueue the schedule #{info.name}: #{info.raw_schedule}" }
      @parked[info.name] = now + @retry
      return false
    end
    @log.debug { "enqueued job #{id} of the schedule #{info.name} for #{at}" } if id
    !id.nil?
  end

  # Deletes a batch of finished jobs of each status when *prune_every* has passed since the last
  # time, or a backlog is left. Returns whether a backlog is left.
  private def prune(now : Time) : Bool
    retention = @retention || return false
    pruned_at = @pruned_at
    return false if pruned_at && now - pruned_at < @prune_every
    more = false
    retention.ages.each do |status, age|
      deleted = 0_i64
      @connector.transaction { |connection| deleted = @queue.prune(connection, status, age, PRUNE_BATCH) }
      @log.debug { "deleted #{deleted} #{status.sql} jobs" } if deleted > 0
      more ||= deleted == PRUNE_BATCH
    end
    @pruned_at = more ? nil : now
    more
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
