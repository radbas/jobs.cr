# Enqueues the jobs of the stored schedules, see `Queue#schedule`. A `Runner` runs them.
#
# One fiber reads when the next schedule is due and sleeps until then, at most *poll*, so it picks
# up schedules that any process adds, changes or deletes while it runs. When a schedule is due, it
# moves the schedule's next time on and enqueues its job, both in one transaction, with the key
# `schedule:<name>:<Unix time>`. The move is fenced by the time it moves from, so a second process
# never enqueues the same time again, and since the next time is stored, a restart doesn't either.
#
# A time missed by more than *grace*, e.g. while no process ran, is skipped, unless the schedule
# catches up: then the first missed time is enqueued, once. Either way the schedule goes on from now.
#
# A schedule this scheduler can't read, or whose `Schedule#next` breaks its contract, is logged and
# left as it is until *retry* has passed: a process that can read it enqueues it on time.
#
# ```
# connector.transaction do |connection|
#   queue.schedule(connection, "cleanup", Radbas::Jobs::Interval.new(1.hour, 17.minutes), "cleanup")
# end
# scheduler = Radbas::Jobs::Scheduler.new(connector, queue)
# scheduler.start
# # …
# scheduler.stop
# ```
class Radbas::Jobs::Scheduler
  @stop = Channel(Nil).new
  @stopped = Channel(Nil).new
  @started = false
  # the schedules it couldn't read, until when it leaves them alone; only its fiber uses it
  @unreadable = {} of String => Time

  # After an error, the scheduler tries again after *retry*; a stored schedule that *parse* can't
  # read is tried again then, too. *parse* reads the stored form of a schedule, see
  # `Schedule#spec`: pass one of your own for schedules of your own, which falls back to
  # `Schedule.parse` for the others. *clock* is for specs.
  def initialize(
    @connector : Connector,
    @queue : Queue,
    @log : ::Log = Jobs::Log,
    @clock : Proc(Time) = -> { Time.utc },
    @retry : Time::Span = 10.seconds,
    @poll : Time::Span = 1.second,
    @grace : Time::Span = 1.minute,
    @parse : Proc(String, Schedule) = ->(spec : String) : Schedule { Schedule.parse(spec) },
  )
    raise ArgumentError.new("the poll interval must be positive") unless @poll.positive?
    raise ArgumentError.new("the grace must not be negative") if @grace.negative?
  end

  # Starts the fiber in *context*.
  def start(context : Fiber::ExecutionContext = Fiber::ExecutionContext.current) : Nil
    raise ArgumentError.new("the scheduler was started already") if @started
    @started = true
    context.spawn(name: "jobs.scheduler") { run }
  end

  def stop : Nil
    return if !@started || @stop.closed?
    @stop.close
    @stopped.receive?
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

  # Enqueues the due schedules' jobs, returns how long to sleep then.
  #
  # A transaction handles at most a batch of due schedules, so it holds the write lock briefly; the
  # next batch follows at once.
  private def step : Time::Span
    now = @clock.call
    @unreadable.reject! { |_, retry_at| retry_at <= now }
    except = @unreadable.keys
    due = next_tick(except)
    return @poll unless due
    return {due - now, @poll}.min if due > now
    @connector.transaction do |connection|
      @queue.due_schedules(connection, now, except).each { |schedule| fire(connection, schedule, now) }
    end
    Time::Span.zero
  end

  private def next_tick(except : Array(String)) : Time?
    due : Time? = nil
    @connector.read { |connection| due = @queue.next_tick(connection, except) }
    due
  end

  # Moves *schedule* past *now* and enqueues its job for its next time, unless that was missed. A
  # schedule it can't read stays as it is, and is left alone until *retry* has passed.
  private def fire(connection : DB::Connection, schedule : ScheduleInfo, now : Time) : Nil
    at = schedule.next_at
    next_at = begin
      Schedule.next!(@parse.call(schedule.spec), {at, now}.max)
    rescue exception
      @log.error(exception: exception) { "could not read the schedule #{schedule.name}: #{schedule.spec}" }
      @unreadable[schedule.name] = now + @retry
      return
    end
    on_time = schedule.catch_up || now - at <= @grace
    return unless @queue.advance(connection, schedule.name, at, next_at, on_time ? at : nil)
    if on_time
      id = @queue.tick(connection, schedule, at, now)
      @log.debug { "enqueued job #{id} of the schedule #{schedule.name} for #{at}" } if id
    else
      @log.info { "skipped the missed time #{at} of the schedule #{schedule.name}" }
    end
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
