class Radbas::Jobs::Queue
  # The columns `read_schedule` reads.
  private SCHEDULE_COLUMNS = "name, json(schedule), kind, json(payload), priority, max_attempts, key, catch_up, " \
                             "next_at, last_at, created_at, updated_at"

  # Stores the schedule *name*: the job of *payload* at every time of *schedule*, which a
  # `Scheduler` enqueues. The job's kind and settings are the payload's, its key included: while
  # the job of an earlier time is active, a time is skipped, so runs don't overlap.
  #
  # Adds the schedule, or replaces the one with the same name. Its next time is the first of
  # *schedule* after now, unless *schedule* is the same as before: then it stays, so storing the
  # same schedule at every start moves nothing.
  #
  # A time the scheduler missed by more than its grace, e.g. while no process ran, is skipped. With
  # *catch_up*, the first missed time is enqueued late instead, once.
  #
  # Raises `ArgumentError` for a *schedule* that `Schedule.from_json` doesn't read back as it is.
  def schedule(
    transaction : Radbas::SQLite::Transaction,
    name : String,
    schedule : Schedule,
    payload : Payload,
    catch_up : Bool = false,
  ) : Nil
    max_attempts = payload.job_max_attempts
    raise ArgumentError.new("max_attempts must be positive") unless max_attempts > 0
    json = schedule.to_json
    unless (Schedule.from_json(json) rescue nil) == schedule
      raise ArgumentError.new("the schedule #{json} doesn't read back as it is")
    end
    now = self.now
    stamp = Jobs.format_time(now)
    # the right-hand sides read the row as it was
    sql = <<-SQL
      INSERT INTO #{@schedules} (
        name, schedule, kind, payload, priority, max_attempts, key, catch_up, next_at, created_at, updated_at
      )
      VALUES (?, jsonb(?), ?, jsonb(?), ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT (name) DO UPDATE SET
        next_at = CASE WHEN schedule = excluded.schedule THEN next_at ELSE excluded.next_at END,
        schedule = excluded.schedule, kind = excluded.kind, payload = excluded.payload, priority = excluded.priority,
        max_attempts = excluded.max_attempts, key = excluded.key, catch_up = excluded.catch_up,
        updated_at = excluded.updated_at
      SQL
    args = [
      name,
      json,
      payload.class.job_kind,
      payload.to_json,
      payload.job_priority,
      max_attempts,
      payload.job_key,
      catch_up ? 1 : 0,
      Jobs.format_time(Schedule.next!(schedule, now)),
      stamp,
      stamp,
    ] of Radbas::SQLite::Argument
    transaction.exec(sql, args: args)
  end

  # Deletes the schedule *name*. `false` if there is none. Its enqueued jobs stay.
  def unschedule(transaction : Radbas::SQLite::Transaction, name : String) : Bool
    transaction.exec("DELETE FROM #{@schedules} WHERE name = ?", name) == 1
  end

  # The schedule *name*, `nil` if there is none.
  def find_schedule(transaction : Radbas::SQLite::Transaction, name : String) : ScheduleInfo?
    sql = "SELECT #{SCHEDULE_COLUMNS} FROM #{@schedules} WHERE name = ?"
    transaction.query_one?(sql, name, &->read_schedule(Radbas::SQLite::Row))
  end

  # All schedules, by name.
  def schedules(transaction : Radbas::SQLite::Transaction) : Array(ScheduleInfo)
    sql = "SELECT #{SCHEDULE_COLUMNS} FROM #{@schedules} ORDER BY name"
    transaction.query_all(sql, &->read_schedule(Radbas::SQLite::Row))
  end

  # :nodoc:
  # When the next schedule is due, `nil` if there are none. Leaves out the schedules named in
  # *except*. Only reads.
  def next_tick(transaction : Radbas::SQLite::Transaction, except : Array(String)) : Time?
    # walks the index of next_at up to the first schedule not left out; an empty *except* still
    # binds, so it is one statement
    sql = <<-SQL
      SELECT next_at FROM #{@schedules}
      WHERE name NOT IN (SELECT value FROM json_each(?))
      ORDER BY next_at LIMIT 1
      SQL
    transaction.query_one?(sql, except.to_json, as: String).try { |value| Jobs.parse_time(value) }
  end

  # :nodoc:
  # Up to *limit* schedules whose next time has come by *now*, the earliest first. Leaves out the
  # schedules named in *except*.
  def due_schedules(transaction : Radbas::SQLite::Transaction, now : Time, except : Array(String), limit : Int32) : Array(ScheduleInfo)
    sql = <<-SQL
      SELECT #{SCHEDULE_COLUMNS} FROM #{@schedules}
      WHERE next_at <= ? AND name NOT IN (SELECT value FROM json_each(?))
      ORDER BY next_at, name LIMIT ?
      SQL
    transaction.query_all(sql, Jobs.format_time(now), except.to_json, limit, &->read_schedule(Radbas::SQLite::Row))
  end

  # :nodoc:
  # Moves the next time of the schedule *name* from *at* to *next_at*, and records *last_at* as
  # the last time enqueued unless it is `nil`. `false` means its next time isn't *at* anymore:
  # another process handled that time, or the schedule changed.
  def advance(transaction : Radbas::SQLite::Transaction, name : String, at : Time, next_at : Time, last_at : Time?) : Bool
    sql = <<-SQL
      UPDATE #{@schedules} SET next_at = ?, last_at = coalesce(?, last_at)
      WHERE name = ? AND next_at = ?
      SQL
    args = [Jobs.format_time(next_at), last_at.try { |time| Jobs.format_time(time) }, name, Jobs.format_time(at)]
    transaction.exec(sql, args: args) == 1
  end

  # :nodoc:
  # Enqueues the job of *schedule* for the time *at*. Returns its id, or `nil` if an active job has
  # its key.
  def enqueue_scheduled(transaction : Radbas::SQLite::Transaction, schedule : ScheduleInfo, at : Time) : Int64?
    insert(
      transaction,
      schedule.kind,
      schedule.raw_payload,
      at,
      schedule.priority,
      schedule.max_attempts,
      schedule.key,
    )
  end

  private def read_schedule(row : Radbas::SQLite::Row) : ScheduleInfo
    ScheduleInfo.new(
      name: row.read(String),
      raw_schedule: row.read(String),
      kind: row.read(String),
      raw_payload: row.read(String),
      priority: row.read(Int64).to_i32,
      max_attempts: row.read(Int64).to_i32,
      key: row.read(String?),
      catch_up: row.read(Int64) == 1,
      next_at: Jobs.parse_time(row.read(String)),
      last_at: row.read(String?).try { |value| Jobs.parse_time(value) },
      created_at: Jobs.parse_time(row.read(String)),
      updated_at: Jobs.parse_time(row.read(String)),
    )
  end
end
