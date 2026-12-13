# The jobs table and its schedules table, read and written on a connection the caller hands in.
#
# No method starts a transaction: each runs inside the caller's, so a job can be enqueued in the
# same transaction as the write that causes it. Writes need a write transaction; in SQLite, start
# it with `BEGIN IMMEDIATE` (see `DatabaseConnector`).
#
# A job is `queued`, then `running` while a worker holds its lease, and ends `succeeded` or `dead`.
# In between it may be `failed`: an attempt failed and a retry is scheduled at `run_at`. A job
# whose lease expired, e.g. because its worker crashed, is claimed again, or is `dead` if that was
# its last attempt. A job cancelled before it ran is `cancelled`. See `Status`.
#
# A schedule is a stored job template: a `Scheduler` enqueues its job at every time of its
# `Schedule`. See `#schedule`.
class Radbas::Jobs::Queue
  getter table : String
  getter backoff : Backoff

  # The columns `read_info` reads.
  private INFO_COLUMNS = "id, kind, json(payload), status, priority, run_at, attempts, max_attempts, lease_until, " \
                         "key, key_scope, last_error, created_at, updated_at, finished_at"

  # The columns `read_schedule` reads.
  private SCHEDULE_COLUMNS = "name, json(schedule), kind, json(payload), priority, max_attempts, catch_up, next_at, last_at, " \
                             "created_at, updated_at"

  def initialize(@table : String = "jobs", @backoff : Backoff = Backoff.new)
    Jobs.check_table(@table)
    @schedules = "#{@table}_schedules"
  end

  # Adds a job of *kind* with *payload*, due at *run_at*. Jobs run by *priority*, highest first,
  # then by `run_at`. Returns its id, or `nil` if a job with *key* keeps it out: while that job is
  # active, or with `Unique::UntilPruned` until it is pruned.
  def enqueue(
    connection : DB::Connection,
    kind : String,
    payload : JSON::Any,
    now : Time = Time.utc,
    run_at : Time = now,
    priority : Int32 = 0,
    max_attempts : Int32 = 5,
    key : String? = nil,
    unique : Unique = Unique::WhileActive,
  ) : Int64?
    insert(connection, kind, payload.to_json, now, run_at, priority, max_attempts, key, unique)
  end

  # Adds a typed job, see `Payload`. Its type sets the kind and the defaults, the key included.
  def enqueue(
    connection : DB::Connection,
    payload : Payload,
    now : Time = Time.utc,
    run_at : Time = now,
    priority : Int32 = payload.class.job_priority,
    max_attempts : Int32 = payload.class.job_max_attempts,
    key : String? = payload.job_key,
    unique : Unique = payload.class.job_unique,
  ) : Int64?
    insert(connection, payload.class.job_kind, payload.to_json, now, run_at, priority, max_attempts, key, unique)
  end

  # Claims the next due job of one of *kinds* for *lease*: a `queued` or `failed` job whose
  # `run_at` has come, or a `running` one whose lease expired. Jobs of other kinds wait.
  #
  # Expired leases on their last attempt end `dead` first.
  def claim(connection : DB::Connection, now : Time, lease : Time::Span, kinds : Array(String)) : Job?
    return if kinds.empty?
    stamp = Jobs.format_time(now)
    json_kinds = kinds.to_json
    sql = expire_sql
    connection.exec(sql, stamp, stamp, stamp, json_kinds)
    sql = claim_sql
    args = [Jobs.format_time(now + lease), stamp, json_kinds, stamp, json_kinds, stamp]
    connection.query_one?(sql, args: args, &->read_job(DB::ResultSet))
  end

  # Extends the lease of *job* to *lease_until*. `false` means the lease was lost: another worker
  # claimed the job after it expired.
  def extend(connection : DB::Connection, job : Job, until lease_until : Time) : Bool
    fenced(connection, job, "lease_until = ?", Jobs.format_time(lease_until))
  end

  # Records that *job* succeeded. `false` means the lease was lost, see `#extend`.
  def succeed(connection : DB::Connection, job : Job, now : Time) : Bool
    stamp = Jobs.format_time(now)
    fenced(connection, job, "status = 'succeeded', lease_until = NULL, updated_at = ?, finished_at = ?", stamp, stamp)
  end

  # Records that *job* failed with *error*: it runs again after *backoff*, or is `dead` after its
  # last attempt. `false` means the lease was lost, see `#extend`.
  def fail(connection : DB::Connection, job : Job, error : String, now : Time, backoff : Backoff = @backoff) : Bool
    return discard(connection, job, error, now) if job.last_attempt?
    run_at = Jobs.format_time(now + backoff.delay(job.attempt))
    fenced(
      connection,
      job,
      "status = 'failed', run_at = ?, lease_until = NULL, last_error = ?, updated_at = ?",
      run_at,
      error,
      Jobs.format_time(now),
    )
  end

  # Records that *job* failed with *error* for good: it is `dead`, whatever attempts are left.
  # `false` means the lease was lost, see `#extend`.
  def discard(connection : DB::Connection, job : Job, error : String, now : Time) : Bool
    stamp = Jobs.format_time(now)
    fenced(
      connection,
      job,
      "status = 'dead', lease_until = NULL, last_error = ?, updated_at = ?, finished_at = ?",
      error,
      stamp,
      stamp,
    )
  end

  # Puts *job* back to run at *run_at* without using up an attempt. `false` means the lease was
  # lost, see `#extend`.
  def snooze(connection : DB::Connection, job : Job, run_at : Time, now : Time) : Bool
    fenced(
      connection,
      job,
      "status = 'queued', run_at = ?, lease_until = NULL, attempts = attempts - 1, updated_at = ?",
      Jobs.format_time(run_at),
      Jobs.format_time(now),
    )
  end

  # When the next job of one of *kinds* is due: the earliest `run_at` of the waiting jobs or
  # `lease_until` of the running ones, `nil` if there are none. Only reads, so idle workers can
  # poll without a write transaction.
  def next_due(connection : DB::Connection, kinds : Array(String)) : Time?
    return if kinds.empty?
    json_kinds = kinds.to_json
    sql = next_due_sql
    due = connection.scalar(sql, json_kinds, json_kinds)
    due.as?(String).try { |value| Jobs.parse_time(value) }
  end

  # Deletes the jobs that `succeeded`, are `dead` or `cancelled` and finished before
  # *finished_before*, which frees their keys. Returns how many there were.
  #
  # With *limit*, deletes at most that many, so a large backlog can be pruned in batches of short
  # transactions instead of one that holds the write lock throughout.
  def prune(connection : DB::Connection, finished_before : Time, limit : Int32? = nil) : Int64
    finished = "status IN ('succeeded', 'dead', 'cancelled') AND finished_at < ?"
    stamp = Jobs.format_time(finished_before)
    unless limit
      sql = "DELETE FROM #{@table} WHERE #{finished}"
      return connection.exec(sql, stamp).rows_affected
    end
    raise ArgumentError.new("the limit must be positive") unless limit > 0
    sql = "DELETE FROM #{@table} WHERE id IN (SELECT id FROM #{@table} WHERE #{finished} LIMIT ?)"
    connection.exec(sql, stamp, limit).rows_affected
  end

  # The job *id*, `nil` if there is none.
  def find(connection : DB::Connection, id : Int64) : JobInfo?
    connection.query_one? "SELECT #{INFO_COLUMNS} FROM #{@table} WHERE id = ?", id, &->read_info(DB::ResultSet)
  end

  # Up to *limit* jobs, newest first, with *status* and of *kind* if given. For the next page,
  # pass the id of the last job as *before_id*.
  def list(
    connection : DB::Connection,
    status : Status? = nil,
    kind : String? = nil,
    limit : Int32 = 100,
    before_id : Int64? = nil,
  ) : Array(JobInfo)
    conditions = [] of String
    args = [] of DB::Any
    if status
      conditions << "status = ?"
      args << status.sql
    end
    if kind
      conditions << "kind = ?"
      args << kind
    end
    if before_id
      conditions << "id < ?"
      args << before_id
    end
    where = conditions.empty? ? "" : "WHERE #{conditions.join(" AND ")}"
    args << limit
    sql = "SELECT #{INFO_COLUMNS} FROM #{@table} #{where} ORDER BY id DESC LIMIT ?"
    connection.query_all(sql, args: args, &->read_info(DB::ResultSet))
  end

  # How many jobs there are of each kind and status, those with none left out.
  def counts(connection : DB::Connection) : Array(Count)
    sql = "SELECT kind, status, count(*) FROM #{@table} GROUP BY kind, status ORDER BY kind, status"
    connection.query_all(sql) do |result_set|
      Count.new(result_set.read(String), Status.from_sql(result_set.read(String)), result_set.read(Int64))
    end
  end

  # Runs the job *id* again at *now*: a `dead`, `failed` or `cancelled` job is `queued`, with at
  # least one attempt left. `false` if there is no such job, or if a job with the same
  # `Unique::WhileActive` key is active.
  def retry(connection : DB::Connection, id : Int64, now : Time = Time.utc) : Bool
    stamp = Jobs.format_time(now)
    sql = <<-SQL
      UPDATE OR IGNORE #{@table}
      SET status = 'queued', run_at = ?, max_attempts = max(max_attempts, attempts + 1), lease_until = NULL,
        finished_at = NULL, updated_at = ?
      WHERE id = ? AND status IN ('dead', 'failed', 'cancelled')
      SQL
    connection.exec(sql, stamp, stamp, id).rows_affected == 1
  end

  # Cancels the job *id* if it is `queued` or `failed`. `false` otherwise: a running job can't be
  # cancelled from here, its handler decides.
  def cancel(connection : DB::Connection, id : Int64, now : Time = Time.utc) : Bool
    stamp = Jobs.format_time(now)
    sql = <<-SQL
      UPDATE #{@table} SET status = 'cancelled', finished_at = ?, updated_at = ?
      WHERE id = ? AND status IN ('queued', 'failed')
      SQL
    connection.exec(sql, stamp, stamp, id).rows_affected == 1
  end

  # Stores the schedule *name*: a job of *kind* with *payload* at every time of *schedule*, which
  # a `Scheduler` enqueues. *name* is in the jobs' keys, `schedule:<name>:<Unix time>`. Raises
  # `ArgumentError` for a *schedule* that `Schedule.from_json` doesn't read back as it is.
  #
  # Adds the schedule, or replaces the one with the same name. Its next time is the first of
  # *schedule* after *now*, unless *schedule* is the same as before: then it stays, so storing the
  # same schedule at every start moves nothing.
  #
  # A time the scheduler missed by more than its grace, e.g. while no process ran, is skipped. With
  # *catch_up*, the first missed time is enqueued late instead, once.
  def schedule(
    connection : DB::Connection,
    name : String,
    schedule : Schedule,
    kind : String,
    payload : JSON::Any = JSON::Any.new({} of String => JSON::Any),
    now : Time = Time.utc,
    priority : Int32 = 0,
    max_attempts : Int32 = 5,
    catch_up : Bool = false,
  ) : Nil
    store_schedule(connection, name, schedule, kind, payload.to_json, now, priority, max_attempts, catch_up)
  end

  # Stores the schedule *name* of a typed job, see `Payload`. Its type sets the kind and the
  # defaults; the key is the schedule's.
  def schedule(
    connection : DB::Connection,
    name : String,
    schedule : Schedule,
    payload : Payload,
    now : Time = Time.utc,
    priority : Int32 = payload.class.job_priority,
    max_attempts : Int32 = payload.class.job_max_attempts,
    catch_up : Bool = false,
  ) : Nil
    store_schedule(
      connection,
      name,
      schedule,
      payload.class.job_kind,
      payload.to_json,
      now,
      priority,
      max_attempts,
      catch_up,
    )
  end

  # Deletes the schedule *name*. `false` if there is none. Its enqueued jobs stay.
  def unschedule(connection : DB::Connection, name : String) : Bool
    connection.exec("DELETE FROM #{@schedules} WHERE name = ?", name).rows_affected == 1
  end

  # The schedule *name*, `nil` if there is none.
  def find_schedule(connection : DB::Connection, name : String) : ScheduleInfo?
    sql = "SELECT #{SCHEDULE_COLUMNS} FROM #{@schedules} WHERE name = ?"
    connection.query_one?(sql, name, &->read_schedule(DB::ResultSet))
  end

  # All schedules, by name.
  def schedules(connection : DB::Connection) : Array(ScheduleInfo)
    sql = "SELECT #{SCHEDULE_COLUMNS} FROM #{@schedules} ORDER BY name"
    connection.query_all(sql, &->read_schedule(DB::ResultSet))
  end

  # When the next schedule is due, `nil` if there are none. Leaves out the schedules named in
  # *except*. Only reads.
  def next_tick(connection : DB::Connection, except : Array(String) = [] of String) : Time?
    # walks the index of next_at up to the first schedule not left out; an empty *except* still
    # binds, so it is one statement
    sql = <<-SQL
      SELECT next_at FROM #{@schedules}
      WHERE name NOT IN (SELECT value FROM json_each(?))
      ORDER BY next_at LIMIT 1
      SQL
    connection.query_one?(sql, except.to_json, as: String).try { |value| Jobs.parse_time(value) }
  end

  # Up to *limit* schedules whose next time has come by *now*, the earliest first. Leaves out the
  # schedules named in *except*.
  def due_schedules(
    connection : DB::Connection,
    now : Time,
    except : Array(String) = [] of String,
    limit : Int32 = 100,
  ) : Array(ScheduleInfo)
    sql = <<-SQL
      SELECT #{SCHEDULE_COLUMNS} FROM #{@schedules}
      WHERE next_at <= ? AND name NOT IN (SELECT value FROM json_each(?))
      ORDER BY next_at, name LIMIT ?
      SQL
    connection.query_all(sql, Jobs.format_time(now), except.to_json, limit, &->read_schedule(DB::ResultSet))
  end

  # Moves the next time of the schedule *name* from *at* to *next_at*, and records *last_at* as
  # the last time enqueued unless it is `nil`. `false` means its next time isn't *at* anymore:
  # another process handled that time, or the schedule changed.
  def advance(
    connection : DB::Connection,
    name : String,
    from at : Time,
    to next_at : Time,
    last_at : Time? = nil,
  ) : Bool
    sql = <<-SQL
      UPDATE #{@schedules} SET next_at = ?, last_at = coalesce(?, last_at)
      WHERE name = ? AND next_at = ?
      SQL
    args = [Jobs.format_time(next_at), last_at.try { |time| Jobs.format_time(time) }, name, Jobs.format_time(at)]
    connection.exec(sql, args: args).rows_affected == 1
  end

  # Enqueues the job of *schedule* for the time *at*, with the key `schedule:<name>:<Unix time>`,
  # and leaves its next time as it is, e.g. to run a time again by hand. Returns the job's id, or
  # `nil` if that time was enqueued already and its job isn't pruned yet.
  def tick(connection : DB::Connection, schedule : ScheduleInfo, at : Time, now : Time = Time.utc) : Int64?
    insert(
      connection,
      schedule.kind,
      schedule.raw_payload,
      now,
      at,
      schedule.priority,
      schedule.max_attempts,
      "schedule:#{schedule.name}:#{at.to_unix}",
      Unique::UntilPruned,
    )
  end

  # :ditto:
  def tick(connection : DB::Connection, name : String, at : Time, now : Time = Time.utc) : Int64?
    schedule = find_schedule(connection, name) || raise ArgumentError.new("no schedule #{name.inspect}")
    tick(connection, schedule, at, now)
  end

  private def insert(
    connection : DB::Connection,
    kind : String,
    payload : String,
    now : Time,
    run_at : Time,
    priority : Int32,
    max_attempts : Int32,
    key : String?,
    unique : Unique,
  ) : Int64?
    raise ArgumentError.new("max_attempts must be positive") unless max_attempts > 0
    stamp = Jobs.format_time(now)
    # no conflict target: it would have to repeat the key index's condition
    sql = <<-SQL
      INSERT INTO #{@table} (kind, payload, status, priority, run_at, max_attempts, key, key_scope, created_at, updated_at)
      VALUES (?, jsonb(?), 'queued', ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT DO NOTHING
      RETURNING id
      SQL
    args = [kind, payload, priority, Jobs.format_time(run_at), max_attempts, key, unique.sql, stamp, stamp] of DB::Any
    connection.query_one?(sql, args: args, as: Int64)
  end

  private def store_schedule(
    connection : DB::Connection,
    name : String,
    schedule : Schedule,
    kind : String,
    payload : String,
    now : Time,
    priority : Int32,
    max_attempts : Int32,
    catch_up : Bool,
  ) : Nil
    raise ArgumentError.new("max_attempts must be positive") unless max_attempts > 0
    json = schedule.to_json
    unless (Schedule.from_json(json) rescue nil) == schedule
      raise ArgumentError.new("the schedule #{json} doesn't read back as it is")
    end
    stamp = Jobs.format_time(now)
    # the right-hand sides read the row as it was
    sql = <<-SQL
      INSERT INTO #{@schedules} (name, schedule, kind, payload, priority, max_attempts, catch_up, next_at, created_at, updated_at)
      VALUES (?, jsonb(?), ?, jsonb(?), ?, ?, ?, ?, ?, ?)
      ON CONFLICT (name) DO UPDATE SET
        next_at = CASE WHEN schedule = excluded.schedule THEN next_at ELSE excluded.next_at END,
        schedule = excluded.schedule, kind = excluded.kind, payload = excluded.payload, priority = excluded.priority,
        max_attempts = excluded.max_attempts, catch_up = excluded.catch_up, updated_at = excluded.updated_at
      SQL
    args = [
      name,
      json,
      kind,
      payload,
      priority,
      max_attempts,
      catch_up ? 1 : 0,
      Jobs.format_time(Schedule.next!(schedule, now)),
      stamp,
      stamp,
    ] of DB::Any
    connection.exec(sql, args: args)
  end

  # :nodoc:
  # Ends the expired leases on their last attempt. Takes the time thrice, then the kinds as a JSON
  # array.
  def expire_sql : String
    <<-SQL
      UPDATE #{@table}
      SET status = 'dead', lease_until = NULL, last_error = 'lease expired', updated_at = ?, finished_at = ?
      WHERE status = 'running' AND lease_until <= ? AND attempts >= max_attempts
        AND kind IN (SELECT value FROM json_each(?))
      SQL
  end

  # :nodoc:
  # Claims the next due job. Takes the new lease, the time, then the kinds as a JSON array and the
  # time twice.
  #
  # Each kind's next job is the first entry of the kind in an index: one seek per kind, whatever
  # backlog other kinds have, and the best of those wins.
  def claim_sql : String
    <<-SQL
      UPDATE #{@table}
      SET status = 'running', attempts = attempts + 1, claims = claims + 1, lease_until = ?, updated_at = ?,
        last_error = CASE WHEN status = 'running' THEN 'lease expired' ELSE last_error END
      WHERE id = (
        SELECT id FROM (
          SELECT j.id, j.priority, j.run_at FROM json_each(?) k
          JOIN #{@table} j ON j.id = (
            SELECT id FROM #{@table}
            WHERE kind = k.value AND status IN ('queued', 'failed') AND run_at <= ?
            ORDER BY priority DESC, run_at, id LIMIT 1
          )
          UNION ALL
          SELECT j.id, j.priority, j.run_at FROM json_each(?) k
          JOIN #{@table} j ON j.id = (
            SELECT id FROM #{@table}
            WHERE kind = k.value AND status = 'running' AND lease_until <= ?
            ORDER BY priority DESC, run_at, id LIMIT 1
          )
        )
        ORDER BY priority DESC, run_at, id LIMIT 1
      )
      RETURNING id, kind, json(payload), attempts, claims, max_attempts, run_at, lease_until
      SQL
  end

  # :nodoc:
  # When the next job is due. Takes the kinds as a JSON array twice. One seek per kind, like the
  # claim.
  def next_due_sql : String
    <<-SQL
      SELECT min(due) FROM (
        SELECT (
          SELECT min(run_at) FROM #{@table} WHERE kind = k.value AND status IN ('queued', 'failed')
        ) AS due FROM json_each(?) k
        UNION ALL
        SELECT (
          SELECT min(lease_until) FROM #{@table} WHERE kind = k.value AND status = 'running'
        ) FROM json_each(?) k
      )
      SQL
  end

  # Updates *job* with *set*, only while this claim holds the lease.
  private def fenced(connection : DB::Connection, job : Job, set : String, *values : String) : Bool
    sql = "UPDATE #{@table} SET #{set} WHERE id = ? AND status = 'running' AND claims = ?"
    args = values.to_a.map(&.as(DB::Any)).push(job.id, job.claim)
    connection.exec(sql, args: args).rows_affected == 1
  end

  private def read_job(result_set : DB::ResultSet) : Job
    Job.new(
      id: result_set.read(Int64),
      kind: result_set.read(String),
      raw_payload: result_set.read(String),
      attempt: result_set.read(Int64).to_i32,
      claim: result_set.read(Int64),
      max_attempts: result_set.read(Int64).to_i32,
      run_at: Jobs.parse_time(result_set.read(String)),
      lease_until: Jobs.parse_time(result_set.read(String)),
    )
  end

  private def read_info(result_set : DB::ResultSet) : JobInfo
    JobInfo.new(
      id: result_set.read(Int64),
      kind: result_set.read(String),
      raw_payload: result_set.read(String),
      status: Status.from_sql(result_set.read(String)),
      priority: result_set.read(Int64).to_i32,
      run_at: Jobs.parse_time(result_set.read(String)),
      attempts: result_set.read(Int64).to_i32,
      max_attempts: result_set.read(Int64).to_i32,
      lease_until: result_set.read(String?).try { |value| Jobs.parse_time(value) },
      key: result_set.read(String?),
      unique: Unique.from_sql(result_set.read(String)),
      last_error: result_set.read(String?),
      created_at: Jobs.parse_time(result_set.read(String)),
      updated_at: Jobs.parse_time(result_set.read(String)),
      finished_at: result_set.read(String?).try { |value| Jobs.parse_time(value) },
    )
  end

  private def read_schedule(result_set : DB::ResultSet) : ScheduleInfo
    ScheduleInfo.new(
      name: result_set.read(String),
      raw_schedule: result_set.read(String),
      kind: result_set.read(String),
      raw_payload: result_set.read(String),
      priority: result_set.read(Int64).to_i32,
      max_attempts: result_set.read(Int64).to_i32,
      catch_up: result_set.read(Int64) == 1,
      next_at: Jobs.parse_time(result_set.read(String)),
      last_at: result_set.read(String?).try { |value| Jobs.parse_time(value) },
      created_at: Jobs.parse_time(result_set.read(String)),
      updated_at: Jobs.parse_time(result_set.read(String)),
    )
  end
end
