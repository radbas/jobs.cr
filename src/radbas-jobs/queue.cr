# The jobs table, read and written on a connection the caller hands in.
#
# No method starts a transaction: each runs inside the caller's, so a job can be enqueued in the
# same transaction as the write that causes it. Writes need a write transaction; in SQLite, start
# it with `BEGIN IMMEDIATE` (see `DatabaseConnector`).
#
# A job is `queued`, then `running` while a worker holds its lease, and ends `succeeded` or `dead`.
# In between it may be `failed`: an attempt failed and a retry is scheduled at `run_at`. A job
# whose lease expired, e.g. because its worker crashed, is claimed again, or is `dead` if that was
# its last attempt. A job cancelled before it ran is `cancelled`. See `Status`.
class Radbas::Jobs::Queue
  getter table : String
  getter backoff : Backoff

  # The columns `read_info` reads.
  private INFO_COLUMNS = "id, kind, json(payload), status, priority, run_at, attempts, max_attempts, lease_until, " \
                         "key, key_scope, last_error, created_at, updated_at, finished_at"

  def initialize(@table : String = "jobs", @backoff : Backoff = Backoff.new)
    Jobs.check_table(@table)
  end

  # Adds a job of *kind* with *payload*, due at *run_at*. Jobs run by *priority*, highest first,
  # then by `run_at`. Returns its id, or `nil` if a job with *key* keeps it out: until that job is
  # pruned, or with `Unique::WhileActive` until it ended.
  def enqueue(
    connection : DB::Connection,
    kind : String,
    payload : JSON::Any,
    now : Time = Time.utc,
    run_at : Time = now,
    priority : Int32 = 0,
    max_attempts : Int32 = 5,
    key : String? = nil,
    unique : Unique = Unique::UntilPruned,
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
    in_kinds = Array.new(kinds.size, "?").join(", ")
    expire_sql = <<-SQL
      UPDATE #{@table}
      SET status = 'dead', lease_until = NULL, last_error = 'lease expired', updated_at = ?, finished_at = ?
      WHERE status = 'running' AND lease_until <= ? AND attempts >= max_attempts AND kind IN (#{in_kinds})
      SQL
    connection.exec(expire_sql, args: [stamp, stamp, stamp].concat(kinds))

    # one candidate of each, so each walks an index instead of sorting every due job
    claim_sql = <<-SQL
      UPDATE #{@table}
      SET status = 'running', attempts = attempts + 1, claims = claims + 1, lease_until = ?, updated_at = ?,
        last_error = CASE WHEN status = 'running' THEN 'lease expired' ELSE last_error END
      WHERE id = (
        SELECT id FROM (
          SELECT * FROM (
            SELECT id, priority, run_at FROM #{@table}
            WHERE status IN ('queued', 'failed') AND run_at <= ? AND kind IN (#{in_kinds})
            ORDER BY priority DESC, run_at, id LIMIT 1
          )
          UNION ALL
          SELECT * FROM (
            SELECT id, priority, run_at FROM #{@table}
            WHERE status = 'running' AND lease_until <= ? AND kind IN (#{in_kinds})
            ORDER BY priority DESC, run_at, id LIMIT 1
          )
        )
        ORDER BY priority DESC, run_at, id LIMIT 1
      )
      RETURNING id, kind, json(payload), attempts, claims, max_attempts, run_at, lease_until
      SQL
    args = [Jobs.format_time(now + lease), stamp, stamp].concat(kinds).push(stamp).concat(kinds)
    connection.query_one?(claim_sql, args: args, &->read_job(DB::ResultSet))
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
    in_kinds = Array.new(kinds.size, "?").join(", ")
    sql = <<-SQL
      SELECT min(due) FROM (
        SELECT min(run_at) AS due FROM #{@table} WHERE status IN ('queued', 'failed') AND kind IN (#{in_kinds})
        UNION ALL
        SELECT min(lease_until) FROM #{@table} WHERE status = 'running' AND kind IN (#{in_kinds})
      )
      SQL
    due = connection.scalar(sql, args: kinds + kinds)
    due.as?(String).try { |value| Jobs.parse_time(value) }
  end

  # Deletes the jobs that `succeeded`, are `dead` or `cancelled` and finished before
  # *finished_before*, which frees their keys. Returns how many there were.
  def prune(connection : DB::Connection, finished_before : Time) : Int64
    sql = "DELETE FROM #{@table} WHERE status IN ('succeeded', 'dead', 'cancelled') AND finished_at < ?"
    connection.exec(sql, Jobs.format_time(finished_before)).rows_affected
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
end
