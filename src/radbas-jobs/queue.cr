# The jobs table, read and written on a connection the caller hands in.
#
# No method starts a transaction: each runs inside the caller's, so a job can be enqueued in the
# same transaction as the write that causes it. Writes need a write transaction; in SQLite, start
# it with `BEGIN IMMEDIATE` (see `DatabaseConnector`).
#
# A job is `queued`, then `running` while a worker holds its lease, and ends `succeeded` or `dead`.
# In between it may be `failed`: an attempt failed and a retry is scheduled at `run_at`. A job
# whose lease expired, e.g. because its worker crashed, is claimed again, or is `dead` if that was
# its last attempt.
class Radbas::Jobs::Queue
  getter table : String
  getter backoff : Backoff

  def initialize(@table : String = "jobs", @backoff : Backoff = Backoff.new)
    Jobs.check_table(@table)
  end

  # Adds a job of *kind* with *payload*, due at *run_at*. Jobs run by *priority*, highest first,
  # then by `run_at`. Returns its id, or `nil` if a job with *key* exists already; the key is
  # free again once that job is pruned.
  def enqueue(connection : DB::Connection, kind : String, payload : JSON::Any, now : Time, run_at : Time = now,
              priority : Int32 = 0, max_attempts : Int32 = 5, key : String? = nil) : Int64?
    raise ArgumentError.new("max_attempts must be positive") unless max_attempts > 0
    stamp = Jobs.format_time(now)
    args = [kind, payload.to_json, priority, Jobs.format_time(run_at), max_attempts, key, stamp, stamp] of DB::Any
    connection.query_one? <<-SQL, args: args, as: Int64
      INSERT INTO #{@table} (kind, payload, status, priority, run_at, max_attempts, key, created_at, updated_at)
      VALUES (?, jsonb(?), 'queued', ?, ?, ?, ?, ?, ?)
      ON CONFLICT (key) WHERE key IS NOT NULL DO NOTHING
      RETURNING id
      SQL
  end

  # Claims the next due job of one of *kinds* for *lease*: a `queued` or `failed` job whose
  # `run_at` has come, or a `running` one whose lease expired. Jobs of other kinds wait.
  #
  # Expired leases on their last attempt end `dead` first.
  def claim(connection : DB::Connection, now : Time, lease : Time::Span, kinds : Array(String)) : Job?
    return if kinds.empty?
    stamp = Jobs.format_time(now)
    in_kinds = Array.new(kinds.size, "?").join(", ")
    connection.exec <<-SQL, args: [stamp, stamp, stamp].concat(kinds)
      UPDATE #{@table}
      SET status = 'dead', lease_until = NULL, last_error = 'lease expired', updated_at = ?, finished_at = ?
      WHERE status = 'running' AND lease_until <= ? AND attempts >= max_attempts AND kind IN (#{in_kinds})
      SQL
    args = [Jobs.format_time(now + lease), stamp].concat(kinds).push(stamp, stamp)
    connection.query_one? <<-SQL, args: args, &->read_job(DB::ResultSet)
      UPDATE #{@table}
      SET status = 'running', attempts = attempts + 1, lease_until = ?, updated_at = ?,
        last_error = CASE WHEN status = 'running' THEN 'lease expired' ELSE last_error END
      WHERE id = (
        SELECT id FROM #{@table}
        WHERE kind IN (#{in_kinds})
          AND ((status IN ('queued', 'failed') AND run_at <= ?) OR (status = 'running' AND lease_until <= ?))
        ORDER BY priority DESC, run_at, id
        LIMIT 1
      )
      RETURNING id, kind, json(payload), attempts, max_attempts, run_at, lease_until
      SQL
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

  # Records that *job* failed with *error*: it runs again after the `backoff`, or is `dead` after
  # its last attempt. `false` means the lease was lost, see `#extend`.
  def fail(connection : DB::Connection, job : Job, error : String, now : Time) : Bool
    stamp = Jobs.format_time(now)
    if job.last_attempt?
      fenced(connection, job, "status = 'dead', lease_until = NULL, last_error = ?, updated_at = ?, finished_at = ?",
        error, stamp, stamp)
    else
      run_at = Jobs.format_time(now + @backoff.delay(job.attempt))
      fenced(connection, job, "status = 'failed', run_at = ?, lease_until = NULL, last_error = ?, updated_at = ?",
        run_at, error, stamp)
    end
  end

  # When the next job of one of *kinds* is due: the earliest `run_at` of the waiting jobs or
  # `lease_until` of the running ones, `nil` if there are none. Only reads, so idle workers can
  # poll without a write transaction.
  def next_due(connection : DB::Connection, kinds : Array(String)) : Time?
    return if kinds.empty?
    in_kinds = Array.new(kinds.size, "?").join(", ")
    due = connection.scalar <<-SQL, args: kinds + kinds
      SELECT min(due) FROM (
        SELECT min(run_at) AS due FROM #{@table} WHERE status IN ('queued', 'failed') AND kind IN (#{in_kinds})
        UNION ALL
        SELECT min(lease_until) FROM #{@table} WHERE status = 'running' AND kind IN (#{in_kinds})
      )
      SQL
    due.as?(String).try { |value| Jobs.parse_time(value) }
  end

  # Deletes the jobs that `succeeded` or are `dead` and finished before *finished_before*, which
  # frees their keys. Returns how many there were.
  def prune(connection : DB::Connection, finished_before : Time) : Int64
    connection.exec(<<-SQL, Jobs.format_time(finished_before)).rows_affected
      DELETE FROM #{@table} WHERE status IN ('succeeded', 'dead') AND finished_at < ?
      SQL
  end

  # Updates *job* with *set*, only while this attempt holds the lease.
  private def fenced(connection : DB::Connection, job : Job, set : String, *values : String) : Bool
    args = values.to_a.map(&.as(DB::Any)).push(job.id, job.attempt)
    connection.exec(<<-SQL, args: args).rows_affected == 1
      UPDATE #{@table} SET #{set} WHERE id = ? AND status = 'running' AND attempts = ?
      SQL
  end

  private def read_job(result_set : DB::ResultSet) : Job
    Job.new(
      id: result_set.read(Int64),
      kind: result_set.read(String),
      payload: JSON.parse(result_set.read(String)),
      attempt: result_set.read(Int64).to_i32,
      max_attempts: result_set.read(Int64).to_i32,
      run_at: Jobs.parse_time(result_set.read(String)),
      lease_until: Jobs.parse_time(result_set.read(String)),
    )
  end
end
