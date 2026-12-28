# The protocol of `Runner` and `Scheduler`: claiming, leases, recording a job's end, pruning.
class Radbas::Jobs::Queue
  # :nodoc:
  # How many due scheduled jobs of a kind a claim makes queued at most, so a claim stays short
  # however many come due at once. The rest follow with the next claims.
  PROMOTE_LIMIT = 1000

  # The columns `read_info` reads.
  private INFO_COLUMNS = "id, kind, json(payload), status, priority, run_at, attempts, max_attempts, lease_until, " \
                         "key, last_error, created_at, updated_at, finished_at"

  # :nodoc:
  # Claims the next job of one of *kinds* for *lease*: the first queued one, or a running one
  # whose lease expired. First, the due scheduled jobs become queued, and expired leases on their
  # last attempt end `dead`.
  def claim(transaction : Radbas::SQLite::Transaction, kinds : Array(String), lease : Time::Span) : Job?
    return if kinds.empty?
    now = self.now
    stamp = Jobs.format_time(now)
    json_kinds = kinds.to_json
    sql = promote_sql
    kinds.each { |kind| transaction.exec(sql, stamp, kind, stamp, PROMOTE_LIMIT) }
    sql = expire_sql
    transaction.exec(sql, stamp, stamp, stamp, json_kinds)
    sql = claim_sql
    args = [Jobs.format_time(now + lease), stamp, json_kinds, json_kinds, stamp]
    transaction.query_one?(sql, args: args, &->read_job(Radbas::SQLite::Row))
  end

  # :nodoc:
  # When the next job of one of *kinds* is due, `nil` if there are none. Only reads, so idle
  # workers can poll without a write transaction.
  def next_due(transaction : Radbas::SQLite::Transaction, kinds : Array(String)) : Time?
    return if kinds.empty?
    json_kinds = kinds.to_json
    sql = next_due_sql
    due = transaction.scalar(sql, Jobs.format_time(now), json_kinds, json_kinds, json_kinds)
    due.as?(String).try { |value| Jobs.parse_time(value) }
  end

  # :nodoc:
  # Extends the lease of *job* by *lease* from now. `false` means the lease was lost: another
  # worker claimed the job after it expired, or it was cancelled.
  def extend(transaction : Radbas::SQLite::Transaction, job : Job, lease : Time::Span) : Bool
    fenced(transaction, job, "lease_until = ?", Jobs.format_time(now + lease))
  end

  # :nodoc:
  # Records that *job* succeeded. `false` means the lease was lost, see `#extend`.
  def succeed(transaction : Radbas::SQLite::Transaction, job : Job) : Bool
    stamp = Jobs.format_time(now)
    fenced(transaction, job, "status = 'succeeded', lease_until = NULL, updated_at = ?, finished_at = ?", stamp, stamp)
  end

  # :nodoc:
  # Records that *job* failed with *error*: it runs again after *delay*, or is `dead` after its
  # last attempt. `false` means the lease was lost, see `#extend`.
  def fail(transaction : Radbas::SQLite::Transaction, job : Job, error : String, delay : Time::Span) : Bool
    return discard(transaction, job, error) if job.last_attempt?
    now = self.now
    run_at = Jobs.truncate_time(now + delay)
    fenced(
      transaction,
      job,
      "status = ?, run_at = ?, lease_until = NULL, last_error = ?, updated_at = ?",
      waiting(run_at, now).sql,
      Jobs.format_time(run_at),
      error,
      Jobs.format_time(now),
    )
  end

  # :nodoc:
  # Records that *job* failed with *error* for good: it is `dead`, whatever attempts are left.
  # `false` means the lease was lost, see `#extend`.
  def discard(transaction : Radbas::SQLite::Transaction, job : Job, error : String) : Bool
    stamp = Jobs.format_time(now)
    fenced(
      transaction,
      job,
      "status = 'dead', lease_until = NULL, last_error = ?, updated_at = ?, finished_at = ?",
      error,
      stamp,
      stamp,
    )
  end

  # :nodoc:
  # Puts *job* back to run after *delay* without using up an attempt. `false` means the lease was
  # lost, see `#extend`.
  def snooze(transaction : Radbas::SQLite::Transaction, job : Job, delay : Time::Span) : Bool
    now = self.now
    run_at = Jobs.truncate_time(now + delay)
    fenced(
      transaction,
      job,
      "status = ?, run_at = ?, lease_until = NULL, attempts = attempts - 1, updated_at = ?",
      waiting(run_at, now).sql,
      Jobs.format_time(run_at),
      Jobs.format_time(now),
    )
  end

  # :nodoc:
  # Deletes up to *limit* jobs with *status* that finished more than *age* ago. Returns how many.
  def prune(transaction : Radbas::SQLite::Transaction, status : Status, age : Time::Span, limit : Int32) : Int64
    sql = prune_sql
    transaction.exec(sql, status.sql, Jobs.format_time(now - age), limit)
  end

  # :nodoc:
  # Makes the due scheduled jobs of a kind queued. Takes the time, the kind, the time and the
  # limit.
  def promote_sql : String
    <<-SQL
      UPDATE #{@table} SET status = 'queued', updated_at = ?
      WHERE id IN (
        SELECT id FROM #{@table} WHERE kind = ? AND status = 'scheduled' AND run_at <= ? ORDER BY run_at LIMIT ?
      )
      SQL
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
  # Claims the next job. Takes the new lease and the time, the kinds as a JSON array twice, then
  # the time.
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
            SELECT id FROM #{@table} WHERE kind = k.value AND status = 'queued'
            ORDER BY priority DESC, run_at, id LIMIT 1
          )
          UNION ALL
          SELECT j.id, j.priority, j.run_at FROM json_each(?) k
          JOIN #{@table} j ON j.id = (
            SELECT id FROM #{@table} WHERE kind = k.value AND status = 'running' AND lease_until <= ?
            ORDER BY priority DESC, run_at, id LIMIT 1
          )
        )
        ORDER BY priority DESC, run_at, id LIMIT 1
      )
      RETURNING id, kind, json(payload), attempts, claims, max_attempts, run_at, lease_until
      SQL
  end

  # :nodoc:
  # When the next job is due. Takes the time, then the kinds as a JSON array thrice. A queued job is
  # due now, whatever its `run_at` says on another process's clock. One seek per kind and status,
  # like the claim.
  def next_due_sql : String
    <<-SQL
      SELECT min(due) FROM (
        SELECT (SELECT ? FROM #{@table} WHERE kind = k.value AND status = 'queued' LIMIT 1) AS due
        FROM json_each(?) k
        UNION ALL
        SELECT (SELECT min(run_at) FROM #{@table} WHERE kind = k.value AND status = 'scheduled') FROM json_each(?) k
        UNION ALL
        SELECT (SELECT min(lease_until) FROM #{@table} WHERE kind = k.value AND status = 'running') FROM json_each(?) k
      )
      SQL
  end

  # :nodoc:
  # Deletes finished jobs. Takes the status, the time and the limit.
  def prune_sql : String
    <<-SQL
      DELETE FROM #{@table} WHERE id IN (
        SELECT id FROM #{@table} WHERE status = ? AND finished_at IS NOT NULL AND finished_at < ? LIMIT ?
      )
      SQL
  end

  private def insert(
    transaction : Radbas::SQLite::Transaction,
    kind : String,
    payload : String,
    run_at : Time?,
    priority : Int32,
    max_attempts : Int32,
    key : String?,
  ) : Int64?
    raise ArgumentError.new("max_attempts must be positive") unless max_attempts > 0
    now = self.now
    run_at = run_at ? Jobs.truncate_time(run_at) : now
    stamp = Jobs.format_time(now)
    # no conflict target: it would have to repeat the key index's condition
    sql = <<-SQL
      INSERT INTO #{@table} (kind, payload, status, priority, run_at, max_attempts, key, created_at, updated_at)
      VALUES (?, jsonb(?), ?, ?, ?, ?, ?, ?, ?)
      ON CONFLICT DO NOTHING
      RETURNING id
      SQL
    args = [
      kind,
      payload,
      waiting(run_at, now).sql,
      priority,
      Jobs.format_time(run_at),
      max_attempts,
      key,
      stamp,
      stamp,
    ] of Radbas::SQLite::Argument
    transaction.query_one?(sql, args: args, as: Int64)
  end

  # The status of a job that waits for *run_at*: only a due job is queued.
  private def waiting(run_at : Time, now : Time) : Status
    run_at <= now ? Status::Queued : Status::Scheduled
  end

  # Updates *job* with *set*, only while this claim holds the lease.
  private def fenced(transaction : Radbas::SQLite::Transaction, job : Job, set : String, *values : String) : Bool
    sql = "UPDATE #{@table} SET #{set} WHERE id = ? AND status = 'running' AND claims = ?"
    args = values.to_a.map(&.as(Radbas::SQLite::Argument)).push(job.id, job.claim)
    transaction.exec(sql, args: args) == 1
  end

  private def read_job(row : Radbas::SQLite::Row) : Job
    Job.new(
      queue: self,
      id: row.read(Int64),
      kind: row.read(String),
      raw_payload: row.read(String),
      attempt: row.read(Int64).to_i32,
      claim: row.read(Int64),
      max_attempts: row.read(Int64).to_i32,
      run_at: Jobs.parse_time(row.read(String)),
      lease_until: Jobs.parse_time(row.read(String)),
    )
  end

  private def read_info(row : Radbas::SQLite::Row) : JobInfo
    JobInfo.new(
      id: row.read(Int64),
      kind: row.read(String),
      raw_payload: row.read(String),
      status: Status.from_sql(row.read(String)),
      priority: row.read(Int64).to_i32,
      run_at: Jobs.parse_time(row.read(String)),
      attempts: row.read(Int64).to_i32,
      max_attempts: row.read(Int64).to_i32,
      lease_until: row.read(String?).try { |value| Jobs.parse_time(value) },
      key: row.read(String?),
      last_error: row.read(String?),
      created_at: Jobs.parse_time(row.read(String)),
      updated_at: Jobs.parse_time(row.read(String)),
      finished_at: row.read(String?).try { |value| Jobs.parse_time(value) },
    )
  end
end
