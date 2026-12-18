# The jobs table and its schedules table, read and written on a connection the caller hands in.
#
# No method starts a transaction: each runs inside the caller's, so a job is enqueued in the same
# transaction as the write that causes it. Writes need a write transaction; in SQLite, start it
# with `BEGIN IMMEDIATE` (see `DatabaseConnector`).
#
# Jobs are `Payload` types: the type sets the job's kind and settings. See `Status` for a job's
# life, `#schedule` for jobs that recur.
#
# ```
# connector.transaction do |connection|
#   connection.exec "INSERT INTO users (email) VALUES (?)", email
#   queue.enqueue(connection, SendWelcome.new(email))
# end
# runner.notify
# ```
class Radbas::Jobs::Queue
  getter table : String

  # *clock* is the time of every write, e.g. a fixed one in specs.
  def initialize(@table : String = "jobs", @clock : Proc(Time) = -> { Time.utc })
    Jobs.check_table(@table)
    @schedules = "#{@table}_schedules"
  end

  # The current time, from the clock, in the precision times are stored in.
  def now : Time
    Jobs.truncate_time(@clock.call)
  end

  # Adds the job of *payload*, due at *run_at*, by default now. Returns its id, or `nil` if an
  # active job has the same key, see `Payload#job_key`.
  def enqueue(connection : Radbas::SQLite::Connection, payload : Payload, run_at : Time? = nil) : Int64?
    insert(
      connection,
      payload.class.job_kind,
      payload.to_json,
      run_at,
      payload.job_priority,
      payload.job_max_attempts,
      payload.job_key,
    )
  end

  # The job *id*, `nil` if there is none.
  def find(connection : Radbas::SQLite::Connection, id : Int64) : JobInfo?
    sql = "SELECT #{INFO_COLUMNS} FROM #{@table} WHERE id = ?"
    connection.query_one?(sql, id, &->read_info(Radbas::SQLite::Row))
  end

  # Up to *limit* jobs, newest first, with *status* and of *kind* if given. For the next page,
  # pass the id of the last job as *before_id*.
  def list(
    connection : Radbas::SQLite::Connection,
    status : Status? = nil,
    kind : String? = nil,
    limit : Int32 = 100,
    before_id : Int64? = nil,
  ) : Array(JobInfo)
    conditions = [] of String
    args = [] of Radbas::SQLite::Argument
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
    connection.query_all(sql, args: args, &->read_info(Radbas::SQLite::Row))
  end

  # How many jobs there are of each kind and status, those with none left out.
  def counts(connection : Radbas::SQLite::Connection) : Array(Count)
    sql = "SELECT kind, status, count(*) FROM #{@table} GROUP BY kind, status ORDER BY kind, status"
    connection.query_all(sql) do |row|
      Count.new(row.read(String), Status.from_sql(row.read(String)), row.read(Int64))
    end
  end

  # Runs the job *id* now: a `scheduled`, `dead` or `cancelled` job is `queued`, with at least one
  # attempt left. `false` if there is no such job, or an active job has its key.
  def retry(connection : Radbas::SQLite::Connection, id : Int64) : Bool
    stamp = Jobs.format_time(now)
    sql = <<-SQL
      UPDATE OR IGNORE #{@table}
      SET status = 'queued', run_at = ?, max_attempts = max(max_attempts, attempts + 1), lease_until = NULL,
        finished_at = NULL, updated_at = ?
      WHERE id = ? AND status IN ('scheduled', 'dead', 'cancelled')
      SQL
    connection.exec(sql, stamp, stamp, id) == 1
  end

  # Cancels the job *id* unless it ended already. A running job's run is cancelled within a third
  # of its runner's lease, when the runner extends the lease; its end isn't recorded then.
  def cancel(connection : Radbas::SQLite::Connection, id : Int64) : Bool
    stamp = Jobs.format_time(now)
    sql = <<-SQL
      UPDATE #{@table} SET status = 'cancelled', lease_until = NULL, finished_at = ?, updated_at = ?
      WHERE id = ? AND status IN ('scheduled', 'queued', 'running')
      SQL
    connection.exec(sql, stamp, stamp, id) == 1
  end
end

require "./queue/*"
