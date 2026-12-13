require "spec"
require "sqlite3"
require "../src/radbas-jobs"

alias Jobs = Radbas::Jobs

Log.setup(:none)

NOW = Time.utc(2026, 12, 1, 9, 30, 0)

# A fresh in-memory database with the jobs table. One connection, since each would get its own
# database.
def with_db(&)
  db = DB.open("sqlite3::memory:?max_pool_size=1")
  db.using_connection { |connection| Jobs::Schema.create(connection) }
  yield db
ensure
  db.try &.close
end

# A row of the jobs table.
record Row,
  status : String,
  attempts : Int32,
  run_at : String,
  lease_until : String?,
  last_error : String?,
  finished_at : String?

def row(db : DB::Database, id : Int64) : Row
  sql = "SELECT status, attempts, run_at, lease_until, last_error, finished_at FROM jobs WHERE id = ?"
  db.query_one(sql, id) do |result_set|
    Row.new(
      result_set.read(String),
      result_set.read(Int64).to_i32,
      result_set.read(String),
      result_set.read(String?),
      result_set.read(String?),
      result_set.read(String?),
    )
  end
end

def payload(value = {} of String => JSON::Any) : JSON::Any
  JSON::Any.new(value)
end

# Waits until the block is truthy, for at most *limit*.
def eventually(limit : Time::Span = 5.seconds, &)
  deadline = Time.instant + limit
  until yield
    raise "timed out after #{limit}" if Time.instant > deadline
    sleep 10.milliseconds
  end
end
