require "spec"
require "../src/radbas-jobs"

alias Jobs = Radbas::Jobs

Log.setup(:none)

NOW = Time.utc(2026, 12, 1, 9, 30, 0)

# A clock the spec moves by hand.
class Clock
  property now : Time

  def initialize(@now : Time = NOW)
  end

  def to_proc : Proc(Time)
    -> { @now }
  end
end

# A test job type of the kind *kind*, whose settings are fields, and whose backoff is quick.
macro test_payload(name, kind)
  struct {{ name }}
    include Jobs::Payload

    def self.job_kind : String
      {{ kind }}
    end

    def self.job_backoff : Jobs::Backoff
      Jobs::Backoff.new(1.millisecond, 1.millisecond, jitter: 0.0)
    end

    getter n : Int32
    getter priority : Int32
    getter max_attempts : Int32
    getter key : String?

    def initialize(@n : Int32 = 0, @priority : Int32 = 0, @max_attempts : Int32 = 5, @key : String? = nil)
    end

    def job_priority : Int32
      @priority
    end

    def job_max_attempts : Int32
      @max_attempts
    end

    def job_key : String?
      @key
    end
  end
end

test_payload Mail, "mail"
test_payload Report, "report"
test_payload Other, "other"

# A fresh in-memory database with the jobs table, on a single connection.
def with_db(&)
  db = Radbas::SQLite::Database.new(":memory:")
  db.write { |transaction| Jobs::Schema.create(transaction.connection) }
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

def row(db : Radbas::SQLite::Database, id : Int64) : Row
  sql = "SELECT status, attempts, run_at, lease_until, last_error, finished_at FROM jobs WHERE id = ?"
  db.read do |transaction|
    transaction.query_one(sql, id) do |row|
      Row.new(
        row.read(String),
        row.read(Int64).to_i32,
        row.read(String),
        row.read(String?),
        row.read(String?),
        row.read(String?),
      )
    end
  end
end

# Waits until the block is truthy, for at most *limit*.
def eventually(limit : Time::Span = 5.seconds, &)
  deadline = Time.instant + limit
  until yield
    raise "timed out after #{limit}" if Time.instant > deadline
    sleep 10.milliseconds
  end
end
