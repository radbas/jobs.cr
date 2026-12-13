require "db"
require "sqlite3"
require "json"
require "log"

# A durable job queue in SQLite. Only SQLite: crystal-db provides the connection API, the SQL is
# SQLite's.
#
# A job is a `Payload` type. `Queue` is stateless SQL on a connection it is handed, so a job is
# enqueued in the caller's transaction, together with the write that causes it. `Runner` claims
# and runs jobs with worker fibers, and `Scheduler` handles time: it enqueues the jobs of stored
# schedules and deletes finished jobs. `Connector` hands them connections. Delivery is at least
# once.
module Radbas::Jobs
  VERSION = "0.2.0"

  Log = ::Log.for("radbas.jobs")

  # The stored form of times: RFC 3339 in UTC with milliseconds, so string order is time order.
  # Part of the frozen table layout, see `Schema`: changing it, even its precision, breaks the
  # order of stored times.
  TIME_FORMAT = "%Y-%m-%dT%H:%M:%S.%LZ"

  # :nodoc:
  def self.format_time(time : Time) : String
    time.to_utc.to_s(TIME_FORMAT)
  end

  # :nodoc:
  # *time* in the precision of `TIME_FORMAT`, so comparing it agrees with comparing its stored form.
  def self.truncate_time(time : Time) : Time
    Time.unix_ms(time.to_unix_ms)
  end

  # :nodoc:
  def self.parse_time(value : String) : Time
    Time.parse_utc(value, TIME_FORMAT)
  end

  # :nodoc:
  def self.check_table(name : String) : String
    return name if name.matches?(/\A[a-z_][a-z0-9_]*\z/)
    raise ArgumentError.new("invalid table name #{name.inspect}")
  end
end

require "./radbas-jobs/*"
