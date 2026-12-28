require "radbas-sqlite"
require "json"
require "log"

module Radbas
  # Reopened here so `crystal docs` documents `Radbas::Jobs`: the namespace is first defined by
  # radbas-sqlite, and the generator skips types with no location in src/
  # (crystal-lang/crystal#11180).
end

# A durable job queue in SQLite. Only SQLite: radbas-sqlite provides the transactions, the SQL is
# SQLite's.
#
# A job is a `Payload` type. `Queue` is stateless SQL in a transaction it is handed, so a job is
# enqueued in the caller's transaction, together with the write that causes it. `Runner` claims
# and runs jobs with worker fibers, and `Scheduler` handles time: it enqueues the jobs of stored
# schedules and deletes finished jobs. `Connector` hands them transactions. Delivery is at least
# once.
module Radbas::Jobs
  VERSION = "0.4.0"

  Log = ::Log.for("radbas.jobs")

  # The stored form of times: RFC 3339 in UTC with milliseconds, so string order is time order.
  # Part of the frozen table layout, see `Schema`: changing it, even its precision, breaks the
  # order of stored times.
  TIME_FORMAT = Radbas::SQLite::TIME_FORMAT

  # :nodoc:
  def self.format_time(time : Time) : String
    Radbas::SQLite.format_time(time)
  end

  # :nodoc:
  # *time* in the precision of `TIME_FORMAT`, so comparing it agrees with comparing its stored form.
  def self.truncate_time(time : Time) : Time
    Radbas::SQLite.truncate_time(time)
  end

  # :nodoc:
  def self.parse_time(value : String) : Time
    Radbas::SQLite.parse_time(value)
  end

  # :nodoc:
  def self.check_table(name : String) : String
    return name if name.matches?(/\A[a-z_][a-z0-9_]*\z/)
    raise ArgumentError.new("invalid table name #{name.inspect}")
  end
end

require "./radbas-jobs/*"
