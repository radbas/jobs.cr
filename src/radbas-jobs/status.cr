# The state of a job in the table.
#
# A job is `Scheduled` until its `run_at` has come, then `Queued`, then `Running` while a worker
# holds its lease, and ends `Succeeded`, `Dead` or `Cancelled`. A failed attempt that has a retry
# left, or a snooze, makes it `Scheduled` again.
enum Radbas::Jobs::Status
  Scheduled
  Queued
  Running
  Succeeded
  Dead
  Cancelled

  # The stored form, e.g. `"queued"`.
  def sql : String
    to_s.downcase
  end

  # :nodoc:
  def self.from_sql(value : String) : self
    parse(value)
  end
end

# A job as stored, for inspection, see `Queue#find` and `Queue#list`.
record Radbas::Jobs::JobInfo,
  id : Int64,
  kind : String,
  raw_payload : String,
  status : Status,
  priority : Int32,
  run_at : Time,
  attempts : Int32,
  max_attempts : Int32,
  lease_until : Time?,
  key : String?,
  last_error : String?,
  created_at : Time,
  updated_at : Time,
  finished_at : Time? do
  # The payload, parsed.
  def payload : JSON::Any
    JSON.parse(raw_payload)
  end
end

# A stored schedule, see `Queue#schedule`.
#
# *raw_schedule* is its `Schedule` as JSON. Its job is due next at *next_at*; *last_at* is the last
# time a job of it was enqueued for, `nil` if none was. *kind*, *raw_payload*, *priority*,
# *max_attempts* and *key* are its job's, from the payload it was stored with.
record Radbas::Jobs::ScheduleInfo,
  name : String,
  raw_schedule : String,
  kind : String,
  raw_payload : String,
  priority : Int32,
  max_attempts : Int32,
  key : String?,
  catch_up : Bool,
  next_at : Time,
  last_at : Time?,
  created_at : Time,
  updated_at : Time do
  # The schedule, read back. Raises if this process can't read it, see `Scheduler`.
  def schedule : Schedule
    Schedule.from_json(raw_schedule)
  end

  # The payload, parsed.
  def payload : JSON::Any
    JSON.parse(raw_payload)
  end
end

# How many jobs of *kind* have *status*, see `Queue#counts`.
record Radbas::Jobs::Count, kind : String, status : Status, count : Int64
