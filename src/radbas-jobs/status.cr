# The state of a job in the table.
#
# A job is `Queued`, then `Running` while a worker holds its lease, and ends `Succeeded` or `Dead`.
# In between it may be `Failed`: an attempt failed and a retry is scheduled. A job that was
# cancelled before it ran is `Cancelled`.
enum Radbas::Jobs::Status
  Queued
  Running
  Succeeded
  Failed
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

# How long the key of a job keeps another job with the same key out, see `Queue#enqueue`.
enum Radbas::Jobs::Unique
  # Until the job is pruned, even after it ended: a job that runs once, ever. `Scheduler` keys work
  # this way.
  UntilPruned
  # While the job is queued, failed or running, the default. Once it succeeded, is dead or
  # cancelled, a job with the same key can be enqueued again: one pending job per key.
  WhileActive

  # The stored form.
  def sql : String
    until_pruned? ? "pruned" : "active"
  end

  # :nodoc:
  def self.from_sql(value : String) : self
    value == "active" ? WhileActive : UntilPruned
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
  unique : Unique,
  last_error : String?,
  created_at : Time,
  updated_at : Time,
  finished_at : Time? do
  # The payload, parsed.
  def payload : JSON::Any
    JSON.parse(raw_payload)
  end
end

# A stored schedule, a job template, see `Queue#schedule`.
#
# *raw_schedule* is its `Schedule` as JSON. Its job is due next at *next_at*; *last_at* is the last
# time a job of it was enqueued for, `nil` if none was.
record Radbas::Jobs::ScheduleInfo,
  name : String,
  raw_schedule : String,
  kind : String,
  raw_payload : String,
  priority : Int32,
  max_attempts : Int32,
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
