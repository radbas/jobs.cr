# A claimed job, as a handler gets it.
#
# *attempt* counts from 1. It is also the lease token: only the attempt that holds the lease can
# extend it or record the job's end.
record Radbas::Jobs::Job,
  id : Int64,
  kind : String,
  payload : JSON::Any,
  attempt : Int32,
  max_attempts : Int32,
  run_at : Time,
  lease_until : Time do
  # Whether this attempt is the last one: if it fails, the job is `dead`.
  def last_attempt? : Bool
    attempt >= max_attempts
  end
end
