# A claimed job, as a handler gets it.
#
# *attempt* counts from 1; a snoozed or cancelled run doesn't count. *claim* counts every claim
# and is the lease token: only the claim that holds the lease can extend it or record the job's end.
record Radbas::Jobs::Job,
  id : Int64,
  kind : String,
  raw_payload : String,
  attempt : Int32,
  claim : Int64,
  max_attempts : Int32,
  run_at : Time,
  lease_until : Time do
  # Whether this attempt is the last one: if it fails, the job is `dead`.
  def last_attempt? : Bool
    attempt >= max_attempts
  end

  # The payload, parsed.
  def payload : JSON::Any
    JSON.parse(raw_payload)
  end

  # The payload as *type*, e.g. a `Payload`. Raises `JSON::ParseException` if it isn't one.
  def payload(type : T.class) : T forall T
    T.from_json(raw_payload)
  end
end
