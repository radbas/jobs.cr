# A run of a job, as a handler and an `Runner#around` block get it: what the run is, and its
# control.
#
# The run is cancelled when the runner stops, or when the job's lease is lost: another worker may
# run it then, or it was cancelled with `Queue#cancel`. A long handler checks `#cancelled?` between
# steps and stops early by raising, e.g. with `#check!`.
class Radbas::Jobs::Job
  getter id : Int64
  getter kind : String
  # The attempt, counting from 1. A snoozed or cancelled run doesn't count.
  getter attempt : Int32
  getter max_attempts : Int32
  getter run_at : Time

  # :nodoc:
  # The claim that holds the lease, the fence of every write of the run.
  getter claim : Int64
  # :nodoc:
  getter lease_until : Time
  # :nodoc:
  getter raw_payload : String

  @stopped = Atomic(Bool).new(false)
  @lost = Atomic(Bool).new(false)
  @completed = Atomic(Bool).new(false)

  # :nodoc:
  def initialize(
    @queue : Queue,
    @id : Int64,
    @kind : String,
    @raw_payload : String,
    @attempt : Int32,
    @claim : Int64,
    @max_attempts : Int32,
    @run_at : Time,
    @lease_until : Time,
  )
  end

  # Whether this attempt is the last one: if it fails, the job is `dead`.
  def last_attempt? : Bool
    attempt >= max_attempts
  end

  def cancelled? : Bool
    @stopped.get || @lost.get
  end

  # Raises `Cancelled` once the run is cancelled.
  def check! : Nil
    raise Cancelled.new("the run was cancelled") if cancelled?
  end

  # Records that the job succeeded, in the transaction of *connection*: for a handler whose work
  # is writes to the same database, so they and the job's end commit together, once.
  #
  # Raises `Cancelled` if the lease was lost, so the transaction rolls back.
  #
  # ```
  # runner.handle(Archive) do |archive, job|
  #   connector.transaction do |connection|
  #     connection.exec "UPDATE documents SET archived = 1 WHERE id = ?", archive.document_id
  #     job.complete(connection)
  #   end
  # end
  # ```
  def complete(connection : Radbas::SQLite::Connection) : Nil
    raise Cancelled.new("the job's lease was lost") unless @queue.succeed(connection, self)
    @completed.set(true)
  end

  # :nodoc:
  # Cancels the run because the runner stops.
  def stop : Nil
    @stopped.set(true)
  end

  # :nodoc:
  # Cancels the run because the lease was lost.
  def lose : Nil
    @lost.set(true)
  end

  # :nodoc:
  def lost? : Bool
    @lost.get
  end

  # :nodoc:
  # Whether `#complete` recorded the end. Its transaction may still have rolled back.
  def completed? : Bool
    @completed.get
  end
end
