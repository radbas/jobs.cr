require "./spec_helper"

private struct Greet
  include Jobs::Payload

  getter name : String

  def initialize(@name : String)
  end
end

private struct SendMail
  include Jobs::Payload

  def self.job_kind : String
    "send_mail"
  end

  def self.job_backoff : Jobs::Backoff
    Jobs::Backoff.new(1.hour, jitter: 0.0)
  end

  getter to : String
  getter? urgent : Bool

  def initialize(@to : String, @urgent : Bool = false)
  end

  def job_priority : Int32
    urgent? ? 9 : 1
  end

  def job_max_attempts : Int32
    2
  end
end

# One pending sync per user.
private struct SyncUser
  include Jobs::Payload

  getter user_id : Int64

  def initialize(@user_id : Int64)
  end

  def job_key : String?
    "sync:user:#{user_id}"
  end
end

private def runner(db, queue = Jobs::Queue.new) : Jobs::Runner
  Jobs::Runner.new(Jobs::DatabaseConnector.new(db), queue, 1, poll: 10.milliseconds)
end

describe Jobs::Payload do
  it "is JSON, of the type's name as kind, with defaults the type may override" do
    Greet.new("John").to_json.should eq %({"name":"John"})
    Greet.job_kind.should eq "Greet"
    Greet.job_backoff.should eq Jobs::Backoff.new
    greet = Greet.new("John")
    {greet.job_priority, greet.job_max_attempts, greet.job_key}.should eq({0, 5, nil})

    SendMail.job_kind.should eq "send_mail"
    SendMail.new("a").job_priority.should eq 1
    SendMail.new("a", urgent: true).job_priority.should eq 9
    SyncUser.new(42).job_key.should eq "sync:user:42"
  end

  it "enqueues with its type's settings" do
    with_db do |db|
      db.write do |transaction|
        connection = transaction.connection
        queue = Jobs::Queue.new
        id = queue.enqueue(connection, SendMail.new("john@example.com", urgent: true)) || fail "not added"
        info = queue.find(connection, id) || fail "not found"
        {info.kind, info.priority, info.max_attempts, info.key}.should eq({"send_mail", 9, 2, nil})
        info.payload.should eq JSON.parse(%({"to":"john@example.com","urgent":true}))
      end
    end
  end

  it "enqueues with its key: one active job per key" do
    with_db do |db|
      db.write do |transaction|
        connection = transaction.connection
        queue = Jobs::Queue.new
        first = queue.enqueue(connection, SyncUser.new(1)) || fail "not added"
        queue.find(connection, first).try(&.key).should eq "sync:user:1"
        queue.enqueue(connection, SyncUser.new(1)).should be_nil
        queue.enqueue(connection, SyncUser.new(2)).should_not be_nil
      end
    end
  end

  it "runs with its payload and the job" do
    with_db do |db|
      seen = Channel({String, Int64, Int32}).new(1)
      id = db.write { |transaction| Jobs::Queue.new.enqueue(transaction.connection, Greet.new("John")) } || fail "not added"
      runner = runner(db).handle(Greet) { |greet, job| seen.send({greet.name, job.id, job.attempt}) }
      runner.kinds.should eq ["Greet"]
      runner.drain.should eq 1
      seen.receive.should eq({"John", id, 1})
      row(db, id).status.should eq "succeeded"
    end
  end

  it "fails with its type's backoff" do
    with_db do |db|
      queue = Jobs::Queue.new(clock: -> { NOW })
      id = db.write { |transaction| queue.enqueue(transaction.connection, SendMail.new("a")) } || fail "not added"
      runner(db, queue).handle(SendMail) { raise "boom" }.drain.should eq 1
      failed = row(db, id)
      {failed.status, failed.run_at}.should eq({"scheduled", Jobs.format_time(NOW + 1.hour)})
    end
  end

  it "discards a job whose payload isn't of the type" do
    with_db do |db|
      stamp = Jobs.format_time(Time.utc)
      db.write(&.exec(<<-SQL, stamp, stamp, stamp))
        INSERT INTO jobs (kind, payload, status, priority, run_at, max_attempts, created_at, updated_at)
        VALUES ('Greet', jsonb('{"nom":"John"}'), 'queued', 0, ?, 5, ?, ?)
        SQL
      id = db.read(&.scalar("SELECT max(id) FROM jobs")).as(Int64)
      runner(db).handle(Greet) { fail "ran" }.drain.should eq 1
      dead = row(db, id)
      {dead.status, dead.attempts}.should eq({"dead", 1})
      (dead.last_error || "").should start_with "the payload isn't a Greet"
    end
  end

  it "is scheduled with its type's settings" do
    with_db do |db|
      db.write do |transaction|
        connection = transaction.connection
        queue = Jobs::Queue.new
        queue.schedule(connection, "mail", Jobs::Interval.new(1.hour), SendMail.new("ops@example.com"))
        stored = queue.find_schedule(connection, "mail") || fail "not stored"
        {stored.kind, stored.priority, stored.max_attempts, stored.key}.should eq({"send_mail", 1, 2, nil})
        stored.payload.should eq JSON.parse(%({"to":"ops@example.com","urgent":false}))
        queue.schedule(connection, "sync", Jobs::Interval.new(1.hour), SyncUser.new(1))
        queue.find_schedule(connection, "sync").try(&.key).should eq "sync:user:1"
      end
    end
  end

  it "has one handler per kind" do
    with_db do |db|
      runner = runner(db).handle(Greet) { }
      expect_raises(ArgumentError) { runner.handle(Greet) { } }
    end
  end
end
