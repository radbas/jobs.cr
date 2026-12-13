require "./spec_helper"

private struct Greet
  include JSON::Serializable
  include Jobs::Payload

  getter name : String

  def initialize(@name : String)
  end
end

private struct SendMail
  include JSON::Serializable
  include Jobs::Payload

  def self.job_kind : String
    "mail"
  end

  def self.job_priority : Int32
    7
  end

  def self.job_max_attempts : Int32
    2
  end

  getter to : String

  def initialize(@to : String)
  end
end

# One pending sync per user.
private struct SyncUser
  include JSON::Serializable
  include Jobs::Payload

  def self.job_unique : Jobs::Unique
    Jobs::Unique::WhileActive
  end

  getter user_id : Int64

  def initialize(@user_id : Int64)
  end

  def job_key : String?
    "sync:user:#{user_id}"
  end
end

private def runner(db) : Jobs::Runner
  Jobs::Runner.new(Jobs::DatabaseConnector.new(db), Jobs::Queue.new, 1, poll: 10.milliseconds)
end

describe Jobs::Payload do
  it "has the type's name as kind, and defaults the type may override" do
    Greet.job_kind.should eq "Greet"
    Greet.job_priority.should eq 0
    Greet.job_max_attempts.should eq 5
    SendMail.job_kind.should eq "mail"
  end

  it "enqueues a typed job with its type's defaults" do
    with_db do |db|
      db.using_connection do |connection|
        queue = Jobs::Queue.new
        id = queue.enqueue(connection, SendMail.new("john@example.com"), NOW) || fail "not added"
        info = queue.find(connection, id) || fail "not found"
        info.kind.should eq "mail"
        info.priority.should eq 7
        info.max_attempts.should eq 2
        info.payload.should eq JSON.parse(%({"to":"john@example.com"}))

        other = queue.enqueue(connection, SendMail.new("b"), NOW, priority: 1, max_attempts: 9) || fail "not added"
        queue.find(connection, other).try { |job| {job.priority, job.max_attempts} }.should eq({1, 9})

        job = queue.claim(connection, NOW, 1.minute, ["mail"]) || fail "not claimed"
        job.payload(SendMail).to.should eq "john@example.com"
      end
    end
  end

  it "enqueues a typed job with its type's key, unless another is given" do
    with_db do |db|
      db.using_connection do |connection|
        queue = Jobs::Queue.new
        Greet.new("John").job_key.should be_nil
        Greet.job_unique.should eq Jobs::Unique::UntilPruned
        first = queue.enqueue(connection, SyncUser.new(1), NOW) || fail "not added"
        info = queue.find(connection, first) || fail "not found"
        {info.key, info.unique}.should eq({"sync:user:1", Jobs::Unique::WhileActive})
        queue.enqueue(connection, SyncUser.new(1), NOW).should be_nil
        queue.enqueue(connection, SyncUser.new(2), NOW).should_not be_nil
        queue.enqueue(connection, SyncUser.new(1), NOW, key: "other").should_not be_nil
        queue.enqueue(connection, SyncUser.new(1), NOW, key: nil).should_not be_nil

        job = queue.claim(connection, NOW, 1.minute, [SyncUser.job_kind]) || fail "not claimed"
        job.id.should eq first
        queue.succeed(connection, job, NOW).should be_true
        queue.enqueue(connection, SyncUser.new(1), NOW).should_not be_nil
      end
    end
  end

  it "schedules a typed job by time, not with its type's key" do
    with_db do |db|
      db.using_connection do |connection|
        queue = Jobs::Queue.new
        queue.schedule(connection, "sync", Jobs::Interval.new(1.hour), SyncUser.new(1), NOW)
        queue.tick(connection, "sync", NOW, NOW).should_not be_nil
        queue.tick(connection, "sync", NOW + 1.hour, NOW).should_not be_nil
      end
      db.query_all("SELECT key FROM jobs ORDER BY id", as: String)
        .should eq ["schedule:sync:#{NOW.to_unix}", "schedule:sync:#{(NOW + 1.hour).to_unix}"]
    end
  end

  it "runs a typed job with its payload" do
    with_db do |db|
      seen = Channel({String, Int64}).new(1)
      id = db.using_connection { |connection| Jobs::Queue.new.enqueue(connection, Greet.new("John")) } || fail "not added"
      runner = runner(db).handle(Greet) { |greet, job| seen.send({greet.name, job.id}) }
      runner.kinds.should eq ["Greet"]
      runner.start
      begin
        seen.receive.should eq({"John", id})
        eventually { row(db, id).status == "succeeded" }
      ensure
        runner.stop(5.seconds)
      end
    end
  end

  it "discards a job whose payload isn't of the type" do
    with_db do |db|
      id = db.using_connection do |connection|
        Jobs::Queue.new.enqueue(connection, "Greet", payload({"nom" => JSON::Any.new("John")}), max_attempts: 5)
      end || fail "not added"
      runner = runner(db).handle(Greet) { fail "ran" }
      runner.start
      begin
        eventually { row(db, id).status == "dead" }
      ensure
        runner.stop(5.seconds)
      end
      dead = row(db, id)
      dead.attempts.should eq 1
      (dead.last_error || "").should start_with "the payload isn't a Greet"
    end
  end

  it "is scheduled with its type's defaults" do
    with_db do |db|
      db.using_connection do |connection|
        queue = Jobs::Queue.new
        queue.schedule(connection, "mail", Jobs::Interval.new(1.hour), SendMail.new("ops@example.com"), NOW)
        stored = queue.find_schedule(connection, "mail") || fail "not stored"
        {stored.kind, stored.priority, stored.max_attempts}.should eq({"mail", 7, 2})
        queue.tick(connection, stored, NOW, NOW).should_not be_nil
      end
      db.query_one("SELECT json(payload) FROM jobs", as: String).should eq %({"to":"ops@example.com"})
    end
  end
end
