require "./spec_helper"

private LEASE = 1.minute
private KINDS = %w[mail report]

private def queue : Jobs::Queue
  Jobs::Queue.new(backoff: Jobs::Backoff.new(jitter: 0.0))
end

private def enqueue(connection, kind = "mail", max_attempts = 5, key = nil, unique = Jobs::Unique::UntilPruned) : Int64
  queue.enqueue(
    connection,
    kind,
    payload({"n" => JSON::Any.new(1)}),
    NOW,
    max_attempts: max_attempts,
    key: key,
    unique: unique,
  ) || raise "duplicate key"
end

private def claim(connection, now = NOW) : Jobs::Job
  queue.claim(connection, now, LEASE, KINDS) || raise "not claimed"
end

describe "Jobs::Queue management" do
  it "finds a job" do
    with_db do |db|
      db.using_connection do |connection|
        id = queue.enqueue(
          connection,
          "mail",
          payload({"n" => JSON::Any.new(1)}),
          NOW,
          NOW + 1.minute,
          3,
          4,
          "k",
          Jobs::Unique::WhileActive,
        ) || fail "not added"
        info = queue.find(connection, id) || fail "not found"
        info.id.should eq id
        info.kind.should eq "mail"
        info.payload["n"].should eq 1
        info.status.should eq Jobs::Status::Queued
        info.priority.should eq 3
        info.run_at.should eq NOW + 1.minute
        info.attempts.should eq 0
        info.max_attempts.should eq 4
        info.lease_until.should be_nil
        info.key.should eq "k"
        info.unique.should eq Jobs::Unique::WhileActive
        info.last_error.should be_nil
        info.created_at.should eq NOW
        info.updated_at.should eq NOW
        info.finished_at.should be_nil
        queue.find(connection, id + 1).should be_nil
      end
    end
  end

  it "lists jobs newest first, by status and kind, in pages" do
    with_db do |db|
      db.using_connection do |connection|
        ids = [enqueue(connection), enqueue(connection, "report"), enqueue(connection), enqueue(connection)]
        claim(connection)
        queue.list(connection).map(&.id).should eq ids.reverse
        queue.list(connection, status: Jobs::Status::Running).map(&.id).should eq [ids[0]]
        queue.list(connection, kind: "report").map(&.id).should eq [ids[1]]
        queue.list(connection, Jobs::Status::Queued, "mail").map(&.id).should eq [ids[3], ids[2]]
        page = queue.list(connection, limit: 2)
        page.map(&.id).should eq [ids[3], ids[2]]
        queue.list(connection, limit: 2, before_id: page.last.id).map(&.id).should eq [ids[1], ids[0]]
      end
    end
  end

  it "counts jobs by kind and status" do
    with_db do |db|
      db.using_connection do |connection|
        enqueue(connection)
        enqueue(connection)
        enqueue(connection, "report")
        claim(connection)
        queue.counts(connection).should eq [
          Jobs::Count.new("mail", Jobs::Status::Queued, 1),
          Jobs::Count.new("mail", Jobs::Status::Running, 1),
          Jobs::Count.new("report", Jobs::Status::Queued, 1),
        ]
      end
    end
  end

  it "retries a dead job with one more attempt" do
    with_db do |db|
      db.using_connection do |connection|
        id = enqueue(connection, max_attempts: 1)
        queue.retry(connection, id, NOW).should be_false
        job = claim(connection)
        queue.retry(connection, id, NOW).should be_false
        queue.fail(connection, job, "boom", NOW).should be_true

        queue.retry(connection, id, NOW + 1.hour).should be_true
        info = queue.find(connection, id) || fail "not found"
        info.status.should eq Jobs::Status::Queued
        info.run_at.should eq NOW + 1.hour
        info.max_attempts.should eq 2
        info.finished_at.should be_nil
        info.last_error.should eq "boom"
        again = claim(connection, NOW + 1.hour)
        again.attempt.should eq 2
        again.last_attempt?.should be_true
      end
    end
  end

  it "retries a failed job now, keeping its attempts" do
    with_db do |db|
      db.using_connection do |connection|
        id = enqueue(connection, max_attempts: 3)
        queue.fail(connection, claim(connection), "boom", NOW).should be_true
        queue.retry(connection, id, NOW).should be_true
        info = queue.find(connection, id) || fail "not found"
        info.run_at.should eq NOW
        info.max_attempts.should eq 3
      end
    end
  end

  it "doesn't retry a job whose active key is taken" do
    with_db do |db|
      db.using_connection do |connection|
        active = Jobs::Unique::WhileActive
        id = enqueue(connection, max_attempts: 1, key: "k", unique: active)
        queue.fail(connection, claim(connection), "boom", NOW).should be_true
        enqueue(connection, key: "k", unique: active)
        queue.retry(connection, id, NOW).should be_false
        queue.find(connection, id).try(&.status).should eq Jobs::Status::Dead
      end
    end
  end

  it "cancels a waiting job, not a running one, and prunes it" do
    with_db do |db|
      db.using_connection do |connection|
        running = enqueue(connection)
        waiting = enqueue(connection)
        claim(connection)
        queue.cancel(connection, running, NOW).should be_false
        queue.cancel(connection, waiting, NOW).should be_true
        queue.cancel(connection, waiting, NOW).should be_false
        info = queue.find(connection, waiting) || fail "not found"
        info.status.should eq Jobs::Status::Cancelled
        info.finished_at.should eq NOW
        queue.claim(connection, NOW + 1.day, LEASE, KINDS).try(&.id).should eq running

        queue.retry(connection, waiting, NOW).should be_true
        queue.cancel(connection, waiting, NOW).should be_true
        queue.prune(connection, NOW + 1.millisecond).should eq 1
        queue.find(connection, waiting).should be_nil
      end
    end
  end
end
