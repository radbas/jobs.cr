require "./spec_helper"

private LEASE = 1.minute
private KINDS = %w[mail report]

private def queue : Jobs::Queue
  Jobs::Queue.new(clock: -> { NOW })
end

private def enqueue(transaction, payload : Jobs::Payload = Mail.new(1)) : Int64
  queue.enqueue(transaction, payload) || raise "duplicate key"
end

private def claim(transaction, at = NOW) : Jobs::Job
  Jobs::Queue.new(clock: -> { at }).claim(transaction, KINDS, LEASE) || raise "not claimed"
end

describe "Jobs::Queue management" do
  it "finds a job" do
    with_db do |db|
      db.write do |transaction|
        id = queue.enqueue(transaction, Mail.new(1, priority: 3, max_attempts: 4, key: "k"), NOW + 1.minute) || fail "not added"
        info = queue.find(transaction, id) || fail "not found"
        info.id.should eq id
        info.kind.should eq "mail"
        info.payload["n"].should eq 1
        info.status.should eq Jobs::Status::Scheduled
        info.priority.should eq 3
        info.run_at.should eq NOW + 1.minute
        info.attempts.should eq 0
        info.max_attempts.should eq 4
        info.lease_until.should be_nil
        info.key.should eq "k"
        info.last_error.should be_nil
        info.created_at.should eq NOW
        info.updated_at.should eq NOW
        info.finished_at.should be_nil
        queue.find(transaction, id + 1).should be_nil
      end
    end
  end

  it "lists jobs newest first, by status and kind, in pages" do
    with_db do |db|
      db.write do |transaction|
        ids = [enqueue(transaction), enqueue(transaction, Report.new), enqueue(transaction), enqueue(transaction)]
        claim(transaction)
        queue.list(transaction).map(&.id).should eq ids.reverse
        queue.list(transaction, status: Jobs::Status::Running).map(&.id).should eq [ids[0]]
        queue.list(transaction, kind: "report").map(&.id).should eq [ids[1]]
        queue.list(transaction, Jobs::Status::Queued, "mail").map(&.id).should eq [ids[3], ids[2]]
        page = queue.list(transaction, limit: 2)
        page.map(&.id).should eq [ids[3], ids[2]]
        queue.list(transaction, limit: 2, before_id: page.last.id).map(&.id).should eq [ids[1], ids[0]]
      end
    end
  end

  it "counts jobs by kind and status" do
    with_db do |db|
      db.write do |transaction|
        enqueue(transaction)
        enqueue(transaction)
        enqueue(transaction, Report.new)
        claim(transaction)
        queue.counts(transaction).should eq [
          Jobs::Count.new("mail", Jobs::Status::Queued, 1),
          Jobs::Count.new("mail", Jobs::Status::Running, 1),
          Jobs::Count.new("report", Jobs::Status::Queued, 1),
        ]
      end
    end
  end

  it "retries a dead job with one more attempt" do
    with_db do |db|
      db.write do |transaction|
        id = enqueue(transaction, Mail.new(max_attempts: 1))
        queue.retry(transaction, id).should be_false
        job = claim(transaction)
        queue.retry(transaction, id).should be_false
        queue.fail(transaction, job, "boom", 1.minute).should be_true

        later = Jobs::Queue.new(clock: -> { NOW + 1.hour })
        later.retry(transaction, id).should be_true
        info = queue.find(transaction, id) || fail "not found"
        info.status.should eq Jobs::Status::Queued
        info.run_at.should eq NOW + 1.hour
        info.max_attempts.should eq 2
        info.finished_at.should be_nil
        info.last_error.should eq "boom"
        again = claim(transaction, NOW + 1.hour)
        again.attempt.should eq 2
        again.last_attempt?.should be_true
      end
    end
  end

  it "runs a scheduled job now, keeping its attempts" do
    with_db do |db|
      db.write do |transaction|
        id = enqueue(transaction, Mail.new(max_attempts: 3))
        queue.fail(transaction, claim(transaction), "boom", 1.hour).should be_true
        queue.find(transaction, id).try(&.status).should eq Jobs::Status::Scheduled
        queue.retry(transaction, id).should be_true
        info = queue.find(transaction, id) || fail "not found"
        {info.status, info.run_at, info.max_attempts}.should eq({Jobs::Status::Queued, NOW, 3})
      end
    end
  end

  it "doesn't retry a job whose key an active job has" do
    with_db do |db|
      db.write do |transaction|
        id = enqueue(transaction, Mail.new(max_attempts: 1, key: "k"))
        queue.fail(transaction, claim(transaction), "boom", 1.minute).should be_true
        enqueue(transaction, Mail.new(key: "k"))
        queue.retry(transaction, id).should be_false
        queue.find(transaction, id).try(&.status).should eq Jobs::Status::Dead
      end
    end
  end

  it "cancels a job that didn't end, and prunes it" do
    with_db do |db|
      db.write do |transaction|
        running = enqueue(transaction)
        waiting = enqueue(transaction)
        later = queue.enqueue(transaction, Mail.new, NOW + 1.hour) || fail "not added"
        claim(transaction)
        queue.cancel(transaction, waiting).should be_true
        queue.cancel(transaction, waiting).should be_false
        queue.cancel(transaction, later).should be_true
        queue.cancel(transaction, running).should be_true
        info = queue.find(transaction, running) || fail "not found"
        {info.status, info.lease_until, info.finished_at}.should eq({Jobs::Status::Cancelled, nil, NOW})
        Jobs::Queue.new(clock: -> { NOW + 1.day }).claim(transaction, KINDS, LEASE).should be_nil

        queue.retry(transaction, waiting).should be_true
        queue.cancel(transaction, waiting).should be_true
        Jobs::Queue.new(clock: -> { NOW + 1.millisecond })
          .prune(transaction, Jobs::Status::Cancelled, Time::Span.zero, 10).should eq 3
        queue.find(transaction, waiting).should be_nil
      end
    end
  end
end
