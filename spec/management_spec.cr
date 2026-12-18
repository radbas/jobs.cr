require "./spec_helper"

private LEASE = 1.minute
private KINDS = %w[mail report]

private def queue : Jobs::Queue
  Jobs::Queue.new(clock: -> { NOW })
end

private def enqueue(connection, payload : Jobs::Payload = Mail.new(1)) : Int64
  queue.enqueue(connection, payload) || raise "duplicate key"
end

private def claim(connection, at = NOW) : Jobs::Job
  Jobs::Queue.new(clock: -> { at }).claim(connection, KINDS, LEASE) || raise "not claimed"
end

describe "Jobs::Queue management" do
  it "finds a job" do
    with_db do |db|
      db.write do |transaction|
        connection = transaction.connection
        id = queue.enqueue(connection, Mail.new(1, priority: 3, max_attempts: 4, key: "k"), NOW + 1.minute) || fail "not added"
        info = queue.find(connection, id) || fail "not found"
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
        queue.find(connection, id + 1).should be_nil
      end
    end
  end

  it "lists jobs newest first, by status and kind, in pages" do
    with_db do |db|
      db.write do |transaction|
        connection = transaction.connection
        ids = [enqueue(connection), enqueue(connection, Report.new), enqueue(connection), enqueue(connection)]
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
      db.write do |transaction|
        connection = transaction.connection
        enqueue(connection)
        enqueue(connection)
        enqueue(connection, Report.new)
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
      db.write do |transaction|
        connection = transaction.connection
        id = enqueue(connection, Mail.new(max_attempts: 1))
        queue.retry(connection, id).should be_false
        job = claim(connection)
        queue.retry(connection, id).should be_false
        queue.fail(connection, job, "boom", 1.minute).should be_true

        later = Jobs::Queue.new(clock: -> { NOW + 1.hour })
        later.retry(connection, id).should be_true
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

  it "runs a scheduled job now, keeping its attempts" do
    with_db do |db|
      db.write do |transaction|
        connection = transaction.connection
        id = enqueue(connection, Mail.new(max_attempts: 3))
        queue.fail(connection, claim(connection), "boom", 1.hour).should be_true
        queue.find(connection, id).try(&.status).should eq Jobs::Status::Scheduled
        queue.retry(connection, id).should be_true
        info = queue.find(connection, id) || fail "not found"
        {info.status, info.run_at, info.max_attempts}.should eq({Jobs::Status::Queued, NOW, 3})
      end
    end
  end

  it "doesn't retry a job whose key an active job has" do
    with_db do |db|
      db.write do |transaction|
        connection = transaction.connection
        id = enqueue(connection, Mail.new(max_attempts: 1, key: "k"))
        queue.fail(connection, claim(connection), "boom", 1.minute).should be_true
        enqueue(connection, Mail.new(key: "k"))
        queue.retry(connection, id).should be_false
        queue.find(connection, id).try(&.status).should eq Jobs::Status::Dead
      end
    end
  end

  it "cancels a job that didn't end, and prunes it" do
    with_db do |db|
      db.write do |transaction|
        connection = transaction.connection
        running = enqueue(connection)
        waiting = enqueue(connection)
        later = queue.enqueue(connection, Mail.new, NOW + 1.hour) || fail "not added"
        claim(connection)
        queue.cancel(connection, waiting).should be_true
        queue.cancel(connection, waiting).should be_false
        queue.cancel(connection, later).should be_true
        queue.cancel(connection, running).should be_true
        info = queue.find(connection, running) || fail "not found"
        {info.status, info.lease_until, info.finished_at}.should eq({Jobs::Status::Cancelled, nil, NOW})
        Jobs::Queue.new(clock: -> { NOW + 1.day }).claim(connection, KINDS, LEASE).should be_nil

        queue.retry(connection, waiting).should be_true
        queue.cancel(connection, waiting).should be_true
        Jobs::Queue.new(clock: -> { NOW + 1.millisecond })
          .prune(connection, Jobs::Status::Cancelled, Time::Span.zero, 10).should eq 3
        queue.find(connection, waiting).should be_nil
      end
    end
  end
end
