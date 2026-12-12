require "./spec_helper"

private LEASE = 1.minute
private KINDS = %w[mail report]

# A backoff of exactly 10, 20, 40, … seconds.
private def queue : Jobs::Queue
  Jobs::Queue.new(backoff: Jobs::Backoff.new(jitter: 0.0))
end

private def enqueue(db, kind = "mail", run_at = NOW, priority = 0, max_attempts = 5, key = nil) : Int64
  db.using_connection do |connection|
    queue.enqueue(connection, kind, payload, NOW, run_at, priority, max_attempts, key) || raise "duplicate key"
  end
end

private def claim(db, now = NOW, kinds = KINDS) : Jobs::Job?
  db.using_connection { |connection| queue.claim(connection, now, LEASE, kinds) }
end

describe Jobs::Queue do
  it "creates its table from the schema" do
    Jobs::Schema.sql.should start_with "CREATE TABLE jobs (\n"
    Jobs::Schema.sql("other_jobs").should contain "CREATE INDEX other_jobs__due ON other_jobs"
    expect_raises(ArgumentError) { Jobs::Schema.sql("jobs; DROP TABLE x") }
    expect_raises(ArgumentError) { Jobs::Queue.new("Jobs") }
  end

  it "claims by priority, then run_at, then id" do
    with_db do |db|
      late = enqueue(db, run_at: NOW - 1.minute)
      early = enqueue(db, run_at: NOW - 2.minutes)
      urgent = enqueue(db, priority: 5)
      same = enqueue(db, run_at: NOW - 1.minute)
      [claim(db), claim(db), claim(db), claim(db), claim(db)].map(&.try(&.id)).should eq [urgent, early, late, same, nil]
    end
  end

  it "claims an expired lease and a due job by priority, too" do
    with_db do |db|
      expired = enqueue(db, priority: 1)
      claim(db)
      queued = enqueue(db, run_at: NOW + LEASE - 1.hour)
      claim(db, NOW + LEASE).try(&.id).should eq expired
      urgent = enqueue(db, priority: 2)
      claim(db, NOW + LEASE * 3).try(&.id).should eq urgent
      claim(db, NOW + LEASE * 3).try(&.id).should eq expired
      claim(db, NOW + LEASE * 3).try(&.id).should eq queued
    end
  end

  it "uses its indexes to claim and to tell when the next job is due" do
    with_db do |db|
      plan = ->(sql : String) do
        db.query_all("EXPLAIN QUERY PLAN #{sql}", "x", NOW.to_s, as: {Int64, Int64, Int64, String}).map(&.[3]).join("\n")
      end
      plan.call("SELECT min(run_at) FROM jobs WHERE status IN ('queued', 'failed') AND kind IN (?) AND ? IS NOT NULL")
        .should contain "INDEX jobs__run_at"
      plan.call("SELECT id FROM jobs WHERE status IN ('queued', 'failed') AND kind IN (?) AND run_at <= ? " \
                "ORDER BY priority DESC, run_at, id LIMIT 1").should contain "COVERING INDEX jobs__due"
    end
  end

  it "hands out the job with its payload and a lease" do
    with_db do |db|
      id = db.using_connection do |connection|
        queue.enqueue(connection, "mail", payload({"to" => JSON::Any.new("a@example.com")}), NOW, max_attempts: 3)
      end
      job = claim(db) || fail "not claimed"
      job.id.should eq id
      job.kind.should eq "mail"
      job.payload["to"].should eq "a@example.com"
      job.attempt.should eq 1
      job.max_attempts.should eq 3
      job.run_at.should eq NOW
      job.lease_until.should eq NOW + LEASE
      row(db, job.id).status.should eq "running"
    end
  end

  it "ignores a duplicate key" do
    with_db do |db|
      enqueue(db, key: "k")
      db.using_connection { |connection| queue.enqueue(connection, "mail", payload, NOW, key: "k") }.should be_nil
      db.using_connection { |connection| queue.enqueue(connection, "mail", payload, NOW) }.should_not be_nil
      db.using_connection { |connection| queue.enqueue(connection, "mail", payload, NOW) }.should_not be_nil
    end
  end

  it "doesn't claim jobs before run_at, or of other kinds" do
    with_db do |db|
      later = enqueue(db, run_at: NOW + 1.second)
      enqueue(db, kind: "other")
      claim(db).should be_nil
      claim(db, kinds: [] of String).should be_nil
      claim(db, NOW + 1.second).try(&.id).should eq later
    end
  end

  it "claims a job again when its lease expired, and ends it dead after the last attempt" do
    with_db do |db|
      id = enqueue(db, max_attempts: 2)
      claim(db).try(&.attempt).should eq 1
      claim(db, NOW + LEASE - 1.millisecond).should be_nil

      second = claim(db, NOW + LEASE) || fail "not claimed again"
      second.attempt.should eq 2
      row(db, id).last_error.should eq "lease expired"

      claim(db, NOW + LEASE * 3).should be_nil
      dead = row(db, id)
      dead.status.should eq "dead"
      dead.lease_until.should be_nil
      dead.finished_at.should_not be_nil
    end
  end

  it "fences a stale attempt out" do
    with_db do |db|
      enqueue(db)
      stale = claim(db) || fail "not claimed"
      current = claim(db, NOW + LEASE) || fail "not claimed again"
      db.using_connection do |connection|
        queue.extend(connection, stale, NOW + LEASE * 2).should be_false
        queue.succeed(connection, stale, NOW).should be_false
        queue.fail(connection, stale, "boom", NOW).should be_false
        queue.extend(connection, current, NOW + LEASE * 3).should be_true
      end
      row(db, current.id).lease_until.should eq Jobs.format_time(NOW + LEASE * 3)
      db.using_connection { |connection| queue.succeed(connection, current, NOW).should be_true }
      row(db, current.id).status.should eq "succeeded"
      db.using_connection { |connection| queue.succeed(connection, current, NOW).should be_false }
    end
  end

  it "retries a failed job after the backoff, then ends it dead" do
    with_db do |db|
      id = enqueue(db, max_attempts: 2)
      first = claim(db) || fail "not claimed"
      db.using_connection { |connection| queue.fail(connection, first, "boom (Exception)", NOW).should be_true }
      failed = row(db, id)
      failed.status.should eq "failed"
      failed.run_at.should eq Jobs.format_time(NOW + 10.seconds)
      failed.last_error.should eq "boom (Exception)"
      failed.lease_until.should be_nil
      failed.finished_at.should be_nil

      claim(db, NOW + 9.seconds).should be_nil
      db.using_connection { |connection| queue.next_due(connection, KINDS) }.should eq NOW + 10.seconds
      second = claim(db, NOW + 10.seconds) || fail "not retried"
      db.using_connection { |connection| queue.fail(connection, second, "again", NOW + 10.seconds).should be_true }
      dead = row(db, id)
      dead.status.should eq "dead"
      dead.attempts.should eq 2
      dead.last_error.should eq "again"
      dead.finished_at.should eq Jobs.format_time(NOW + 10.seconds)
      claim(db, NOW + 1.day).should be_nil
    end
  end

  it "tells when the next job is due" do
    with_db do |db|
      db.using_connection { |connection| queue.next_due(connection, KINDS) }.should be_nil
      enqueue(db, run_at: NOW + 1.hour)
      enqueue(db, kind: "other", run_at: NOW - 1.hour)
      enqueue(db, run_at: NOW + 30.minutes)
      db.using_connection { |connection| queue.next_due(connection, KINDS) }.should eq NOW + 30.minutes
      claim(db, NOW + 30.minutes)
      db.using_connection { |connection| queue.next_due(connection, KINDS) }.should eq NOW + 30.minutes + LEASE
    end
  end

  it "prunes finished jobs, which frees their keys" do
    with_db do |db|
      done = enqueue(db, key: "k")
      dead = enqueue(db, max_attempts: 1)
      waiting = enqueue(db)
      db.using_connection do |connection|
        jobs = [queue.claim(connection, NOW, LEASE, KINDS), queue.claim(connection, NOW, LEASE, KINDS)].compact
        jobs.map(&.id).should eq [done, dead]
        queue.succeed(connection, jobs[0], NOW)
        queue.fail(connection, jobs[1], "boom", NOW)

        queue.prune(connection, NOW).should eq 0
        queue.prune(connection, NOW + 1.millisecond).should eq 2
        queue.enqueue(connection, "mail", payload, NOW, key: "k").should_not be_nil
      end
      row(db, waiting).status.should eq "queued"
    end
  end
end

describe Jobs::Backoff do
  it "doubles up to the cap" do
    backoff = Jobs::Backoff.new(10.seconds, 1.minute, jitter: 0.0)
    (1..5).map { |attempt| backoff.delay(attempt) }.should eq [10.seconds, 20.seconds, 40.seconds, 1.minute, 1.minute]
    backoff.delay(1000).should eq 1.minute
  end

  it "spreads the delay by the jitter" do
    delays = (1..50).map { Jobs::Backoff.new(10.seconds, random: Random.new(42)).delay(1) }
    delays.uniq.size.should eq 1
    spread = (1..200).map { Jobs::Backoff.new(10.seconds).delay(1) }
    spread.all? { |delay| 8.seconds <= delay <= 12.seconds }.should be_true
    spread.uniq.size.should be > 1
  end
end

describe "Jobs::Queue handler control" do
  it "discards a job: dead at once, whatever attempts are left" do
    with_db do |db|
      id = enqueue(db, max_attempts: 5)
      job = claim(db) || fail "not claimed"
      db.using_connection { |connection| queue.discard(connection, job, "gone", NOW).should be_true }
      dead = row(db, id)
      dead.status.should eq "dead"
      dead.last_error.should eq "gone"
      dead.finished_at.should eq Jobs.format_time(NOW)
    end
  end

  it "snoozes a job without using up an attempt, and keeps the fence" do
    with_db do |db|
      id = enqueue(db, max_attempts: 1)
      first = claim(db) || fail "not claimed"
      db.using_connection { |connection| queue.snooze(connection, first, NOW + 1.hour, NOW).should be_true }
      snoozed = row(db, id)
      snoozed.status.should eq "queued"
      snoozed.run_at.should eq Jobs.format_time(NOW + 1.hour)
      snoozed.lease_until.should be_nil
      claim(db, NOW + 59.minutes).should be_nil

      second = claim(db, NOW + 1.hour) || fail "not claimed again"
      second.attempt.should eq 1
      second.claim.should eq 2
      second.max_attempts.should eq 1
      second.last_attempt?.should be_true
      db.using_connection do |connection|
        queue.extend(connection, first, NOW + 2.hours).should be_false
        queue.succeed(connection, first, NOW).should be_false
        queue.succeed(connection, second, NOW + 1.hour).should be_true
      end
    end
  end

  it "fails with the backoff it is given" do
    with_db do |db|
      id = enqueue(db)
      job = claim(db) || fail "not claimed"
      db.using_connection do |connection|
        queue.fail(connection, job, "boom", NOW, Jobs::Backoff.new(1.minute, jitter: 0.0)).should be_true
      end
      row(db, id).run_at.should eq Jobs.format_time(NOW + 1.minute)
    end
  end
end

describe "Jobs::Queue keys" do
  it "keeps a key unique while active, then frees it" do
    with_db do |db|
      db.using_connection do |connection|
        active = Jobs::Unique::WhileActive
        first = queue.enqueue(connection, "mail", payload, NOW, key: "sync:1", unique: active) || fail "not added"
        queue.enqueue(connection, "mail", payload, NOW, key: "sync:1", unique: active).should be_nil
        # another key is separate
        queue.enqueue(connection, "other", payload, NOW, key: "sync:2", unique: active).should_not be_nil

        job = queue.claim(connection, NOW, LEASE, KINDS) || fail "not claimed"
        job.id.should eq first
        queue.enqueue(connection, "mail", payload, NOW, key: "sync:1", unique: active).should be_nil
        queue.fail(connection, job, "boom", NOW).should be_true
        queue.enqueue(connection, "mail", payload, NOW, key: "sync:1", unique: active).should be_nil

        again = queue.claim(connection, NOW + 1.minute, LEASE, KINDS) || fail "not claimed again"
        again.id.should eq first
        queue.succeed(connection, again, NOW + 1.minute).should be_true
        queue.enqueue(connection, "mail", payload, NOW, key: "sync:1", unique: active).should_not be_nil
      end
    end
  end

  it "keeps a key unique until pruned by default, also against a key that is unique while active" do
    with_db do |db|
      db.using_connection do |connection|
        queue.enqueue(connection, "mail", payload, NOW, key: "k").should_not be_nil
        job = queue.claim(connection, NOW, LEASE, KINDS) || fail "not claimed"
        queue.succeed(connection, job, NOW).should be_true
        queue.enqueue(connection, "mail", payload, NOW, key: "k").should be_nil
        queue.enqueue(connection, "mail", payload, NOW, key: "k", unique: Jobs::Unique::WhileActive).should be_nil
      end
    end
  end
end
