require "./spec_helper"

private LEASE = 1.minute
private KINDS = %w[mail report]

private def enqueue(db, queue, payload : Jobs::Payload = Mail.new, run_at : Time? = nil) : Int64
  db.write { |transaction| queue.enqueue(transaction.connection, payload, run_at) || raise "duplicate key" }
end

private def claim(db, queue, kinds = KINDS) : Jobs::Job?
  db.write { |transaction| queue.claim(transaction.connection, kinds, LEASE) }
end

private def next_due(db, queue, kinds = KINDS) : Time?
  db.read { |transaction| queue.next_due(transaction.connection, kinds) }
end

# A queue on a clock the spec moves.
private def queue_at(clock : Clock) : Jobs::Queue
  Jobs::Queue.new(clock: clock.to_proc)
end

describe Jobs::Queue do
  it "creates its table from the schema" do
    Jobs::Schema.sql.should start_with "CREATE TABLE IF NOT EXISTS jobs (\n"
    Jobs::Schema.sql.should_not contain "CHECK (status"
    Jobs::Schema.sql("other_jobs").should contain "CREATE INDEX IF NOT EXISTS other_jobs__ready ON other_jobs"
    expect_raises(ArgumentError) { Jobs::Schema.sql("jobs; DROP TABLE x") }
    expect_raises(ArgumentError) { Jobs::Queue.new("Jobs") }
  end

  it "creates the jobs and the schedules table" do
    with_db do |db|
      sql = "SELECT name FROM sqlite_schema WHERE type = 'table' AND name LIKE 'jobs%' ORDER BY name"
      db.read(&.query_all(sql, as: String)).should eq ["jobs", "jobs_schedules"]
      db.write { |transaction| Jobs::Schema.create(transaction.connection) }
      db.read(&.query_all(sql, as: String)).should eq ["jobs", "jobs_schedules"]
    end
    Jobs::Schema.sql("other_jobs").should contain "CREATE TABLE IF NOT EXISTS other_jobs_schedules (\n"
  end

  it "enqueues a due job queued, and a later one scheduled" do
    with_db do |db|
      queue = queue_at(Clock.new)
      row(db, enqueue(db, queue)).status.should eq "queued"
      row(db, enqueue(db, queue, run_at: NOW - 1.minute)).status.should eq "queued"
      row(db, enqueue(db, queue, run_at: NOW + 1.second)).status.should eq "scheduled"
    end
  end

  it "rolls a job back with the host's write that enqueued it" do
    with_db do |db|
      db.write(&.exec("CREATE TABLE orders (id INTEGER PRIMARY KEY)"))
      expect_raises(Exception, "payment declined") do
        db.write do |transaction|
          transaction.exec "INSERT INTO orders (id) VALUES (?)", 42
          Jobs::Queue.new.enqueue(transaction.connection, Mail.new)
          raise "payment declined"
        end
      end
      db.read(&.scalar("SELECT count(*) FROM orders")).should eq 0
      db.read(&.scalar("SELECT count(*) FROM jobs")).should eq 0
    end
  end

  it "claims by priority, then run_at, then id" do
    with_db do |db|
      queue = queue_at(Clock.new)
      late = enqueue(db, queue, run_at: NOW - 1.minute)
      early = enqueue(db, queue, run_at: NOW - 2.minutes)
      urgent = enqueue(db, queue, Mail.new(priority: 5))
      same = enqueue(db, queue, run_at: NOW - 1.minute)
      Array.new(5) { claim(db, queue).try(&.id) }.should eq [urgent, early, late, same, nil]
    end
  end

  it "claims a scheduled job once its run_at has come" do
    with_db do |db|
      clock = Clock.new
      queue = queue_at(clock)
      later = enqueue(db, queue, run_at: NOW + 1.second)
      enqueue(db, queue, Other.new)
      claim(db, queue).should be_nil
      claim(db, queue, [] of String).should be_nil
      row(db, later).status.should eq "scheduled"
      clock.now = NOW + 1.second
      claim(db, queue).try(&.id).should eq later
    end
  end

  it "doesn't let later jobs of a higher priority hide a due one" do
    with_db do |db|
      clock = Clock.new
      queue = queue_at(clock)
      later = Array.new(50) { enqueue(db, queue, Mail.new(priority: 9), NOW + 1.hour) }
      due = enqueue(db, queue)
      claim(db, queue).try(&.id).should eq due
      claim(db, queue).should be_nil
      clock.now = NOW + 1.hour
      claim(db, queue).try(&.id).should eq later.first
    end
  end

  it "makes at most a limit of due jobs queued per claim" do
    with_db do |db|
      clock = Clock.new
      queue = queue_at(clock)
      db.write do |transaction|
        (Jobs::Queue::PROMOTE_LIMIT + 2).times { queue.enqueue(transaction.connection, Mail.new, NOW + 1.second) }
      end
      clock.now = NOW + 1.second
      count = ->(status : String) { db.read(&.scalar("SELECT count(*) FROM jobs WHERE status = ?", status)) }
      claim(db, queue).should_not be_nil
      {count.call("running"), count.call("queued"), count.call("scheduled")}.should eq({1, Jobs::Queue::PROMOTE_LIMIT - 1, 2})
      claim(db, queue).should_not be_nil
      {count.call("running"), count.call("queued"), count.call("scheduled")}.should eq({2, Jobs::Queue::PROMOTE_LIMIT, 0})
    end
  end

  it "claims an expired lease and a due job by priority, too" do
    with_db do |db|
      clock = Clock.new
      queue = queue_at(clock)
      expired = enqueue(db, queue, Mail.new(priority: 1))
      claim(db, queue)
      queued = enqueue(db, queue, run_at: NOW + LEASE - 1.hour)
      clock.now = NOW + LEASE
      claim(db, queue).try(&.id).should eq expired
      urgent = enqueue(db, queue, Mail.new(priority: 2))
      clock.now = NOW + LEASE * 3
      claim(db, queue).try(&.id).should eq urgent
      claim(db, queue).try(&.id).should eq expired
      claim(db, queue).try(&.id).should eq queued
    end
  end

  it "claims across kinds by priority, then run_at, with expired leases among them" do
    with_db do |db|
      clock = Clock.new(NOW - 1.hour)
      queue = queue_at(clock)
      expired = enqueue(db, queue, Report.new(priority: 1))
      claim(db, queue)
      clock.now = NOW
      mail = enqueue(db, queue, run_at: NOW - 2.minutes)
      report = enqueue(db, queue, Report.new(priority: 1), NOW - 1.minute)
      urgent = enqueue(db, queue, Mail.new(priority: 2))
      other = enqueue(db, queue, Other.new(priority: 9), NOW - 3.minutes)
      enqueue(db, queue, Mail.new(priority: 5), NOW + 1.second)
      enqueue(db, queue, Report.new(priority: 5), NOW + 2.seconds)

      next_due(db, queue).should eq NOW - 1.hour + LEASE
      next_due(db, queue, ["other"]).should eq NOW
      next_due(db, queue, ["nothing"]).should be_nil
      Array.new(5) { claim(db, queue).try(&.id) }.should eq [urgent, expired, report, mail, nil]
      next_due(db, queue).should eq NOW + 1.second
      claim(db, queue, ["other"]).try(&.id).should eq other
    end
  end

  it "seeks each kind in its indexes instead of scanning the table" do
    with_db do |db|
      queue = Jobs::Queue.new
      stamp = Jobs.format_time(NOW)
      kinds = KINDS.to_json
      plan = ->(sql : String, args : Array(Radbas::SQLite::Argument)) do
        db.read(&.query_all("EXPLAIN QUERY PLAN #{sql}", args: args, as: {Int64, Int64, Int64, String})).map(&.[3]).join("\n")
      end
      plans = {
        claim:    plan.call(queue.claim_sql, [stamp, stamp, kinds, kinds, stamp] of Radbas::SQLite::Argument),
        promote:  plan.call(queue.promote_sql, [stamp, "mail", stamp, 10] of Radbas::SQLite::Argument),
        expire:   plan.call(queue.expire_sql, [stamp, stamp, stamp, kinds] of Radbas::SQLite::Argument),
        next_due: plan.call(queue.next_due_sql, [stamp, kinds, kinds, kinds] of Radbas::SQLite::Argument),
        prune:    plan.call(queue.prune_sql, ["succeeded", stamp, 10] of Radbas::SQLite::Argument),
      }
      plans.each_value { |steps| steps.should_not match(/\bSCAN (jobs|j)\b/) }
      plans[:claim].should contain "INDEX jobs__ready"
      plans[:claim].should contain "INDEX jobs__lease"
      plans[:promote].should contain "INDEX jobs__scheduled"
      plans[:next_due].should contain "INDEX jobs__ready"
      plans[:next_due].should contain "INDEX jobs__scheduled"
      plans[:prune].should contain "INDEX jobs__finished"
    end
  end

  it "hands out the job with its payload and a lease" do
    with_db do |db|
      queue = queue_at(Clock.new)
      id = enqueue(db, queue, Mail.new(7, max_attempts: 3))
      job = claim(db, queue) || fail "not claimed"
      job.id.should eq id
      job.kind.should eq "mail"
      Mail.from_json(job.raw_payload).n.should eq 7
      job.attempt.should eq 1
      job.max_attempts.should eq 3
      job.run_at.should eq NOW
      job.lease_until.should eq NOW + LEASE
      row(db, job.id).status.should eq "running"
    end
  end

  it "claims a job again when its lease expired, and ends it dead after the last attempt" do
    with_db do |db|
      clock = Clock.new
      queue = queue_at(clock)
      id = enqueue(db, queue, Mail.new(max_attempts: 2))
      claim(db, queue).try(&.attempt).should eq 1
      clock.now = NOW + LEASE - 1.millisecond
      claim(db, queue).should be_nil

      clock.now = NOW + LEASE
      second = claim(db, queue) || fail "not claimed again"
      second.attempt.should eq 2
      row(db, id).last_error.should eq "lease expired"

      clock.now = NOW + LEASE * 3
      claim(db, queue).should be_nil
      dead = row(db, id)
      dead.status.should eq "dead"
      dead.lease_until.should be_nil
      dead.finished_at.should eq Jobs.format_time(NOW + LEASE * 3)
    end
  end

  it "fences a stale attempt out" do
    with_db do |db|
      clock = Clock.new
      queue = queue_at(clock)
      enqueue(db, queue)
      stale = claim(db, queue) || fail "not claimed"
      clock.now = NOW + LEASE
      current = claim(db, queue) || fail "not claimed again"
      db.write do |transaction|
        connection = transaction.connection
        queue.extend(connection, stale, LEASE).should be_false
        queue.succeed(connection, stale).should be_false
        queue.fail(connection, stale, "boom", 1.second).should be_false
        queue.snooze(connection, stale, 1.second).should be_false
        queue.discard(connection, stale, "gone").should be_false
        expect_raises(Jobs::Cancelled) { stale.complete(connection) }
        queue.extend(connection, current, LEASE * 2).should be_true
      end
      row(db, current.id).lease_until.should eq Jobs.format_time(NOW + LEASE * 3)
      db.write { |transaction| current.complete(transaction.connection) }
      row(db, current.id).status.should eq "succeeded"
      current.completed?.should be_true
      db.write { |transaction| queue.succeed(transaction.connection, current).should be_false }
    end
  end

  it "retries a failed job after its delay, then ends it dead" do
    with_db do |db|
      clock = Clock.new
      queue = queue_at(clock)
      id = enqueue(db, queue, Mail.new(max_attempts: 2))
      first = claim(db, queue) || fail "not claimed"
      db.write { |transaction| queue.fail(transaction.connection, first, "boom (Exception)", 10.seconds).should be_true }
      failed = row(db, id)
      failed.status.should eq "scheduled"
      failed.run_at.should eq Jobs.format_time(NOW + 10.seconds)
      failed.last_error.should eq "boom (Exception)"
      failed.lease_until.should be_nil
      failed.finished_at.should be_nil

      clock.now = NOW + 9.seconds
      claim(db, queue).should be_nil
      next_due(db, queue).should eq NOW + 10.seconds
      clock.now = NOW + 10.seconds
      second = claim(db, queue) || fail "not retried"
      db.write { |transaction| queue.fail(transaction.connection, second, "again", 10.seconds).should be_true }
      dead = row(db, id)
      dead.status.should eq "dead"
      dead.attempts.should eq 2
      dead.last_error.should eq "again"
      dead.finished_at.should eq Jobs.format_time(NOW + 10.seconds)
      clock.now = NOW + 1.day
      claim(db, queue).should be_nil
    end
  end

  it "fails a job without delay queued, in milliseconds" do
    with_db do |db|
      queue = queue_at(Clock.new(NOW + 0.7.milliseconds))
      queue.now.should eq NOW
      ids = [enqueue(db, queue), enqueue(db, queue)]
      db.write do |transaction|
        connection = transaction.connection
        [Time::Span.zero, 0.9.milliseconds].each do |delay|
          job = queue.claim(connection, KINDS, LEASE) || fail "not claimed"
          queue.fail(connection, job, "boom", delay).should be_true
        end
      end
      ids.map { |id| {row(db, id).status, row(db, id).run_at} }.should eq [{"queued", Jobs.format_time(NOW)}] * 2
    end
  end

  it "tells when the next job is due" do
    with_db do |db|
      clock = Clock.new
      queue = queue_at(clock)
      next_due(db, queue).should be_nil
      enqueue(db, queue, run_at: NOW + 1.hour)
      enqueue(db, queue, Other.new, NOW - 1.hour)
      enqueue(db, queue, run_at: NOW + 30.minutes)
      next_due(db, queue).should eq NOW + 30.minutes
      clock.now = NOW + 30.minutes
      claim(db, queue)
      next_due(db, queue).should eq NOW + 30.minutes + LEASE
      enqueue(db, queue)
      next_due(db, queue).should eq NOW + 30.minutes
      # a job queued on a clock ahead of this one is due all the same
      enqueue(db, queue_at(Clock.new(NOW + 1.hour)))
      clock.now = NOW
      next_due(db, queue).should eq NOW
    end
  end

  it "prunes the jobs of a status that finished before an age, a limit at a time" do
    with_db do |db|
      clock = Clock.new
      queue = queue_at(clock)
      db.write do |transaction|
        connection = transaction.connection
        5.times { queue.enqueue(connection, Mail.new) }
        connection.exec "UPDATE jobs SET status = 'succeeded', finished_at = ?", Jobs.format_time(NOW)
        dead = queue.enqueue(connection, Mail.new) || fail "not added"
        connection.exec "UPDATE jobs SET status = 'dead', finished_at = ? WHERE id = ?", Jobs.format_time(NOW), dead
        waiting = queue.enqueue(connection, Mail.new) || fail "not added"

        succeeded = Jobs::Status::Succeeded
        queue.prune(connection, succeeded, 1.hour, 10).should eq 0
        clock.now = NOW + 1.hour + 1.millisecond
        Array.new(4) { queue.prune(connection, succeeded, 1.hour, 2) }.should eq [2, 2, 1, 0]
        queue.find(connection, dead).should_not be_nil
        queue.find(connection, waiting).should_not be_nil
        queue.prune(connection, Jobs::Status::Queued, Time::Span.zero, 10).should eq 0
        queue.prune(connection, Jobs::Status::Dead, 1.hour, 10).should eq 1
      end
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

describe Jobs::Retention do
  it "keeps the final statuses for their ages, nil for good" do
    Jobs::Retention.new.ages.should eq [
      {Jobs::Status::Succeeded, 1.day},
      {Jobs::Status::Cancelled, 1.day},
      {Jobs::Status::Dead, 7.days},
    ]
    Jobs::Retention.new(succeeded: 1.hour, dead: nil).ages.should eq [
      {Jobs::Status::Succeeded, 1.hour},
      {Jobs::Status::Cancelled, 1.day},
    ]
    expect_raises(ArgumentError) { Jobs::Retention.new(dead: -1.second) }
  end
end

describe "Jobs::Queue handler control" do
  it "discards a job: dead at once, whatever attempts are left" do
    with_db do |db|
      queue = queue_at(Clock.new)
      id = enqueue(db, queue)
      job = claim(db, queue) || fail "not claimed"
      db.write { |transaction| queue.discard(transaction.connection, job, "gone").should be_true }
      dead = row(db, id)
      dead.status.should eq "dead"
      dead.last_error.should eq "gone"
      dead.finished_at.should eq Jobs.format_time(NOW)
    end
  end

  it "snoozes a job without using up an attempt, and keeps the fence" do
    with_db do |db|
      clock = Clock.new
      queue = queue_at(clock)
      id = enqueue(db, queue, Mail.new(max_attempts: 1))
      first = claim(db, queue) || fail "not claimed"
      db.write { |transaction| queue.snooze(transaction.connection, first, 1.hour).should be_true }
      snoozed = row(db, id)
      snoozed.status.should eq "scheduled"
      snoozed.run_at.should eq Jobs.format_time(NOW + 1.hour)
      snoozed.lease_until.should be_nil
      clock.now = NOW + 59.minutes
      claim(db, queue).should be_nil

      clock.now = NOW + 1.hour
      second = claim(db, queue) || fail "not claimed again"
      second.attempt.should eq 1
      second.claim.should eq 2
      second.last_attempt?.should be_true
      db.write do |transaction|
        connection = transaction.connection
        queue.extend(connection, first, LEASE).should be_false
        queue.succeed(connection, first).should be_false
        queue.snooze(connection, second, Time::Span.zero).should be_true
      end
      row(db, id).status.should eq "queued"
    end
  end
end

describe "Jobs::Queue keys" do
  it "keeps a key while the job is active, then frees it" do
    with_db do |db|
      clock = Clock.new
      queue = queue_at(clock)
      db.write do |transaction|
        connection = transaction.connection
        keyed = Mail.new(key: "sync:1")
        first = queue.enqueue(connection, keyed, NOW + 1.minute) || fail "not added"
        queue.find(connection, first).try(&.key).should eq "sync:1"
        # scheduled, queued, running and scheduled for a retry
        queue.enqueue(connection, keyed).should be_nil
        queue.enqueue(connection, Report.new(key: "sync:1")).should be_nil
        queue.enqueue(connection, Mail.new(key: "sync:2")).should_not be_nil
        queue.enqueue(connection, Mail.new).should_not be_nil
        queue.enqueue(connection, Mail.new).should_not be_nil

        clock.now = NOW + 1.minute
        queue.claim(connection, ["mail"], LEASE).try(&.id).should_not eq first
        queue.claim(connection, ["mail"], LEASE).try(&.id).should_not eq first
        queue.claim(connection, ["mail"], LEASE).try(&.id).should_not eq first
        queue.find(connection, first).try(&.status).should eq Jobs::Status::Queued
        queue.enqueue(connection, keyed).should be_nil
        job = queue.claim(connection, ["mail"], LEASE) || fail "not claimed"
        job.id.should eq first
        queue.enqueue(connection, keyed).should be_nil
        queue.fail(connection, job, "boom", 30.seconds).should be_true
        queue.enqueue(connection, keyed).should be_nil

        clock.now = NOW + 1.minute + 30.seconds
        again = queue.claim(connection, ["mail"], LEASE) || fail "not claimed again"
        again.id.should eq first
        queue.succeed(connection, again).should be_true
        queue.enqueue(connection, keyed).should_not be_nil
      end
    end
  end
end

private HOURLY = Jobs::Interval.new(1.hour)

private def find_schedule(queue, connection, name) : Jobs::ScheduleInfo
  queue.find_schedule(connection, name) || fail "no schedule #{name}"
end

describe "Jobs::Queue schedules" do
  it "stores a schedule with its payload's settings, and keeps its next time while it stays the same" do
    with_db do |db|
      clock = Clock.new
      queue = queue_at(clock)
      db.write do |transaction|
        connection = transaction.connection
        queue.schedule(connection, "report", HOURLY, Report.new(1, priority: 3, key: "k"))
        stored = find_schedule(queue, connection, "report")
        stored.raw_schedule.should eq %({"every":3600,"offset":0,"type":"interval"})
        stored.schedule.should eq HOURLY
        stored.kind.should eq "report"
        stored.payload["n"].should eq 1
        {stored.priority, stored.max_attempts, stored.key}.should eq({3, 5, "k"})
        stored.catch_up.should be_false
        stored.next_at.should eq Time.utc(2026, 12, 1, 10)
        stored.last_at.should be_nil
        stored.created_at.should eq NOW

        # the same schedule a day later, at the next start
        later = NOW + 1.day
        clock.now = later
        queue.schedule(connection, "report", HOURLY, Mail.new(max_attempts: 2), catch_up: true)
        kept = find_schedule(queue, connection, "report")
        kept.next_at.should eq stored.next_at
        {kept.kind, kept.priority, kept.max_attempts, kept.key, kept.catch_up}.should eq({"mail", 0, 2, nil, true})
        {kept.created_at, kept.updated_at}.should eq({NOW, later})

        queue.schedule(connection, "report", Jobs::Interval.new(1.hour, 15.minutes), Mail.new)
        find_schedule(queue, connection, "report").next_at.should eq later + 45.minutes

        expect_raises(ArgumentError) { queue.schedule(connection, "x", HOURLY, Mail.new(max_attempts: 0)) }
      end
    end
  end

  it "lists, finds and deletes schedules" do
    with_db do |db|
      queue = queue_at(Clock.new)
      db.write do |transaction|
        connection = transaction.connection
        queue.next_tick(connection, [] of String).should be_nil
        queue.schedule(connection, "b", HOURLY, Mail.new)
        queue.schedule(connection, "a", Jobs::Interval.new(1.day), Mail.new)
        queue.schedules(connection).map(&.name).should eq ["a", "b"]
        queue.next_tick(connection, [] of String).should eq Time.utc(2026, 12, 1, 10)
        queue.next_tick(connection, ["b"]).should eq Time.utc(2026, 12, 2)

        queue.unschedule(connection, "b").should be_true
        queue.unschedule(connection, "b").should be_false
        queue.find_schedule(connection, "b").should be_nil
        queue.next_tick(connection, [] of String).should eq Time.utc(2026, 12, 2)
      end
    end
  end

  it "tells which schedules are due, the earliest first" do
    with_db do |db|
      queue = queue_at(Clock.new)
      db.write do |transaction|
        connection = transaction.connection
        queue.schedule(connection, "daily", Jobs::Interval.new(1.day), Mail.new)
        queue.schedule(connection, "hourly", HOURLY, Mail.new)
        queue.schedule(connection, "minutely", Jobs::Interval.new(1.minute), Mail.new)
        none = [] of String
        queue.due_schedules(connection, NOW, none, 10).should be_empty
        queue.due_schedules(connection, NOW + 30.minutes, none, 10).map(&.name).should eq ["minutely", "hourly"]
        queue.due_schedules(connection, NOW + 30.minutes, ["minutely"], 10).map(&.name).should eq ["hourly"]
        queue.due_schedules(connection, NOW + 30.minutes, none, 1).map(&.name).should eq ["minutely"]
      end
    end
  end

  it "advances a schedule only from its next time" do
    with_db do |db|
      queue = queue_at(Clock.new)
      db.write do |transaction|
        connection = transaction.connection
        queue.schedule(connection, "report", HOURLY, Mail.new)
        at = find_schedule(queue, connection, "report").next_at
        queue.advance(connection, "report", at, at + 1.hour, at).should be_true
        queue.advance(connection, "report", at, at + 1.hour, at).should be_false
        queue.advance(connection, "missing", at, at + 1.hour, nil).should be_false

        queue.advance(connection, "report", at + 1.hour, at + 2.hours, nil).should be_true
        advanced = find_schedule(queue, connection, "report")
        {advanced.next_at, advanced.last_at}.should eq({at + 2.hours, at})
      end
    end
  end

  it "enqueues the job of a schedule with its settings, unless its key is taken" do
    with_db do |db|
      queue = queue_at(Clock.new)
      db.write do |transaction|
        connection = transaction.connection
        queue.schedule(connection, "report", HOURLY, Report.new(1, priority: 2, key: "report"))
        schedule = find_schedule(queue, connection, "report")
        at = NOW - 1.minute
        id = queue.enqueue_scheduled(connection, schedule, at) || fail "not enqueued"
        queue.enqueue_scheduled(connection, schedule, at + 1.hour).should be_nil

        job = queue.find(connection, id) || fail "not found"
        {job.kind, job.priority, job.run_at, job.key, job.status}.should eq({"report", 2, at, "report", Jobs::Status::Queued})
        job.payload["n"].should eq 1
      end
    end
  end
end
