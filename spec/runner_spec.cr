require "./spec_helper"

private def enqueue(db, kind = "mail", max_attempts = 5) : Int64
  db.using_connection do |connection|
    Jobs::Queue.new.enqueue(connection, kind, payload, Time.utc, max_attempts: max_attempts) || raise "duplicate key"
  end
end

private def runner(
  db,
  workers = 2,
  lease = 1.minute,
  poll = 10.milliseconds,
  backoff = Jobs::Backoff.new(1.millisecond, 1.millisecond),
  clock = -> { Time.utc },
) : Jobs::Runner
  Jobs::Runner.new(Jobs::DatabaseConnector.new(db), Jobs::Queue.new(backoff: backoff), workers, lease, poll, clock: clock)
end

# A connector whose transactions fail while *failing* is set.
private class FlakyConnector
  include Jobs::Connector

  getter failing = Atomic(Bool).new(false)

  def initialize(@inner : Jobs::DatabaseConnector)
  end

  def transaction(& : DB::Connection ->) : Nil
    raise DB::Error.new("the disk is gone") if @failing.get
    @inner.transaction { |connection| yield connection }
  end

  def read(& : DB::Connection ->) : Nil
    @inner.read { |connection| yield connection }
  end
end

private struct Greeting
  include JSON::Serializable
  include Radbas::Jobs::Payload

  getter name : String

  def initialize(@name : String)
  end
end

# Runs *runner* while the block runs.
private def running(runner : Jobs::Runner, &)
  runner.start
  yield
ensure
  runner.stop(5.seconds)
end

describe Jobs::Runner do
  it "runs a job and records that it succeeded" do
    with_db do |db|
      seen = Channel(Jobs::Job).new(1)
      id = enqueue(db)
      running(runner(db).handle("mail") { |job| seen.send(job) }) do
        seen.receive.id.should eq id
        eventually { row(db, id).status == "succeeded" }
      end
    end
  end

  it "retries a failing job after the backoff, until it is dead" do
    with_db do |db|
      attempts = Atomic(Int32).new(0)
      id = enqueue(db, max_attempts: 3)
      running(runner(db).handle("mail") { attempts.add(1); raise "boom" }) do
        eventually { row(db, id).status == "dead" }
      end
      attempts.get.should eq 3
      dead = row(db, id)
      dead.attempts.should eq 3
      dead.last_error.should eq "boom (Exception)"
    end
  end

  it "cancels the run when the lease is lost" do
    with_db do |db|
      started = Channel(Nil).new(1)
      cancelled = Channel(Bool).new(1)
      id = enqueue(db)
      handler = Jobs::ProcHandler.new(->(_job : Jobs::Job, context : Jobs::RunContext) do
        started.send(nil)
        deadline = Time.instant + 5.seconds
        until context.cancelled? || Time.instant > deadline
          sleep 10.milliseconds
        end
        cancelled.send(context.cancelled?)
      end)
      running(runner(db, lease: 300.milliseconds).handle("mail", handler)) do
        started.receive
        # another worker took the job over
        db.exec("UPDATE jobs SET claims = claims + 1 WHERE id = ?", id)
        cancelled.receive.should be_true
      end
      row(db, id).status.should eq "running"
    end
  end

  it "extends the lease of a long job" do
    with_db do |db|
      id = enqueue(db)
      done = Channel(Nil).new(1)
      running(runner(db, lease: 300.milliseconds).handle("mail") { sleep 600.milliseconds; done.send(nil) }) do
        done.receive
        eventually { row(db, id).status == "succeeded" }
      end
      row(db, id).attempts.should eq 1
    end
  end

  it "waits for running jobs when it stops" do
    with_db do |db|
      started = Channel(Nil).new(1)
      id = enqueue(db)
      runner = runner(db).handle("mail") do |_job, context|
        started.send(nil)
        sleep 300.milliseconds
        context.cancelled?.should be_true
      end
      runner.start
      started.receive
      runner.stop(5.seconds)
      row(db, id).status.should eq "succeeded"
      runner.stopping?.should be_true
    end
  end

  it "leaves jobs of kinds without a handler queued" do
    with_db do |db|
      other = enqueue(db, kind: "other")
      mail = enqueue(db)
      running(runner(db).handle("mail") { }) do
        eventually { row(db, mail).status == "succeeded" }
      end
      queued = row(db, other)
      queued.status.should eq "queued"
      queued.attempts.should eq 0
    end
  end

  it "sleeps while idle, for up to the poll interval" do
    with_db do |db|
      seen = Channel(Nil).new(1)
      running(runner(db, poll: 1.hour).handle("mail") { seen.send(nil) }) do
        sleep 50.milliseconds
        enqueue(db)
        select
        when seen.receive
          fail "ran before the notification"
        when timeout(100.milliseconds)
        end
      end
    end
  end

  it "wakes on notify" do
    with_db do |db|
      seen = Channel(Nil).new(1)
      runner = runner(db, poll: 1.hour).handle("mail") { seen.send(nil) }
      running(runner) do
        sleep 50.milliseconds
        enqueue(db)
        runner.notify
        select
        when seen.receive
        when timeout(2.seconds)
          fail "not woken"
        end
      end
    end
  end

  it "ends a discarded job dead at once" do
    with_db do |db|
      id = enqueue(db, max_attempts: 5)
      running(runner(db).handle("mail") { raise Jobs::Discard.new("gone") }) do
        eventually { row(db, id).status == "dead" }
      end
      dead = row(db, id)
      dead.attempts.should eq 1
      dead.last_error.should eq "gone (Radbas::Jobs::Discard)"
    end
  end

  it "puts a snoozed job back without using up an attempt" do
    with_db do |db|
      id = enqueue(db, max_attempts: 1)
      now = Time.utc.at_beginning_of_second + 1.second
      running(runner(db, clock: -> { now }).handle("mail") { raise Jobs::Snooze.new(1.hour) }) do
        eventually { row(db, id).run_at == Jobs.format_time(now + 1.hour) }
      end
      snoozed = row(db, id)
      snoozed.status.should eq "queued"
      snoozed.attempts.should eq 0
      db.scalar("SELECT max_attempts FROM jobs WHERE id = ?", id).should eq 1
    end
  end

  it "fails with the backoff of the kind" do
    with_db do |db|
      id = enqueue(db, max_attempts: 2)
      slow = Jobs::Backoff.new(1.hour)
      fast = Jobs::Backoff.new(1.millisecond, 1.millisecond)
      running(runner(db, backoff: slow).handle("mail", fast) { raise "boom" }) do
        eventually { row(db, id).status == "dead" }
      end
      row(db, id).attempts.should eq 2
    end
  end

  it "doesn't use up an attempt of a run cancelled by the stop" do
    with_db do |db|
      started = Channel(Nil).new(1)
      id = enqueue(db, max_attempts: 1)
      runner = runner(db).handle("mail") do |_job, context|
        started.send(nil)
        loop do
          context.check!
          sleep 10.milliseconds
        end
      end
      runner.start
      started.receive
      runner.stop(5.seconds)
      queued = row(db, id)
      queued.status.should eq "queued"
      queued.attempts.should eq 0
      db.scalar("SELECT max_attempts FROM jobs WHERE id = ?", id).should eq 1
    end
  end

  it "refuses to start without workers, or twice" do
    with_db do |db|
      expect_raises(ArgumentError) { runner(db, workers: 0).start }
      runner = runner(db, workers: 1)
      running(runner) do
        expect_raises(ArgumentError) { runner.start }
        expect_raises(ArgumentError) { runner.handle("mail") { } }
        expect_raises(ArgumentError) { runner.around { } }
      end
    end
  end

  it "cancels the run once its lease expired while it couldn't be extended" do
    with_db do |db|
      started = Channel(Nil).new(1)
      cancelled = Channel(Bool).new(1)
      id = enqueue(db)
      connector = FlakyConnector.new(Jobs::DatabaseConnector.new(db))
      runner = Jobs::Runner.new(connector, Jobs::Queue.new, 1, 300.milliseconds, 10.milliseconds)
      runner.handle("mail") do |_job, context|
        started.send(nil)
        deadline = Time.instant + 5.seconds
        until context.cancelled? || Time.instant > deadline
          sleep 10.milliseconds
        end
        cancelled.send(context.cancelled?)
      end
      running(runner) do
        started.receive
        connector.failing.set(true)
        cancelled.receive.should be_true
      end
      row(db, id).status.should eq "running"
    end
  end

  it "runs every job inside the around blocks, the first outermost" do
    with_db do |db|
      calls = Channel(String).new(10)
      id = db.using_connection { |connection| Jobs::Queue.new.enqueue(connection, Greeting.new("John")) }
      runner = runner(db, workers: 1)
        .around { |job, _context, call| calls.send("outer #{job.kind}"); call.call; calls.send("outer done") }
        .around { |_job, _context, call| calls.send("inner"); call.call }
        .handle(Greeting) { |greeting| calls.send("hello #{greeting.name}") }
      running(runner) do
        Array.new(4) { calls.receive }.should eq ["outer Greeting", "inner", "hello John", "outer done"]
        eventually { row(db, id || fail "not added").status == "succeeded" }
      end
    end
  end

  it "counts what an around block raises like what the handler raises" do
    with_db do |db|
      ran = Atomic(Int32).new(0)
      snoozed = enqueue(db)
      failed = enqueue(db, kind: "report", max_attempts: 1)
      now = Time.utc.at_beginning_of_second + 1.second
      runner = runner(db, clock: -> { now })
        .around { |job, _context, call| job.kind == "mail" ? raise Jobs::Snooze.new(1.hour) : call.call }
        .around { raise "closed" }
        .handle("mail") { ran.add(1) }
        .handle("report") { ran.add(1) }
      running(runner) do
        eventually { row(db, failed).status == "dead" && row(db, snoozed).run_at == Jobs.format_time(now + 1.hour) }
      end
      ran.get.should eq 0
      row(db, failed).last_error.should eq "closed (Exception)"
      row(db, snoozed).attempts.should eq 0
    end
  end

  it "runs the jobs in the current execution context by default" do
    with_db do |db|
      seen = Channel(Fiber::ExecutionContext).new(1)
      enqueue(db)
      runner = runner(db).handle("mail") { seen.send(Fiber::ExecutionContext.current) }
      runner.context.should be Fiber::ExecutionContext.current
      running(runner) { seen.receive.should be Fiber::ExecutionContext.current }
    end
  end

  it "shares an execution context with other runners" do
    with_db do |db|
      shared = Fiber::ExecutionContext::Parallel.new("shared", 2)
      mail = enqueue(db)
      report = enqueue(db, kind: "report")
      connector = Jobs::DatabaseConnector.new(db)
      mails = Jobs::Runner.new(connector, Jobs::Queue.new, 1, poll: 10.milliseconds, context: shared).handle("mail") { }
      reports = Jobs::Runner.new(connector, Jobs::Queue.new, 1, poll: 10.milliseconds, context: shared)
        .handle("report") { }
      mails.context.should be shared
      running(mails) do
        running(reports) do
          eventually { row(db, mail).status == "succeeded" && row(db, report).status == "succeeded" }
        end
      end
    end
  end

  it "logs in the handler with the job's id, kind and attempt" do
    with_db do |db|
      seen = Channel(Log::Metadata).new(1)
      id = enqueue(db)
      running(runner(db).handle("mail") { seen.send(Log.context.metadata) }) do
        metadata = seen.receive
        metadata[:job_id].should eq id
        metadata[:job_kind].should eq "mail"
        metadata[:attempt].should eq 1
      end
    end
  end

  it "drains the due jobs in the calling fiber" do
    with_db do |db|
      done = [enqueue(db), enqueue(db)]
      failed = enqueue(db, kind: "report")
      future = db.using_connection do |connection|
        Jobs::Queue.new.enqueue(connection, "mail", payload, run_at: Time.utc + 1.hour) || fail "not added"
      end
      other = enqueue(db, kind: "other")
      runner = runner(db, backoff: Jobs::Backoff.new(1.hour))
        .handle("mail") { }
        .handle("report") { raise "boom" }
      runner.drain.should eq 3
      done.map { |id| row(db, id).status }.should eq %w[succeeded succeeded]
      row(db, failed).status.should eq "failed"
      row(db, future).status.should eq "queued"
      row(db, other).status.should eq "queued"
      runner.drain.should eq 0
    end
  end

  it "drains at most limit jobs, and not while started" do
    with_db do |db|
      id = enqueue(db)
      runner = runner(db).handle("mail") { raise Jobs::Snooze.new }
      runner.drain(limit: 5).should eq 5
      row(db, id).attempts.should eq 0
      running(runner) do
        expect_raises(ArgumentError) { runner.drain }
      end
    end
  end
end
