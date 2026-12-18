require "./spec_helper"

private def enqueue(db, payload : Jobs::Payload = Mail.new) : Int64
  db.write { |transaction| Jobs::Queue.new.enqueue(transaction.connection, payload) || raise "duplicate key" }
end

private def runner(
  db,
  workers = 2,
  lease = 1.minute,
  poll = 10.milliseconds,
  queue = Jobs::Queue.new,
  connector : Jobs::Connector = Jobs::DatabaseConnector.new(db),
  log = Jobs::Log,
) : Jobs::Runner
  Jobs::Runner.new(connector, queue, workers, lease, poll, log)
end

# A connector whose transactions fail while *failing* is set.
private class FlakyConnector
  include Jobs::Connector

  getter failing = Atomic(Bool).new(false)

  def initialize(@inner : Jobs::DatabaseConnector)
  end

  def transaction(& : Radbas::SQLite::Connection ->) : Nil
    raise Radbas::SQLite::Error.new("the disk is gone", 10) if @failing.get
    @inner.transaction { |connection| yield connection }
  end

  def read(& : Radbas::SQLite::Connection ->) : Nil
    @inner.read { |connection| yield connection }
  end
end

# A connector whose first transaction waits for *gate*, after it sent to *entered*.
private class GatedConnector
  include Jobs::Connector

  getter entered = Channel(Nil).new(1)
  getter gate = Channel(Nil).new
  @first = Atomic(Bool).new(true)

  def initialize(@inner : Jobs::DatabaseConnector)
  end

  def transaction(& : Radbas::SQLite::Connection ->) : Nil
    if @first.swap(false)
      @entered.send(nil)
      @gate.receive
    end
    @inner.transaction { |connection| yield connection }
  end

  def read(& : Radbas::SQLite::Connection ->) : Nil
    @inner.read { |connection| yield connection }
  end
end

# Waits until the run is cancelled, for at most 5 seconds; returns whether it was.
private def wait_cancelled(job : Jobs::Job) : Bool
  deadline = Time.instant + 5.seconds
  until job.cancelled? || Time.instant > deadline
    sleep 10.milliseconds
  end
  job.cancelled?
end

# Runs *runner* while the block runs.
private def running(runner : Jobs::Runner, &)
  runner.start
  yield
ensure
  runner.stop(5.seconds)
end

private def max_attempts(db, id) : Int64
  db.read(&.scalar("SELECT max_attempts FROM jobs WHERE id = ?", id)).as(Int64)
end

describe Jobs::Runner do
  it "runs a job and records that it succeeded" do
    with_db do |db|
      seen = Channel({Mail, Jobs::Job}).new(1)
      id = enqueue(db, Mail.new(7))
      running(runner(db).handle(Mail) { |mail, job| seen.send({mail, job}) }) do
        mail, job = seen.receive
        {mail.n, job.id, job.kind, job.attempt}.should eq({7, id, "mail", 1})
        eventually { row(db, id).status == "succeeded" }
      end
    end
  end

  it "retries a failing job after the backoff of its type, until it is dead" do
    with_db do |db|
      attempts = Atomic(Int32).new(0)
      id = enqueue(db, Mail.new(max_attempts: 3))
      running(runner(db).handle(Mail) { attempts.add(1); raise "boom" }) do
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
      runner = runner(db, lease: 300.milliseconds).handle(Mail) do |_mail, job|
        started.send(nil)
        cancelled.send(wait_cancelled(job))
      end
      running(runner) do
        started.receive
        # another worker took the job over
        db.write(&.exec("UPDATE jobs SET claims = claims + 1 WHERE id = ?", id))
        cancelled.receive.should be_true
      end
      row(db, id).status.should eq "running"
    end
  end

  it "cancels a running job cancelled from the queue" do
    with_db do |db|
      started = Channel(Nil).new(1)
      cancelled = Channel(Bool).new(1)
      id = enqueue(db)
      runner = runner(db, lease: 300.milliseconds).handle(Mail) do |_mail, job|
        started.send(nil)
        cancelled.send(wait_cancelled(job))
        job.check!
      end
      running(runner) do
        started.receive
        db.write { |transaction| Jobs::Queue.new.cancel(transaction.connection, id).should be_true }
        cancelled.receive.should be_true
        sleep 50.milliseconds
      end
      ended = row(db, id)
      {ended.status, ended.attempts}.should eq({"cancelled", 1})
    end
  end

  it "extends the lease of a long job" do
    with_db do |db|
      id = enqueue(db)
      done = Channel(Nil).new(1)
      running(runner(db, lease: 300.milliseconds).handle(Mail) { sleep 600.milliseconds; done.send(nil) }) do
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
      runner = runner(db).handle(Mail) do |_mail, job|
        started.send(nil)
        sleep 300.milliseconds
        job.cancelled?.should be_true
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
      other = enqueue(db, Other.new)
      mail = enqueue(db)
      running(runner(db).handle(Mail) { }) do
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
      running(runner(db, poll: 1.hour).handle(Mail) { seen.send(nil) }) do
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
      runner = runner(db, poll: 1.hour).handle(Mail) { seen.send(nil) }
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
      id = enqueue(db)
      running(runner(db).handle(Mail) { raise Jobs::Discard.new("gone") }) do
        eventually { row(db, id).status == "dead" }
      end
      dead = row(db, id)
      dead.attempts.should eq 1
      dead.last_error.should eq "gone (Radbas::Jobs::Discard)"
    end
  end

  it "puts a snoozed job back without using up an attempt" do
    with_db do |db|
      id = enqueue(db, Mail.new(max_attempts: 1))
      queue = Jobs::Queue.new(clock: -> { NOW })
      running(runner(db, queue: queue).handle(Mail) { raise Jobs::Snooze.new(1.hour) }) do
        eventually { row(db, id).run_at == Jobs.format_time(NOW + 1.hour) }
      end
      snoozed = row(db, id)
      snoozed.status.should eq "scheduled"
      snoozed.attempts.should eq 0
      max_attempts(db, id).should eq 1
    end
  end

  it "doesn't use up an attempt of a run cancelled by the stop, whatever the handler raises" do
    with_db do |db|
      started = Channel(Nil).new(2)
      checked = enqueue(db, Mail.new(max_attempts: 1))
      raised = enqueue(db, Report.new(max_attempts: 1))
      runner = runner(db)
        .handle(Mail) do |_mail, job|
          started.send(nil)
          loop do
            job.check!
            sleep 10.milliseconds
          end
        end
        .handle(Report) do |_report, job|
          started.send(nil)
          wait_cancelled(job)
          raise IO::Error.new("the connection was interrupted")
        end
      runner.start
      2.times { started.receive }
      runner.stop(5.seconds)
      {checked, raised}.each do |id|
        queued = row(db, id)
        {queued.status, queued.attempts}.should eq({"queued", 0})
        max_attempts(db, id).should eq 1
      end
    end
  end

  it "records the end after database errors while it stops" do
    with_db do |db|
      started = Channel(Nil).new(1)
      id = enqueue(db)
      connector = FlakyConnector.new(Jobs::DatabaseConnector.new(db))
      runner = runner(db, workers: 1, connector: connector).handle(Mail) do |_mail, job|
        started.send(nil)
        wait_cancelled(job)
      end
      runner.start
      started.receive
      connector.failing.set(true)
      spawn do
        sleep 100.milliseconds
        connector.failing.set(false)
      end
      runner.stop(5.seconds)
      row(db, id).status.should eq "succeeded"
    end
  end

  it "puts a job back without running it when it was claimed while stopping" do
    with_db do |db|
      id = enqueue(db)
      connector = GatedConnector.new(Jobs::DatabaseConnector.new(db))
      ran = Atomic(Bool).new(false)
      runner = runner(db, workers: 1, connector: connector).handle(Mail) { ran.set(true) }
      runner.start
      connector.entered.receive
      stopped = Channel(Nil).new
      spawn do
        runner.stop(5.seconds)
        stopped.close
      end
      eventually { runner.stopping? }
      connector.gate.send(nil)
      stopped.receive?
      ran.get.should be_false
      queued = row(db, id)
      {queued.status, queued.attempts}.should eq({"queued", 0})
    end
  end

  it "refuses to start without workers, or twice" do
    with_db do |db|
      expect_raises(ArgumentError) { runner(db, workers: 0).start }
      runner = runner(db, workers: 1)
      running(runner) do
        expect_raises(ArgumentError) { runner.start }
        expect_raises(ArgumentError) { runner.handle(Mail) { } }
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
      runner = runner(db, workers: 1, lease: 300.milliseconds, connector: connector).handle(Mail) do |_mail, job|
        started.send(nil)
        cancelled.send(wait_cancelled(job))
      end
      running(runner) do
        started.receive
        connector.failing.set(true)
        cancelled.receive.should be_true
      end
      row(db, id).status.should eq "running"
    end
  end

  it "completes a job in the handler's transaction" do
    with_db do |db|
      db.write(&.exec("CREATE TABLE notes (n INTEGER NOT NULL)"))
      done = enqueue(db, Mail.new(1))
      failed = enqueue(db, Mail.new(2))
      backend = Log::MemoryBackend.new
      connector = Jobs::DatabaseConnector.new(db)
      # a clock that stands still, so the failed job's retry doesn't come
      frozen = Time.utc + 1.minute
      log = Log.new("radbas.jobs", backend, :warn)
      runner = runner(db, workers: 1, lease: 300.milliseconds, queue: Jobs::Queue.new(clock: -> { frozen }), log: log)
        .handle(Mail) do |mail, job|
          connector.transaction do |connection|
            connection.exec "INSERT INTO notes (n) VALUES (?)", mail.n
            job.complete(connection)
            raise "boom" if mail.n == 2
          end
          # outlive a heartbeat, which finds the job ended
          sleep 150.milliseconds
        end
      runner.drain.should eq 2
      row(db, done).status.should eq "succeeded"
      failed_row = row(db, failed)
      {failed_row.status, failed_row.last_error}.should eq({"scheduled", "boom (Exception)"})
      db.read(&.query_all("SELECT n FROM notes", as: Int64)).should eq [1]
      backend.entries.map(&.message).should eq ["job #{failed} (mail) failed on attempt 1 of 5"]
    end
  end

  it "runs every job inside the around blocks, the first outermost" do
    with_db do |db|
      calls = Channel(String).new(10)
      id = enqueue(db, Mail.new(7))
      runner = runner(db, workers: 1)
        .around { |job, call| calls.send("outer #{job.kind}"); call.call; calls.send("outer done") }
        .around { |_job, call| calls.send("inner"); call.call }
        .handle(Mail) { |mail| calls.send("mail #{mail.n}") }
      running(runner) do
        Array.new(4) { calls.receive }.should eq ["outer mail", "inner", "mail 7", "outer done"]
        eventually { row(db, id).status == "succeeded" }
      end
    end
  end

  it "counts what an around block raises like what the handler raises" do
    with_db do |db|
      ran = Atomic(Int32).new(0)
      snoozed = enqueue(db)
      failed = enqueue(db, Report.new(max_attempts: 1))
      queue = Jobs::Queue.new(clock: -> { NOW })
      runner = runner(db, queue: queue)
        .around { |job, call| job.kind == "mail" ? raise Jobs::Snooze.new(1.hour) : call.call }
        .around { raise "closed" }
        .handle(Mail) { ran.add(1) }
        .handle(Report) { ran.add(1) }
      runner.drain.should eq 2
      ran.get.should eq 0
      row(db, failed).last_error.should eq "closed (Exception)"
      row(db, snoozed).run_at.should eq Jobs.format_time(NOW + 1.hour)
      row(db, snoozed).attempts.should eq 0
    end
  end

  it "runs the jobs in the current execution context by default" do
    with_db do |db|
      seen = Channel(Fiber::ExecutionContext).new(1)
      enqueue(db)
      runner = runner(db).handle(Mail) { seen.send(Fiber::ExecutionContext.current) }
      runner.context.should be Fiber::ExecutionContext.current
      running(runner) { seen.receive.should be Fiber::ExecutionContext.current }
    end
  end

  it "shares an execution context with other runners" do
    with_db do |db|
      shared = Fiber::ExecutionContext::Parallel.new("shared", 2)
      mail = enqueue(db)
      report = enqueue(db, Report.new)
      connector = Jobs::DatabaseConnector.new(db)
      mails = Jobs::Runner.new(connector, Jobs::Queue.new, 1, poll: 10.milliseconds, context: shared).handle(Mail) { }
      reports = Jobs::Runner.new(connector, Jobs::Queue.new, 1, poll: 10.milliseconds, context: shared)
        .handle(Report) { }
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
      running(runner(db).handle(Mail) { seen.send(Log.context.metadata) }) do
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
      failed = enqueue(db, Report.new)
      later = db.write do |transaction|
        Jobs::Queue.new.enqueue(transaction.connection, Mail.new, Time.utc + 1.hour) || fail "not added"
      end
      other = enqueue(db, Other.new)
      # a clock that stands still, so the failed job's retry doesn't come
      frozen = Time.utc + 1.minute
      runner = runner(db, queue: Jobs::Queue.new(clock: -> { frozen }))
        .handle(Mail) { }
        .handle(Report) { raise "boom" }
      runner.drain.should eq 3
      done.map { |id| row(db, id).status }.should eq %w[succeeded succeeded]
      row(db, failed).status.should eq "scheduled"
      row(db, later).status.should eq "scheduled"
      row(db, other).status.should eq "queued"
      runner.drain.should eq 0
    end
  end

  it "drains at most limit jobs, and not while started" do
    with_db do |db|
      id = enqueue(db)
      runner = runner(db).handle(Mail) { raise Jobs::Snooze.new }
      runner.drain(limit: 5).should eq 5
      row(db, id).attempts.should eq 0
      running(runner) do
        expect_raises(ArgumentError) { runner.drain }
      end
    end
  end
end
