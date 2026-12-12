require "./spec_helper"

private def enqueue(db, kind = "mail", max_attempts = 5) : Int64
  db.using_connection do |connection|
    Jobs::Queue.new.enqueue(connection, kind, payload, Time.utc, max_attempts: max_attempts) || raise "duplicate key"
  end
end

private def runner(db, workers = 2, lease = 1.minute, poll = 10.milliseconds,
                   backoff = Jobs::Backoff.new(1.millisecond, 1.millisecond)) : Jobs::Runner
  Jobs::Runner.new(Jobs::Queue.new(backoff: backoff), Jobs::DatabaseConnector.new(db), workers, lease, poll)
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
        db.exec("UPDATE jobs SET attempts = attempts + 1 WHERE id = ?", id)
        cancelled.receive.should be_true
      end
      taken = row(db, id)
      taken.status.should eq "running"
      taken.attempts.should eq 2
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
      before = Time.utc
      running(runner(db).handle("mail") { raise Jobs::Snooze.new(1.hour) }) do
        eventually { row(db, id).status == "queued" && row(db, id).attempts == 1 }
      end
      snoozed = row(db, id)
      Jobs.parse_time(snoozed.run_at).should be >= before + 1.hour
      db.scalar("SELECT max_attempts FROM jobs WHERE id = ?", id).should eq 2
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
      queued.attempts.should eq 1
      db.scalar("SELECT max_attempts FROM jobs WHERE id = ?", id).should eq 2
    end
  end

  it "refuses to start without workers, or twice" do
    with_db do |db|
      expect_raises(ArgumentError) { runner(db, workers: 0).start }
      runner = runner(db, workers: 1)
      running(runner) do
        expect_raises(ArgumentError) { runner.start }
        expect_raises(ArgumentError) { runner.handle("mail") { } }
      end
    end
  end
end
