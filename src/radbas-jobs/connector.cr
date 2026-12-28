# How `Runner` and `Scheduler` get a transaction: each queue call runs in a transaction of its own.
#
# A host implements it on its own storage, so the jobs' writes take the same locks as its other
# writes. Results leave the block through its closure.
module Radbas::Jobs::Connector
  # Yields a write transaction, which commits when the block returns and rolls back when it
  # raises.
  #
  # Inside a write transaction of the current fiber, it yields a savepoint of that transaction
  # instead, which rolls back alone when the block raises: `Scheduler` enqueues each schedule of
  # a batch in one, so a schedule that fails doesn't roll back the others.
  abstract def transaction(& : Radbas::SQLite::Transaction ->) : Nil

  # Yields a read transaction, or one that only reads.
  abstract def read(& : Radbas::SQLite::Transaction ->) : Nil
end

# The `Connector` on a `Radbas::SQLite::Database`, which a host shares with the jobs: their writes
# take the same lock as its own.
#
# The behavior is the database's: writes start with `BEGIN IMMEDIATE` after a fiber-aware lock,
# reads run on its pool of read connections, and a call inside a transaction of the current fiber
# joins it, a write as a savepoint, see `Radbas::SQLite::Database`.
class Radbas::Jobs::DatabaseConnector
  include Connector

  def initialize(@database : Radbas::SQLite::Database)
  end

  def transaction(& : Radbas::SQLite::Transaction ->) : Nil
    @database.write { |transaction| yield transaction }
  end

  def read(& : Radbas::SQLite::Transaction ->) : Nil
    @database.read { |transaction| yield transaction }
  end
end
