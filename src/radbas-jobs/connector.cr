# How `Runner` and `Scheduler` get a connection: each queue call runs in a transaction of its own.
#
# A host implements it on its own storage, so the jobs' writes take the same locks as its other
# writes. Results leave the block through its closure.
module Radbas::Jobs::Connector
  # Yields a connection inside a write transaction, which commits when the block returns and
  # rolls back when it raises.
  abstract def transaction(& : Radbas::SQLite::Connection ->) : Nil

  # Yields a connection inside a read transaction, or one that only reads.
  abstract def read(& : Radbas::SQLite::Connection ->) : Nil
end

# The `Connector` on a `Radbas::SQLite::Database`, which a host shares with the jobs: their writes
# take the same lock as its own.
#
# The behavior is the database's: writes start with `BEGIN IMMEDIATE` after a fiber-aware lock,
# reads run on its pool of read connections, and a call inside a transaction of the current fiber
# joins it, see `Radbas::SQLite::Database`.
class Radbas::Jobs::DatabaseConnector
  include Connector

  def initialize(@database : Radbas::SQLite::Database)
  end

  def transaction(& : Radbas::SQLite::Connection ->) : Nil
    @database.write { |transaction| yield transaction.connection }
  end

  def read(& : Radbas::SQLite::Connection ->) : Nil
    @database.read { |transaction| yield transaction.connection }
  end
end
