# How `Runner` and `Scheduler` get a connection: each queue call runs in a transaction of its own.
#
# A host implements it on its own storage, so the jobs' writes take the same locks as its other
# writes. Results leave the block through its closure.
module Radbas::Jobs::Connector
  # Yields a connection inside a write transaction, which commits when the block returns and
  # rolls back when it raises.
  abstract def transaction(& : DB::Connection ->) : Nil

  # Yields a connection inside a read transaction, or one that only reads.
  abstract def read(& : DB::Connection ->) : Nil
end

# The standalone `Connector` on a `DB::Database` of SQLite.
#
# Write transactions start with `BEGIN IMMEDIATE`: in WAL mode, a deferred transaction that reads
# and then writes fails with `SQLITE_BUSY` at once, and `busy_timeout` doesn't help. Writes of this
# process take a fiber-aware lock first, so a writer waiting in SQLite's busy handler doesn't block
# a thread that the lock holder needs.
class Radbas::Jobs::DatabaseConnector
  include Connector

  def initialize(@database : DB::Database)
    @write_lock = Mutex.new
  end

  def transaction(& : DB::Connection ->) : Nil
    @write_lock.synchronize do
      @database.using_connection do |connection|
        connection.exec "BEGIN IMMEDIATE"
        begin
          yield connection
          connection.exec "COMMIT"
        rescue exception
          rollback(connection)
          raise exception
        end
      end
    end
  end

  def read(& : DB::Connection ->) : Nil
    @database.using_connection { |connection| yield connection }
  end

  # SQLite may have rolled back already, e.g. after `SQLITE_FULL`; the original error matters more.
  private def rollback(connection : DB::Connection) : Nil
    connection.exec "ROLLBACK"
  rescue DB::Error
  end
end
