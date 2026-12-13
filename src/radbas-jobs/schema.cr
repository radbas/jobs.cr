# The DDL of the jobs table, the schedules table `<table>_schedules` and their indexes, for
# SQLite >= 3.45.
#
# A host with migrations of its own copies `.sql` into one of them as written. A later version
# that changes the tables needs a migration of the host's tables, too.
module Radbas::Jobs::Schema
  extend self

  # The statements that create the table *table* and its schedules table.
  def statements(table : String = "jobs") : Array(String)
    Jobs.check_table(table)
    schedules = "#{table}_schedules"
    create_table = <<-SQL
      CREATE TABLE #{table} (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        kind TEXT NOT NULL,
        payload BLOB NOT NULL CHECK (json_valid(payload, 8)),
        status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'dead', 'cancelled')),
        priority INTEGER NOT NULL DEFAULT 0,
        run_at TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        claims INTEGER NOT NULL DEFAULT 0,
        max_attempts INTEGER NOT NULL CHECK (max_attempts > 0),
        lease_until TEXT,
        key TEXT,
        key_scope TEXT NOT NULL DEFAULT 'pruned' CHECK (key_scope IN ('pruned', 'active')),
        last_error TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        finished_at TEXT
      ) STRICT
      SQL
    create_schedules = <<-SQL
      CREATE TABLE #{schedules} (
        name TEXT PRIMARY KEY,
        schedule TEXT NOT NULL,
        kind TEXT NOT NULL,
        payload BLOB NOT NULL CHECK (json_valid(payload, 8)),
        priority INTEGER NOT NULL,
        max_attempts INTEGER NOT NULL CHECK (max_attempts > 0),
        catch_up INTEGER NOT NULL CHECK (catch_up IN (0, 1)),
        next_at TEXT NOT NULL,
        last_at TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
      ) STRICT
      SQL
    [
      create_table,
      # covers the claim's filters on kind and status, so the planner walks it in order even with
      # statistics; older SQLite doesn't count a column of the partial WHERE as covered
      "CREATE INDEX #{table}__due ON #{table} (priority DESC, run_at, id, kind, status) " \
      "WHERE status IN ('queued', 'failed')",
      "CREATE INDEX #{table}__run_at ON #{table} (run_at) WHERE status IN ('queued', 'failed')",
      "CREATE INDEX #{table}__lease ON #{table} (lease_until) WHERE status = 'running'",
      "CREATE UNIQUE INDEX #{table}__key ON #{table} (key) " \
      "WHERE key IS NOT NULL AND (key_scope = 'pruned' OR status IN ('queued', 'failed', 'running'))",
      "CREATE INDEX #{table}__finished ON #{table} (finished_at) WHERE finished_at IS NOT NULL",
      create_schedules,
      "CREATE INDEX #{schedules}__next_at ON #{schedules} (next_at)",
    ]
  end

  # The script that creates the tables, one statement per line ending in `;`.
  def sql(table : String = "jobs") : String
    statements(table).join { |statement| "#{statement};\n" }
  end

  # Creates the table *table* and its schedules table on *connection*.
  def create(connection : DB::Connection, table : String = "jobs") : Nil
    statements(table).each { |statement| connection.exec(statement) }
  end
end
