# The DDL of the jobs table, the schedules table `<table>_schedules` and their indexes, for
# SQLite >= 3.45.
#
# The layout is frozen, so a database never needs a migration:
#
# - No column is added, renamed, dropped or retyped, and no constraint changes. Values that may
#   grow, like the statuses or the catch-up policy, are checked in Crystal, not in the table.
# - New data of a row goes into its JSONB `meta`. A query on a `meta` field gets an index on the
#   expression, and spells it exactly like the index, e.g. `meta ->> '$.tenant'`.
# - An index is never redefined: a different one gets a new name. A new status comes with the
#   partial indexes its queries need, in the same release.
# - A job is active exactly while `finished_at` is NULL: every end sets it, every retry clears it.
#   The key index relies on that, not on the statuses, so a new active status holds its key.
# - Times are stored as `TIME_FORMAT`, compared as strings.
# - Payloads and schedules are JSON; other data, e.g. ciphertext, is wrapped in a JSON string.
module Radbas::Jobs::Schema
  extend self

  # The statements that create the table *table* and its schedules table. Tables and indexes that
  # exist are skipped.
  def statements(table : String = "jobs") : Array(String)
    Jobs.check_table(table)
    schedules = "#{table}_schedules"
    create_table = <<-SQL
      CREATE TABLE IF NOT EXISTS #{table} (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        kind TEXT NOT NULL,
        payload BLOB NOT NULL CHECK (json_valid(payload, 8)),
        status TEXT NOT NULL,
        priority INTEGER NOT NULL,
        run_at TEXT NOT NULL,
        attempts INTEGER NOT NULL DEFAULT 0,
        claims INTEGER NOT NULL DEFAULT 0,
        max_attempts INTEGER NOT NULL CHECK (max_attempts > 0),
        lease_until TEXT,
        key TEXT,
        last_error TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        finished_at TEXT,
        meta BLOB CHECK (meta IS NULL OR json_valid(meta, 8))
      ) STRICT
      SQL
    create_schedules = <<-SQL
      CREATE TABLE IF NOT EXISTS #{schedules} (
        name TEXT PRIMARY KEY,
        schedule BLOB NOT NULL CHECK (json_valid(schedule, 8)),
        kind TEXT NOT NULL,
        payload BLOB NOT NULL CHECK (json_valid(payload, 8)),
        priority INTEGER NOT NULL,
        max_attempts INTEGER NOT NULL CHECK (max_attempts > 0),
        key TEXT,
        catch_up INTEGER NOT NULL,
        next_at TEXT NOT NULL,
        last_at TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        meta BLOB CHECK (meta IS NULL OR json_valid(meta, 8))
      ) STRICT
      SQL
    [
      create_table,
      # kind first in each: a runner seeks each kind it handles, so a backlog of other kinds costs
      # nothing. Only due jobs are queued, so the first entry of a kind is its next job.
      "CREATE INDEX IF NOT EXISTS #{table}__ready ON #{table} (kind, priority DESC, run_at, id) WHERE status = 'queued'",
      "CREATE INDEX IF NOT EXISTS #{table}__scheduled ON #{table} (kind, run_at) WHERE status = 'scheduled'",
      "CREATE INDEX IF NOT EXISTS #{table}__lease ON #{table} (kind, lease_until) WHERE status = 'running'",
      "CREATE UNIQUE INDEX IF NOT EXISTS #{table}__key ON #{table} (key) " \
      "WHERE key IS NOT NULL AND finished_at IS NULL",
      "CREATE INDEX IF NOT EXISTS #{table}__finished ON #{table} (status, finished_at) WHERE finished_at IS NOT NULL",
      create_schedules,
      "CREATE INDEX IF NOT EXISTS #{schedules}__next_at ON #{schedules} (next_at)",
    ]
  end

  # The script that creates the tables, one statement per line ending in `;`.
  def sql(table : String = "jobs") : String
    statements(table).join { |statement| "#{statement};\n" }
  end

  # Creates the table *table* and its schedules table in *transaction*, skipping what exists, so it
  # can run on every start.
  def create(transaction : Radbas::SQLite::Transaction, table : String = "jobs") : Nil
    statements(table).each { |statement| transaction.exec(statement) }
  end
end
