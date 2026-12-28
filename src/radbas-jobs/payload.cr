# A job type: a struct or class whose JSON is the job's payload, and the one place for the job's
# settings. Including it includes `JSON::Serializable`.
#
# The class methods set what every job of the type shares: its kind, which must stay stable since
# stored jobs refer to it, and its backoff. The instance methods set what may depend on the
# payload: its priority, its attempts, and its key. Override them as needed.
#
# A key keeps another job with the same key out while one is active, i.e. `scheduled`, `queued`
# or `running`: `Queue#enqueue` returns `nil` then.
#
# ```
# struct SyncUser
#   include Radbas::Jobs::Payload
#
#   def self.job_kind : String
#     "sync_user"
#   end
#
#   getter user_id : Int64
#
#   def initialize(@user_id : Int64)
#   end
#
#   def job_key : String?
#     "sync_user:#{user_id}"
#   end
# end
#
# queue.enqueue(transaction, SyncUser.new(42))
# runner.handle(SyncUser) { |sync, job| sync_user(sync.user_id) }
# ```
module Radbas::Jobs::Payload
  # The defaults of the class methods.
  module ClassMethods
    # The kind of the jobs of this type, by default the type's name.
    def job_kind : String
      name
    end

    # The delay before a failed job of this type runs again.
    def job_backoff : Backoff
      Backoff.new
    end
  end

  # Jobs run by priority, highest first, then by `run_at`.
  def job_priority : Int32
    0
  end

  # How often the job runs before it is `dead`, at least one.
  def job_max_attempts : Int32
    5
  end

  # The job's key, `nil` for none.
  def job_key : String?
    nil
  end

  macro included
    include ::JSON::Serializable
    extend ::Radbas::Jobs::Payload::ClassMethods
  end
end
