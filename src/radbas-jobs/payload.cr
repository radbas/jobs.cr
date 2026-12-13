# A typed job: a `JSON::Serializable` type that is its own payload.
#
# Its kind is the type's name, unless the type defines `self.job_kind`. `self.job_priority` and
# `self.job_max_attempts` set the defaults of `Queue#enqueue` and `Queue#schedule` for it.
# `#job_key` and `self.job_unique` set the key `Queue#enqueue` gives the job by default, e.g. for
# one pending job per user, which `Unique::WhileActive`, the default, keeps; scheduled jobs are
# keyed by their time instead.
#
# ```
# struct SendMail
#   include JSON::Serializable
#   include Radbas::Jobs::Payload
#
#   def self.job_kind : String
#     "mail"
#   end
#
#   getter to : String
#
#   def initialize(@to : String)
#   end
# end
#
# queue.enqueue(connection, SendMail.new("john@example.com"))
# runner.handle(SendMail) { |mail| send_mail(mail.to) }
# ```
module Radbas::Jobs::Payload
  # The defaults, which the including type may override with class methods of its own.
  module ClassMethods
    # The kind of the jobs of this type. Keep it stable: jobs in the table refer to it.
    def job_kind : String
      name
    end

    def job_priority : Int32
      0
    end

    def job_max_attempts : Int32
      5
    end

    # How long the key of `#job_key` keeps other jobs out.
    def job_unique : Unique
      Unique::WhileActive
    end
  end

  # The key of this job, `nil` for none. Its type may override it, e.g. with
  # `"sync:user:#{user_id}"`.
  def job_key : String?
    nil
  end

  macro included
    extend ::Radbas::Jobs::Payload::ClassMethods
  end
end

# A `Handler` that runs a block with the payload as *T*. A payload that isn't a *T* is discarded,
# since retrying won't change it.
class Radbas::Jobs::TypedHandler(T)
  include Handler

  def initialize(@block : T, Job, RunContext ->)
  end

  def call(job : Job, context : RunContext) : Nil
    payload = begin
      job.payload(T)
    rescue exception : JSON::ParseException
      raise Discard.new("the payload isn't a #{T}: #{exception.message}")
    end
    @block.call(payload, job, context)
  end
end
