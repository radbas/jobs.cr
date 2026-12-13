# How long finished jobs are kept, by how they ended, before `Scheduler` deletes them. `nil` keeps
# them.
#
# ```
# Radbas::Jobs::Retention.new(succeeded: 1.hour, dead: 30.days)
# ```
struct Radbas::Jobs::Retention
  getter succeeded : Time::Span?
  getter cancelled : Time::Span?
  getter dead : Time::Span?

  def initialize(
    @succeeded : Time::Span? = 1.day,
    @cancelled : Time::Span? = 1.day,
    @dead : Time::Span? = 7.days,
  )
    ages.each do |status, age|
      raise ArgumentError.new("the retention of #{status.sql} jobs must not be negative") if age.negative?
    end
  end

  # :nodoc:
  # The final statuses that aren't kept for good, with their ages.
  def ages : Array({Status, Time::Span})
    ages = [] of {Status, Time::Span}
    @succeeded.try { |age| ages << {Status::Succeeded, age} }
    @cancelled.try { |age| ages << {Status::Cancelled, age} }
    @dead.try { |age| ages << {Status::Dead, age} }
    ages
  end
end
