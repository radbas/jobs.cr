# The delay before a failed job runs again: *base* doubled with every attempt, at most *cap*,
# then spread by ±*jitter*, so jobs that failed together don't retry together.
struct Radbas::Jobs::Backoff
  getter base : Time::Span
  getter cap : Time::Span
  getter jitter : Float64

  # *random* is for specs; by default the jitter comes from `Random::Secure`, which is safe to
  # share between threads.
  def initialize(
    @base : Time::Span = 10.seconds,
    @cap : Time::Span = 1.hour,
    @jitter : Float64 = 0.2,
    @random : Random? = nil,
  )
    raise ArgumentError.new("jitter must be between 0 and 1") unless 0 <= @jitter <= 1
  end

  # The delay after the failed attempt *attempt*, counting from 1.
  def delay(attempt : Int32) : Time::Span
    exponent = (attempt - 1).clamp(0, 62)
    seconds = Math.min(@base.total_seconds * 2.0 ** exponent, @cap.total_seconds)
    factor = 1 + @jitter * (rand * 2 - 1)
    (seconds * factor).seconds
  end

  private def rand : Float64
    if random = @random
      random.rand
    else
      Random::Secure.rand
    end
  end
end
