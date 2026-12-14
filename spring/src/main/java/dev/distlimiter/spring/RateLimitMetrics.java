package dev.distlimiter.spring;

import dev.distlimiter.core.resilience.ResilientRateLimiter;

import java.util.Locale;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;

/**
 * Counters for the filter, rendered in the Prometheus text exposition format by {@link MetricsEndpoint}.
 * No metrics library: a few adders and a fixed-bucket latency histogram are all that is needed.
 */
public final class RateLimitMetrics {

    /** Upper bounds of the decision-latency buckets, in seconds. */
    static final double[] BOUNDS = {0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1};

    private final LongAdder allowed = new LongAdder();
    private final LongAdder denied = new LongAdder();
    private final LongAdder errors = new LongAdder();
    private final LongAdder failedOpen = new LongAdder();
    private final LongAdder failedClosed = new LongAdder();
    private final AtomicLongArray buckets = new AtomicLongArray(BOUNDS.length + 1); // last = +Inf
    private final LongAdder latencyNanos = new LongAdder();
    private final ResilientRateLimiter resilient;

    /** @param resilient when the limiter is wrapped by the circuit breaker, its state is exported too; may be null */
    public RateLimitMetrics(ResilientRateLimiter resilient) {
        this.resilient = resilient;
    }

    void record(boolean wasAllowed, long nanos) {
        (wasAllowed ? allowed : denied).increment();
        observe(nanos);
    }

    void recordError(boolean open, long nanos) {
        errors.increment();
        (open ? failedOpen : failedClosed).increment();
        observe(nanos);
    }

    private void observe(long nanos) {
        latencyNanos.add(nanos);
        double s = nanos / 1e9;
        int i = 0;
        while (i < BOUNDS.length && s > BOUNDS[i]) i++;
        buckets.incrementAndGet(i);
    }

    public long allowed() { return allowed.sum(); }

    public long denied() { return denied.sum(); }

    public long errors() { return errors.sum(); }

    /** Prometheus text format, version 0.0.4. Locale-independent. */
    public String render() {
        StringBuilder sb = new StringBuilder(2048);
        sb.append("# HELP distlimiter_requests_total Rate-limit decisions by outcome.\n")
          .append("# TYPE distlimiter_requests_total counter\n")
          .append("distlimiter_requests_total{decision=\"allowed\"} ").append(allowed.sum()).append('\n')
          .append("distlimiter_requests_total{decision=\"denied\"} ").append(denied.sum()).append('\n')
          .append("# HELP distlimiter_limiter_errors_total Requests where the limiter itself threw, by the policy applied.\n")
          .append("# TYPE distlimiter_limiter_errors_total counter\n")
          .append("distlimiter_limiter_errors_total{policy=\"fail_open\"} ").append(failedOpen.sum()).append('\n')
          .append("distlimiter_limiter_errors_total{policy=\"fail_closed\"} ").append(failedClosed.sum()).append('\n')
          .append("# HELP distlimiter_decision_seconds Time spent deciding, per request.\n")
          .append("# TYPE distlimiter_decision_seconds histogram\n");
        long cumulative = 0;
        for (int i = 0; i < BOUNDS.length; i++) {
            cumulative += buckets.get(i);
            sb.append("distlimiter_decision_seconds_bucket{le=\"").append(fmt(BOUNDS[i])).append("\"} ").append(cumulative).append('\n');
        }
        cumulative += buckets.get(BOUNDS.length);
        sb.append("distlimiter_decision_seconds_bucket{le=\"+Inf\"} ").append(cumulative).append('\n')
          .append("distlimiter_decision_seconds_sum ").append(fmt(latencyNanos.sum() / 1e9)).append('\n')
          .append("distlimiter_decision_seconds_count ").append(cumulative).append('\n');
        if (resilient != null) {
            var st = resilient.stats();
            sb.append("# HELP distlimiter_breaker_state Circuit breaker state: 0 closed, 1 half-open, 2 open.\n")
              .append("# TYPE distlimiter_breaker_state gauge\n")
              .append("distlimiter_breaker_state ").append(switch (st.state()) {
                  case CLOSED -> 0;
                  case HALF_OPEN -> 1;
                  case OPEN -> 2;
              }).append('\n')
              .append("# TYPE distlimiter_breaker_opened_total counter\n")
              .append("distlimiter_breaker_opened_total ").append(st.timesOpened()).append('\n')
              .append("# TYPE distlimiter_store_calls_total counter\n")
              .append("distlimiter_store_calls_total ").append(st.delegateCalls()).append('\n')
              .append("# TYPE distlimiter_store_failures_total counter\n")
              .append("distlimiter_store_failures_total ").append(st.delegateFailures()).append('\n');
        }
        return sb.toString();
    }

    private static String fmt(double v) {
        return String.format(Locale.ROOT, "%s", v);
    }
}
