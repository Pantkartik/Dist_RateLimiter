package dev.distlimiter.core.resilience;

import java.time.Duration;
import java.util.Objects;

/**
 * @param policy           behaviour when the delegate fails or the breaker is open
 * @param failureThreshold consecutive failures that open the breaker
 * @param openDuration     how long the breaker stays open before a single probe is allowed (PRD FR-6: 30 s)
 * @param slowCallLimit    a delegate call slower than this counts as a failure (its decision is still used);
 *                         {@code null} disables slow-call detection
 */
public record ResilienceConfig(FailPolicy policy, int failureThreshold, Duration openDuration, Duration slowCallLimit) {

    public ResilienceConfig {
        Objects.requireNonNull(policy, "policy");
        if (failureThreshold <= 0) throw new IllegalArgumentException("failureThreshold must be > 0");
        if (openDuration == null || openDuration.isZero() || openDuration.isNegative())
            throw new IllegalArgumentException("openDuration must be positive");
        if (slowCallLimit != null && (slowCallLimit.isZero() || slowCallLimit.isNegative()))
            throw new IllegalArgumentException("slowCallLimit must be positive or null");
    }

    /** 5 consecutive failures open the breaker for 30 s; no slow-call detection. */
    public static ResilienceConfig defaults(FailPolicy policy) {
        return new ResilienceConfig(policy, 5, Duration.ofSeconds(30), null);
    }
}
