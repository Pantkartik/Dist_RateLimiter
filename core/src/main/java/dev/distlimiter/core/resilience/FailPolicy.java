package dev.distlimiter.core.resilience;

/** What a rule does when its backing store cannot give a decision. Chosen per rule. */
public enum FailPolicy {
    /** Admit the request. Protects availability; risks unbounded over-admission while the store is down. */
    FAIL_OPEN,
    /** Reject the request. Protects the downstream; costs availability while the store is down. */
    FAIL_CLOSED,
    /**
     * Decide with an in-process limiter holding the same rule (supplied to {@link ResilientRateLimiter}).
     * Each node enforces the full rule on its own, so with N nodes the cluster admits at most N times the limit
     * during an outage: bounded over-admission instead of FAIL_OPEN's unbounded one.
     */
    LOCAL_FALLBACK
}
