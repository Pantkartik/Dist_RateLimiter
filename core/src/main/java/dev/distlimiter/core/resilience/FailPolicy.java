package dev.distlimiter.core.resilience;

/** What a rule does when its backing store cannot give a decision. Chosen per rule. */
public enum FailPolicy {
    /** Admit the request. Protects availability; risks over-admission while the store is down. */
    FAIL_OPEN,
    /** Reject the request. Protects the downstream; costs availability while the store is down. */
    FAIL_CLOSED
}
