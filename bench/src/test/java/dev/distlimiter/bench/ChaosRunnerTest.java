package dev.distlimiter.bench;

import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimiter;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class ChaosRunnerTest {

    private static final ChaosRunner.Config CFG = new ChaosRunner.Config(500, 10, 1, 0.2, 1.0, 1.0, 1.5, 100);

    private static ChaosRunner.Fault toggle(AtomicBoolean down) {
        return new ChaosRunner.Fault() {
            public void inject() { down.set(true); }

            public void remove() { down.set(false); }
        };
    }

    @Test
    void aStoreOutageWithoutProtectionShowsAsUnavailabilityAndRecoversImmediately() throws Exception {
        AtomicBoolean down = new AtomicBoolean();
        RateLimiter limiter = (k, p) -> {
            if (down.get()) throw new IllegalStateException("store down");
            return Decision.allow(1);
        };
        Map<String, Object> m = ChaosRunner.run(limiter, (k, p) -> Decision.allow(1), toggle(down), () -> "CLOSED", CFG);

        // A request's phase is fixed when it is dispatched, but it runs a little later on a pool thread, and the fault
        // flips at a slightly different moment than the phase does. Requests straddling a boundary can therefore land
        // in the neighbouring phase (a few percent, more on a slow machine), so the bounds below are tolerances.
        assertEquals(0.0, (double) m.get("M11_availability_fault"), 0.05);
        assertEquals(0.0, (double) m.get("error_rate_baseline"), 0.05);
        assertEquals(0.0, (double) m.get("error_rate_recovery"), 0.05);
        assertEquals(-1L, m.get("breaker_open_after_ms"), "no breaker, so it never opens");
        long mttr = (long) m.get("M12_mttr_ms");
        assertTrue(mttr >= 0 && mttr <= 400, "mttr=" + mttr);
        assertEquals(1.0, (double) m.get("fault_duration_s"), 0.15);
        assertEquals(500.0, (long) m.get("requests_fault"), 80.0);
    }

    @Test
    void countsOverAdmissionsAndFalseRejectsAgainstTheShadowLimiter() throws Exception {
        AtomicBoolean down = new AtomicBoolean();
        // Real limiter: fails open during the fault. Shadow: always denies, so every fault-phase allow is an over-admission.
        RateLimiter real = (k, p) -> down.get() ? Decision.allow(1) : Decision.deny(10);
        RateLimiter shadow = (k, p) -> Decision.deny(10);
        Map<String, Object> m = ChaosRunner.run(real, shadow, toggle(down), () -> "CLOSED", CFG);

        long fault = (long) m.get("requests_fault");
        long allowed = (long) m.get("allowed_fault");
        assertTrue(allowed >= 0.95 * fault, "allowed " + allowed + " of " + fault); // see the note on phase assignment above
        assertEquals(allowed, (long) m.get("M13_over_admissions_fault"));
        assertEquals(0L, (long) m.get("M13_false_rejects_fault"));
        assertEquals(0.0, (double) m.get("misdecision_rate_baseline"), 0.05);

        // The opposite disagreement: real denies, shadow allows.
        Map<String, Object> m2 = ChaosRunner.run((k, p) -> Decision.deny(10), (k, p) -> Decision.allow(1),
                toggle(new AtomicBoolean()), () -> "CLOSED", CFG);
        assertEquals((long) m2.get("requests_fault"), (long) m2.get("M13_false_rejects_fault"));
        assertEquals(0L, (long) m2.get("M13_over_admissions_fault"));
    }

    @Test
    void recoveryClockWaitsForTheBreakerToClose() throws Exception {
        AtomicBoolean down = new AtomicBoolean();
        long[] closeAt = {Long.MAX_VALUE};
        long[] openAt = {Long.MAX_VALUE};
        ChaosRunner.Fault fault = new ChaosRunner.Fault() {
            public void inject() { down.set(true); openAt[0] = System.nanoTime() + 100_000_000L; }

            public void remove() { down.set(false); closeAt[0] = System.nanoTime() + 600_000_000L; }
        };
        RateLimiter limiter = (k, p) -> Decision.allow(1);
        java.util.function.Supplier<String> state = () -> {
            long now = System.nanoTime();
            return now >= openAt[0] && now < closeAt[0] ? "OPEN" : "CLOSED";
        };
        Map<String, Object> m = ChaosRunner.run(limiter, limiter, fault, state, CFG);

        long opened = (long) m.get("breaker_open_after_ms");
        assertTrue(opened >= 60 && opened <= 300, "opened after " + opened);
        long mttr = (long) m.get("M12_mttr_ms");
        assertTrue(mttr >= 500 && mttr <= 900, "mttr=" + mttr);
    }

    @Test
    void mttrIsMinusOneWhenTheStoreNeverRecovers() throws Exception {
        AtomicBoolean down = new AtomicBoolean();
        ChaosRunner.Fault fault = new ChaosRunner.Fault() {
            public void inject() { down.set(true); }

            public void remove() { /* fault stays: the limiter keeps failing */ }
        };
        RateLimiter limiter = (k, p) -> {
            if (down.get()) throw new IllegalStateException("still down");
            return Decision.allow(1);
        };
        Map<String, Object> m = ChaosRunner.run(limiter, limiter, fault, () -> "CLOSED", CFG);
        assertEquals(-1L, m.get("M12_mttr_ms"));
    }
}
