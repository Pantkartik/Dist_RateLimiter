package dev.distlimiter.spring;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.MockMvc;

import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/** In-process limiter, burst of 3 and a slow refill (1 per 10 s), so a test sees denials without timing races. */
@SpringBootTest(classes = TestApp.class, properties = {
        "distlimiter.limit=1", "distlimiter.window=10s", "distlimiter.burst=3", "distlimiter.exclude-paths=/health"})
@AutoConfigureMockMvc
class RateLimitFilterTest {

    @Autowired MockMvc mvc;
    @Autowired RateLimitMetrics metrics;

    @Test
    void allowsUpToTheBurstThenAnswers429WithRetryAfter() throws Exception {
        for (int i = 0; i < 3; i++) {
            mvc.perform(get("/hello").header("X-API-Key", "burst-key"))
                    .andExpect(status().isOk())
                    .andExpect(header().string("X-RateLimit-Remaining", String.valueOf(2 - i)));
        }
        mvc.perform(get("/hello").header("X-API-Key", "burst-key"))
                .andExpect(status().isTooManyRequests())
                .andExpect(header().exists("Retry-After"))
                .andExpect(content().string(containsString("rate_limited")));
    }

    @Test
    void retryAfterIsWholeSecondsAtLeastOne() throws Exception {
        for (int i = 0; i < 3; i++) mvc.perform(get("/hello").header("X-API-Key", "retry-key"));
        String v = mvc.perform(get("/hello").header("X-API-Key", "retry-key")).andReturn().getResponse().getHeader("Retry-After");
        org.junit.jupiter.api.Assertions.assertTrue(Integer.parseInt(v) >= 1 && Integer.parseInt(v) <= 10, "Retry-After=" + v);
    }

    @Test
    void keysAreIsolatedAndEmptyHeaderFallsBackToTheRemoteAddress() throws Exception {
        for (int i = 0; i < 3; i++) mvc.perform(get("/hello").header("X-API-Key", "greedy"));
        mvc.perform(get("/hello").header("X-API-Key", "greedy")).andExpect(status().isTooManyRequests());
        mvc.perform(get("/hello").header("X-API-Key", "polite")).andExpect(status().isOk());
        // Blank header must not create a shared "empty key" bucket: it is counted against the caller's address instead.
        for (int i = 0; i < 3; i++) mvc.perform(get("/hello").header("X-API-Key", "  ").with(r -> { r.setRemoteAddr("10.0.0.7"); return r; }));
        mvc.perform(get("/hello").header("X-API-Key", "  ").with(r -> { r.setRemoteAddr("10.0.0.7"); return r; }))
                .andExpect(status().isTooManyRequests());
        mvc.perform(get("/hello").with(r -> { r.setRemoteAddr("10.0.0.8"); return r; })).andExpect(status().isOk());
    }

    @Test
    void forwardedForHeaderIsNotTrustedAsAKey() throws Exception {
        for (int i = 0; i < 4; i++) {
            mvc.perform(get("/hello").header("X-Forwarded-For", "1.2.3." + i).with(r -> { r.setRemoteAddr("10.9.9.9"); return r; }));
        }
        mvc.perform(get("/hello").header("X-Forwarded-For", "9.9.9.9").with(r -> { r.setRemoteAddr("10.9.9.9"); return r; }))
                .andExpect(status().isTooManyRequests());
    }

    @Test
    void excludedPathsAndTheMetricsEndpointAreNeverLimited() throws Exception {
        for (int i = 0; i < 10; i++) {
            mvc.perform(get("/health").header("X-API-Key", "probe")).andExpect(status().isOk());
            mvc.perform(get("/metrics").header("X-API-Key", "probe")).andExpect(status().isOk());
        }
    }

    @Test
    void metricsEndpointExposesCountsInPrometheusFormat() throws Exception {
        long before = metrics.denied();
        for (int i = 0; i < 5; i++) mvc.perform(get("/hello").header("X-API-Key", "metered"));
        mvc.perform(get("/metrics"))
                .andExpect(status().isOk())
                .andExpect(content().contentTypeCompatibleWith("text/plain"))
                .andExpect(content().string(containsString("# TYPE distlimiter_requests_total counter")))
                .andExpect(content().string(containsString("distlimiter_decision_seconds_bucket{le=\"+Inf\"}")))
                .andExpect(content().string(containsString("distlimiter_requests_total{decision=\"denied\"} " + (before + 2))));
    }
}
