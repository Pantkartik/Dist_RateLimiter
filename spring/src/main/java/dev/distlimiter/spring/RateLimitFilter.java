package dev.distlimiter.spring;

import dev.distlimiter.core.Decision;
import dev.distlimiter.core.RateLimiter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.Set;

/**
 * Rejects requests over the limit with 429 and a {@code Retry-After} header, before they reach the controllers.
 *
 * <p>If the limiter itself throws (a bare store with no circuit breaker around it), the request is let through when
 * {@code failOpen} and answered 503 otherwise; either way it is counted in the metrics. Wrap the limiter in a
 * {@code ResilientRateLimiter} to get the breaker and avoid paying the store's timeout on every request.
 */
public final class RateLimitFilter extends OncePerRequestFilter {

    private final RateLimiter limiter;
    private final KeyResolver keys;
    private final RateLimitMetrics metrics;
    private final boolean failOpen;
    private final Set<String> excludedPaths;

    public RateLimitFilter(RateLimiter limiter, KeyResolver keys, RateLimitMetrics metrics, boolean failOpen,
                           Set<String> excludedPaths) {
        this.limiter = Objects.requireNonNull(limiter, "limiter");
        this.keys = Objects.requireNonNull(keys, "keys");
        this.metrics = Objects.requireNonNull(metrics, "metrics");
        this.failOpen = failOpen;
        this.excludedPaths = Set.copyOf(excludedPaths);
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        return excludedPaths.contains(request.getRequestURI());
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String key = keys.resolve(request);
        if (key == null) {
            chain.doFilter(request, response);
            return;
        }
        long t0 = System.nanoTime();
        Decision d;
        try {
            d = limiter.tryAcquire(key);
        } catch (RuntimeException e) {
            metrics.recordError(failOpen, System.nanoTime() - t0);
            logger.warn("rate limiter failed, " + (failOpen ? "letting the request through" : "rejecting the request"), e);
            if (failOpen) {
                chain.doFilter(request, response);
            } else {
                response.setStatus(HttpServletResponse.SC_SERVICE_UNAVAILABLE);
                response.setHeader("Retry-After", "1");
            }
            return;
        }
        metrics.record(d.allowed(), System.nanoTime() - t0);
        if (d.allowed()) {
            response.setHeader("X-RateLimit-Remaining", Long.toString(d.remaining()));
            chain.doFilter(request, response);
            return;
        }
        response.setStatus(429);
        response.setHeader("Retry-After", Long.toString(Math.max(1, (d.retryAfterMs() + 999) / 1000)));
        response.setContentType("application/json");
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.getWriter().write("{\"error\":\"rate_limited\",\"retryAfterMs\":" + d.retryAfterMs() + "}");
    }
}
