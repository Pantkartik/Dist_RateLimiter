package dev.distlimiter.bench;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/**
 * A narrated end-to-end walk-through (make demo): a Spring service with the rate-limit filter, backed by a real
 * redis-server that is killed and restarted while requests keep arriving. Everything shown is real output.
 */
public final class DemoMain {

    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private static String base;

    public static void main(String[] args) throws Exception {
        try (RedisProcess redis = new RedisProcess()) {
            redis.start();
            step("Start redis-server on port " + redis.port() + " and a Spring service with the filter: 1 request/s refill, burst 3,"
                    + " fail-open, circuit breaker opens after 2 failures and probes again after 3 s");
            try (var ctx = ServiceApp.start("distlimiter.limit=1", "distlimiter.window=1s", "distlimiter.burst=3",
                    "distlimiter.store.host=127.0.0.1", "distlimiter.store.port=" + redis.port(),
                    "distlimiter.store.timeout=300ms", "distlimiter.fail-policy=FAIL_OPEN",
                    "distlimiter.breaker-threshold=2", "distlimiter.breaker-open=3s")) {
                base = "http://127.0.0.1:" + ServiceApp.port(ctx);

                step("Five requests as key 'alice': the burst of 3 is allowed, then 429 with Retry-After");
                for (int i = 1; i <= 5; i++) show("alice", i);
                step("One request as key 'bob': separate bucket, allowed");
                show("bob", 1);

                step("SIGKILL redis-server while traffic continues. Requests keep being answered (fail-open), and the breaker opens");
                redis.kill();
                for (int i = 1; i <= 6; i++) show("alice", i);
                printMetrics("distlimiter_breaker_state", "distlimiter_breaker_opened_total", "distlimiter_limiter_errors_total");

                step("Restart redis-server (empty), wait for the breaker's probe (3 s), then limits apply again");
                redis.start();
                Thread.sleep(3500);
                for (int i = 1; i <= 5; i++) show("alice", i);
                printMetrics("distlimiter_breaker_state", "distlimiter_requests_total", "distlimiter_store_failures_total");
            }
        }
    }

    private static void step(String text) {
        System.out.println("\n== " + text);
    }

    private static void show(String key, int n) throws Exception {
        HttpResponse<String> r = HTTP.send(HttpRequest.newBuilder(URI.create(base + "/hello")).header("X-API-Key", key).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        String remaining = r.headers().firstValue("X-RateLimit-Remaining").orElse("-");
        String retry = r.headers().firstValue("Retry-After").orElse("-");
        System.out.printf("  %s #%d -> %d  remaining=%s retry-after=%s%n", key, n, r.statusCode(), remaining, retry);
    }

    private static void printMetrics(String... prefixes) throws Exception {
        String body = HTTP.send(HttpRequest.newBuilder(URI.create(base + "/metrics")).GET().build(), HttpResponse.BodyHandlers.ofString()).body();
        System.out.println("  /metrics:");
        for (String line : body.split("\n")) {
            if (line.startsWith("#")) continue;
            for (String p : prefixes) if (line.startsWith(p)) System.out.println("    " + line);
        }
    }
}
