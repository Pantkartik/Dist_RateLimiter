package dev.distlimiter.spring;

import org.springframework.http.MediaType;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.RouterFunctions;
import org.springframework.web.servlet.function.ServerResponse;

/** Serves {@link RateLimitMetrics} in the Prometheus text format at a configurable path (default {@code /metrics}). */
public final class MetricsEndpoint {

    public static final MediaType PROMETHEUS_TEXT = MediaType.parseMediaType("text/plain;version=0.0.4;charset=utf-8");

    private MetricsEndpoint() {}

    public static RouterFunction<ServerResponse> route(String path, RateLimitMetrics metrics) {
        return RouterFunctions.route()
                .GET(path, request -> ServerResponse.ok().contentType(PROMETHEUS_TEXT).body(metrics.render()))
                .build();
    }
}
