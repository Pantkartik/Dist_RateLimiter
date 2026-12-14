package dev.distlimiter.spring;

import dev.distlimiter.core.resilience.FailPolicy;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** {@code distlimiter.*} settings. The defaults give an in-process limiter of 100 requests per second per key. */
@ConfigurationProperties("distlimiter")
public class DistLimiterProperties {

    private boolean enabled = true;
    private long limit = 100;
    private Duration window = Duration.ofSeconds(1);
    /** Bucket capacity; defaults to the limit. */
    private Long burst;
    private String keyHeader = "X-API-Key";
    private FailPolicy failPolicy = FailPolicy.FAIL_OPEN;
    private int breakerThreshold = 5;
    private Duration breakerOpen = Duration.ofSeconds(30);
    /** A store call slower than this counts as a failure; unset disables slow-call detection. */
    private Duration slowCall;
    private String metricsPath = "/metrics";
    private boolean metricsEnabled = true;
    private List<String> excludePaths = new ArrayList<>();
    private final Store store = new Store();

    public static class Store {
        /** The Redis server. Unset means no Redis: limits are enforced per process only. */
        private String host;
        private int port = 6379;
        private Duration timeout = Duration.ofMillis(200);
        private int maxConnections = 64;

        public String getHost() { return host; }
        public void setHost(String host) { this.host = host; }
        public int getPort() { return port; }
        public void setPort(int port) { this.port = port; }
        public Duration getTimeout() { return timeout; }
        public void setTimeout(Duration timeout) { this.timeout = timeout; }
        public int getMaxConnections() { return maxConnections; }
        public void setMaxConnections(int maxConnections) { this.maxConnections = maxConnections; }
    }

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }
    public long getLimit() { return limit; }
    public void setLimit(long limit) { this.limit = limit; }
    public Duration getWindow() { return window; }
    public void setWindow(Duration window) { this.window = window; }
    public Long getBurst() { return burst; }
    public void setBurst(Long burst) { this.burst = burst; }
    public String getKeyHeader() { return keyHeader; }
    public void setKeyHeader(String keyHeader) { this.keyHeader = keyHeader; }
    public FailPolicy getFailPolicy() { return failPolicy; }
    public void setFailPolicy(FailPolicy failPolicy) { this.failPolicy = failPolicy; }
    public int getBreakerThreshold() { return breakerThreshold; }
    public void setBreakerThreshold(int breakerThreshold) { this.breakerThreshold = breakerThreshold; }
    public Duration getBreakerOpen() { return breakerOpen; }
    public void setBreakerOpen(Duration breakerOpen) { this.breakerOpen = breakerOpen; }
    public Duration getSlowCall() { return slowCall; }
    public void setSlowCall(Duration slowCall) { this.slowCall = slowCall; }
    public String getMetricsPath() { return metricsPath; }
    public void setMetricsPath(String metricsPath) { this.metricsPath = metricsPath; }
    public boolean isMetricsEnabled() { return metricsEnabled; }
    public void setMetricsEnabled(boolean metricsEnabled) { this.metricsEnabled = metricsEnabled; }
    public List<String> getExcludePaths() { return excludePaths; }
    public void setExcludePaths(List<String> excludePaths) { this.excludePaths = excludePaths; }
    public Store getStore() { return store; }
}
