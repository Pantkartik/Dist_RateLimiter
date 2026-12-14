package dev.distlimiter.spring;

import dev.distlimiter.core.Clock;
import dev.distlimiter.core.RateLimitConfig;
import dev.distlimiter.core.RateLimiter;
import dev.distlimiter.core.algo.TokenBucketLimiter;
import dev.distlimiter.core.resilience.FailPolicy;
import dev.distlimiter.core.resilience.ResilienceConfig;
import dev.distlimiter.core.resilience.ResilientRateLimiter;
import dev.distlimiter.redis.RedisTokenBucketLimiter;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.web.servlet.function.RouterFunction;
import org.springframework.web.servlet.function.ServerResponse;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Wires the limiter, filter and metrics endpoint. With {@code distlimiter.redis.host} set, decisions come from the
 * shared Redis token bucket behind the circuit breaker; without it, each process limits on its own.
 */
@AutoConfiguration
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnProperty(prefix = "distlimiter", name = "enabled", matchIfMissing = true)
@EnableConfigurationProperties(DistLimiterProperties.class)
public class DistLimiterAutoConfiguration {

    static RateLimitConfig ruleOf(DistLimiterProperties p) {
        return new RateLimitConfig(p.getLimit(), p.getWindow(), p.getBurst() != null ? p.getBurst() : p.getLimit());
    }

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "distlimiter.redis", name = "host")
    public JedisPool distLimiterJedisPool(DistLimiterProperties p) {
        var r = p.getRedis();
        JedisPoolConfig pc = new JedisPoolConfig();
        pc.setMaxTotal(r.getMaxConnections());
        pc.setMaxIdle(r.getMaxConnections());
        pc.setMaxWait(r.getTimeout()); // never queue longer than one store timeout for a connection
        return new JedisPool(pc, r.getHost(), r.getPort(), (int) r.getTimeout().toMillis());
    }

    @Bean
    @ConditionalOnMissingBean(RateLimiter.class)
    public RateLimiter distLimiter(DistLimiterProperties p, ObjectProvider<JedisPool> pool) {
        RateLimitConfig rule = ruleOf(p);
        JedisPool jedis = pool.getIfAvailable();
        if (jedis == null) {
            return new TokenBucketLimiter(rule, Clock.system());
        }
        var redis = new RedisTokenBucketLimiter(jedis, rule, "distlimiter:");
        var rc = new ResilienceConfig(p.getFailPolicy(), p.getBreakerThreshold(), p.getBreakerOpen(), p.getSlowCall());
        RateLimiter local = p.getFailPolicy() == FailPolicy.LOCAL_FALLBACK ? new TokenBucketLimiter(rule, Clock.system()) : null;
        return new ResilientRateLimiter(redis, rc, Clock.system(), local);
    }

    @Bean
    @ConditionalOnMissingBean
    public RateLimitMetrics distLimiterMetrics(RateLimiter limiter) {
        return new RateLimitMetrics(limiter instanceof ResilientRateLimiter r ? r : null);
    }

    @Bean
    @ConditionalOnMissingBean
    public KeyResolver distLimiterKeyResolver(DistLimiterProperties p) {
        return KeyResolver.headerOrRemoteAddress(p.getKeyHeader());
    }

    @Bean
    @ConditionalOnMissingBean
    public RateLimitFilter distLimiterFilter(RateLimiter limiter, KeyResolver keys, RateLimitMetrics metrics,
                                             DistLimiterProperties p) {
        Set<String> excluded = new LinkedHashSet<>(p.getExcludePaths());
        if (p.isMetricsEnabled()) excluded.add(p.getMetricsPath()); // scraping must not consume or be refused by a bucket
        // A store failure that escapes to the filter has no breaker around it: follow the configured policy.
        boolean failOpen = p.getFailPolicy() != FailPolicy.FAIL_CLOSED;
        return new RateLimitFilter(limiter, keys, metrics, failOpen, excluded);
    }

    @Bean
    @ConditionalOnProperty(prefix = "distlimiter", name = "metrics-enabled", matchIfMissing = true)
    public RouterFunction<ServerResponse> distLimiterMetricsRoute(DistLimiterProperties p, RateLimitMetrics metrics) {
        return MetricsEndpoint.route(p.getMetricsPath(), metrics);
    }
}
