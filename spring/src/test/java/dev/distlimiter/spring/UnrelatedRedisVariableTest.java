package dev.distlimiter.spring;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.boot.test.context.SpringBootTest;

import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Regression: this repository's tests and CI use the environment variable DISTLIMITER_REDIS=host:port, which Spring
 * maps onto {@code distlimiter.redis}. That name must not be a property group, or the context fails to bind.
 */
@SpringBootTest(classes = TestApp.class, properties = "distlimiter.redis=localhost:6379")
class UnrelatedRedisVariableTest {

    @Autowired ApplicationContext context;

    @Test
    void aPlainStringAtDistlimiterRedisIsIgnored() {
        assertNotNull(context.getBean(RateLimitFilter.class));
    }
}
