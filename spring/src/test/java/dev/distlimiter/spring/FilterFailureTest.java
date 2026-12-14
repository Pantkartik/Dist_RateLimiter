package dev.distlimiter.spring;

import dev.distlimiter.core.RateLimiter;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class FilterFailureTest {

    private static final RateLimiter BROKEN = (k, p) -> {
        throw new IllegalStateException("store down");
    };

    private MockHttpServletResponse call(boolean failOpen, RateLimitMetrics metrics, MockFilterChain chain) throws Exception {
        var filter = new RateLimitFilter(BROKEN, KeyResolver.headerOrRemoteAddress("X-API-Key"), metrics, failOpen, Set.of());
        var resp = new MockHttpServletResponse();
        filter.doFilter(new MockHttpServletRequest("GET", "/hello"), resp, chain);
        return resp;
    }

    @Test
    void failOpenLetsTheRequestThroughAndCountsTheError() throws Exception {
        var metrics = new RateLimitMetrics(null);
        var chain = new MockFilterChain();
        var resp = call(true, metrics, chain);
        assertNotNull(chain.getRequest(), "request reached the chain");
        assertEquals(200, resp.getStatus());
        assertEquals(1, metrics.errors());
        assertTrue(metrics.render().contains("distlimiter_limiter_errors_total{policy=\"fail_open\"} 1"));
    }

    @Test
    void failClosedAnswers503WithoutCallingTheChain() throws Exception {
        var metrics = new RateLimitMetrics(null);
        var chain = new MockFilterChain();
        var resp = call(false, metrics, chain);
        assertNull(chain.getRequest());
        assertEquals(503, resp.getStatus());
        assertEquals("1", resp.getHeader("Retry-After"));
        assertTrue(metrics.render().contains("distlimiter_limiter_errors_total{policy=\"fail_closed\"} 1"));
    }

    @Test
    void aNullKeyExemptsTheRequest() throws Exception {
        var chain = new MockFilterChain();
        new RateLimitFilter(BROKEN, r -> null, new RateLimitMetrics(null), false, Set.of())
                .doFilter(new MockHttpServletRequest("GET", "/x"), new MockHttpServletResponse(), chain);
        assertNotNull(chain.getRequest());
    }
}
