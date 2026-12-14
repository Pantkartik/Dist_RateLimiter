package dev.distlimiter.spring;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

/** Shared Redis behind the breaker; the server is a local redis-server process that the test kills. */
@SpringBootTest(classes = TestApp.class, properties = {
        "distlimiter.limit=1", "distlimiter.window=10s", "distlimiter.burst=2",
        "distlimiter.fail-policy=FAIL_OPEN", "distlimiter.breaker-threshold=2", "distlimiter.breaker-open=30s",
        "distlimiter.redis.timeout=300ms"})
@AutoConfigureMockMvc
class RedisBackedServiceTest {

    private static final int PORT = freePort();
    private static final Process REDIS = startRedis();

    @DynamicPropertySource
    static void redis(DynamicPropertyRegistry r) {
        r.add("distlimiter.redis.host", () -> "127.0.0.1");
        r.add("distlimiter.redis.port", () -> PORT);
    }

    @Autowired MockMvc mvc;

    @AfterAll
    static void stop() {
        REDIS.destroyForcibly();
    }

    @Test
    void limitsThroughRedisThenFailsOpenAndExportsBreakerStateWhenRedisDies() throws Exception {
        for (int i = 0; i < 2; i++) mvc.perform(get("/hello").header("X-API-Key", "shared")).andExpect(status().isOk());
        mvc.perform(get("/hello").header("X-API-Key", "shared")).andExpect(status().isTooManyRequests());
        mvc.perform(get("/metrics")).andExpect(content().string(containsString("distlimiter_breaker_state 0")));

        REDIS.destroyForcibly();
        REDIS.waitFor(5, TimeUnit.SECONDS);
        // Fail-open: the over-limit key now passes while the store is down, and the breaker opens.
        for (int i = 0; i < 5; i++) mvc.perform(get("/hello").header("X-API-Key", "shared")).andExpect(status().isOk());
        mvc.perform(get("/metrics"))
                .andExpect(content().string(containsString("distlimiter_breaker_state 2")))
                .andExpect(content().string(containsString("distlimiter_breaker_opened_total 1")));
    }

    private static int freePort() {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static Process startRedis() {
        try {
            Process p = new ProcessBuilder("redis-server", "--port", Integer.toString(PORT), "--save", "", "--appendonly", "no")
                    .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
            long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (System.nanoTime() < end) {
                try (Socket s = new Socket("127.0.0.1", PORT)) {
                    return p;
                } catch (Exception e) {
                    Thread.sleep(20);
                }
            }
            throw new IllegalStateException("redis-server did not start");
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
