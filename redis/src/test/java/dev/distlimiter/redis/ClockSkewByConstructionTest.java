package dev.distlimiter.redis;

import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

/**
 * S12 (clock skew) is satisfied by construction, not measured: the Lua token bucket takes its time from Redis TIME and
 * is given no client timestamp, so two clients with different clocks cannot disagree about refill. This guards that
 * property: if someone adds a client time argument or a local clock call, this fails and S12 must be measured for real.
 */
class ClockSkewByConstructionTest {

    private static String script() throws Exception {
        try (InputStream in = RedisTokenBucketLimiter.class.getResourceAsStream("/lua/token_bucket.lua")) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    @Test
    void scriptReadsTimeFromRedisOnlyAndTakesExactlyFiveArguments() throws Exception {
        String lua = script();
        assertTrue(lua.contains("redis.call('TIME')"));
        assertFalse(lua.contains("os.time") || lua.contains("os.clock"), "no local clock in the script");
        for (int i = 1; i <= 5; i++) assertTrue(lua.contains("ARGV[" + i + "]"), "ARGV[" + i + "]");
        assertFalse(lua.contains("ARGV[6]"), "a sixth argument would be a candidate client timestamp");
    }
}
