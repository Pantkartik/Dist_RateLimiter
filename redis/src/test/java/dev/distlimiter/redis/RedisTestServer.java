package dev.distlimiter.redis;

import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.concurrent.TimeUnit;

/**
 * Provides a real Redis for integration tests: uses DISTLIMITER_REDIS=host:port when set (CI service),
 * otherwise starts a throwaway {@code redis-server} from PATH on a free port. Returns null when neither
 * is available, and tests then skip via Assumptions.
 */
final class RedisTestServer {

    private static Process process;
    private static JedisPool pool;
    private static boolean initialised;

    private RedisTestServer() {}

    static synchronized JedisPool pool() {
        if (initialised) return pool;
        initialised = true;
        try {
            String env = System.getenv("DISTLIMITER_REDIS");
            String host = "127.0.0.1";
            int port;
            if (env != null && !env.isBlank()) {
                String[] hp = env.split(":");
                host = hp[0];
                port = Integer.parseInt(hp[1]);
            } else {
                port = freePort();
                process = new ProcessBuilder("redis-server", "--port", Integer.toString(port),
                        "--save", "", "--appendonly", "no").redirectErrorStream(true)
                        .redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
                Runtime.getRuntime().addShutdownHook(new Thread(process::destroy));
            }
            JedisPoolConfig cfg = new JedisPoolConfig();
            cfg.setMaxTotal(256);
            JedisPool p = new JedisPool(cfg, host, port);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (System.nanoTime() < deadline) {
                try (var j = p.getResource()) {
                    j.ping();
                    pool = p;
                    return pool;
                } catch (Exception e) {
                    Thread.sleep(50);
                }
            }
            p.close();
        } catch (IOException | InterruptedException | RuntimeException e) {
            // fall through: no Redis available
        }
        return null;
    }

    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }
}
