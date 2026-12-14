package dev.distlimiter.bench;

import redis.clients.jedis.Jedis;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/** Captures the environment of a run so results are comparable (PRD 5.6 / 7.5). */
final class Environment {

    private Environment() {}

    static Map<String, Object> capture(Jedis jedis) {
        Map<String, Object> env = new LinkedHashMap<>();
        env.put("cpu", cpuModel());
        env.put("cores", Runtime.getRuntime().availableProcessors());
        env.put("ram_gb", Math.round(totalRamBytes() / 1e9));
        env.put("jvm", System.getProperty("java.vendor") + " " + System.getProperty("java.version"));
        env.put("jvm_flags", String.join(" ", java.lang.management.ManagementFactory.getRuntimeMXBean().getInputArguments()
                .stream().filter(a -> !a.startsWith("-Djavax") && !a.startsWith("-Dhttp")).toList()));
        env.put("os", System.getProperty("os.name") + " " + System.getProperty("os.version"));
        env.put("redis", redisVersion(jedis));
        env.put("instance", System.getenv().getOrDefault("INSTANCE_TYPE", "local"));
        env.put("region", System.getenv().getOrDefault("AWS_REGION", "n/a"));
        return env;
    }

    static String gitSha() {
        String env = System.getenv("GIT_SHA");
        if (env != null && !env.isBlank()) return env;
        try {
            Process p = new ProcessBuilder("git", "rev-parse", "--short", "HEAD").redirectErrorStream(true).start();
            String out = new String(p.getInputStream().readAllBytes()).trim();
            return p.waitFor() == 0 ? out : "unknown";
        } catch (Exception e) {
            return "unknown";
        }
    }

    private static String cpuModel() {
        try {
            for (String line : Files.readAllLines(Path.of("/proc/cpuinfo"))) {
                if (line.startsWith("model name")) return line.substring(line.indexOf(':') + 1).trim();
            }
        } catch (Exception ignored) {
        }
        return System.getProperty("os.arch");
    }

    private static long totalRamBytes() {
        var os = java.lang.management.ManagementFactory.getOperatingSystemMXBean();
        if (os instanceof com.sun.management.OperatingSystemMXBean s) return s.getTotalMemorySize();
        return 0;
    }

    private static String redisVersion(Jedis jedis) {
        for (String line : jedis.info("server").split("\r?\n")) {
            if (line.startsWith("redis_version:")) return line.substring("redis_version:".length()).trim();
        }
        return "unknown";
    }
}
