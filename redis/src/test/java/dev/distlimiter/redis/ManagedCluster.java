package dev.distlimiter.redis;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** A local Redis Cluster of N masters (no replicas) made of redis-server processes and created with redis-cli. */
final class ManagedCluster implements AutoCloseable {

    private final List<Process> processes = new ArrayList<>();
    private final List<Integer> ports = new ArrayList<>();
    private final Path dir;

    ManagedCluster(int masters) throws Exception {
        dir = Files.createTempDirectory("distlimiter-cluster");
        for (int i = 0; i < masters; i++) {
            int port, bus;
            try (ServerSocket a = new ServerSocket(0); ServerSocket b = new ServerSocket(0)) {
                port = a.getLocalPort();
                bus = b.getLocalPort();
            }
            // the bus port is port + 10000 by default; pick ports whose bus port is free instead of assuming it
            while (!busFree(port + 10000)) {
                try (ServerSocket a = new ServerSocket(0)) {
                    port = a.getLocalPort();
                }
            }
            Path nodeDir = Files.createDirectory(dir.resolve("n" + port));
            processes.add(new ProcessBuilder("redis-server", "--port", Integer.toString(port), "--cluster-enabled", "yes",
                    "--cluster-config-file", nodeDir.resolve("nodes.conf").toString(), "--cluster-node-timeout", "5000",
                    "--save", "", "--appendonly", "no", "--dir", nodeDir.toString())
                    .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start());
            ports.add(port);
        }
        for (int p : ports) waitForPort(p);
        List<String> cmd = new ArrayList<>(List.of("redis-cli", "--cluster", "create"));
        for (int p : ports) cmd.add("127.0.0.1:" + p);
        cmd.addAll(List.of("--cluster-replicas", "0", "--cluster-yes"));
        Process create = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
        if (!create.waitFor(30, TimeUnit.SECONDS) || create.exitValue() != 0) throw new IOException("cluster create failed");
        awaitClusterOk();
    }

    static boolean available() {
        try {
            for (String bin : List.of("redis-server", "redis-cli")) {
                Process p = new ProcessBuilder(bin, "--version").redirectErrorStream(true).start();
                if (!p.waitFor(5, TimeUnit.SECONDS) || p.exitValue() != 0) return false;
            }
            return true;
        } catch (IOException | InterruptedException e) {
            return false;
        }
    }

    List<Integer> ports() {
        return ports;
    }

    private static boolean busFree(int port) {
        try (ServerSocket s = new ServerSocket(port)) {
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    private static void waitForPort(int port) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (System.nanoTime() < end) {
            try (var s = new java.net.Socket("127.0.0.1", port)) {
                return;
            } catch (IOException e) {
                Thread.sleep(25);
            }
        }
        throw new IOException("redis-server did not start on " + port);
    }

    private void awaitClusterOk() throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < end) {
            Process p = new ProcessBuilder("redis-cli", "-p", Integer.toString(ports.get(0)), "cluster", "info")
                    .redirectErrorStream(true).start();
            String out = new String(p.getInputStream().readAllBytes());
            p.waitFor();
            if (out.contains("cluster_state:ok")) return;
            Thread.sleep(100);
        }
        throw new IOException("cluster did not reach state ok");
    }

    @Override
    public void close() {
        processes.forEach(Process::destroyForcibly);
    }
}
