package dev.distlimiter.bench;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** A local Redis Cluster of N masters (no replicas): redis-server processes joined with redis-cli. */
final class ClusterProcess implements AutoCloseable {

    private final List<Process> processes = new ArrayList<>();
    private final List<Integer> ports = new ArrayList<>();

    ClusterProcess(int masters) throws Exception {
        Path dir = Files.createTempDirectory("distlimiter-bench-cluster");
        for (int i = 0; i < masters; i++) {
            int port = freePortWithFreeBus();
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
        awaitOk();
    }

    List<Integer> ports() {
        return ports;
    }

    private static int freePortWithFreeBus() throws IOException {
        for (int attempt = 0; attempt < 50; attempt++) {
            try (ServerSocket s = new ServerSocket(0)) {
                int p = s.getLocalPort();
                if (p + 10000 > 65535) continue;
                try (ServerSocket bus = new ServerSocket(p + 10000)) {
                    return p;
                } catch (IOException busTaken) {
                    // try another port
                }
            }
        }
        throw new IOException("no free port pair for a cluster node");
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

    private void awaitOk() throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < end) {
            Process p = new ProcessBuilder("redis-cli", "-p", Integer.toString(ports.get(0)), "cluster", "info").redirectErrorStream(true).start();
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
