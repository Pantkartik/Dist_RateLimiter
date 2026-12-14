package dev.distlimiter.bench;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.LockSupport;

/**
 * A small TCP proxy for fault injection (the role Toxiproxy plays in the PRD), kept in-repo so the benchmarks need no
 * extra binary or Docker. Clients connect to {@link #port()}; bytes are forwarded to the target. A latency can be set
 * at any time and is applied to the target-to-client direction, so every response arrives that much later (round trip
 * grows by that amount, like Toxiproxy's downstream latency toxic). Existing and new connections both obey it.
 */
final class FaultProxy implements AutoCloseable {

    private final String targetHost;
    private final int targetPort;
    private final ServerSocket server;
    private final Set<Socket> open = ConcurrentHashMap.newKeySet();
    private volatile long latencyNanos;
    private volatile boolean closed;

    FaultProxy(String targetHost, int targetPort) throws IOException {
        this.targetHost = targetHost;
        this.targetPort = targetPort;
        this.server = new ServerSocket();
        this.server.bind(new InetSocketAddress("127.0.0.1", 0));
        Thread.ofPlatform().daemon().name("fault-proxy-accept").start(this::acceptLoop);
    }

    int port() {
        return server.getLocalPort();
    }

    void setLatencyMillis(long millis) {
        this.latencyNanos = millis * 1_000_000L;
    }

    void clearFaults() {
        this.latencyNanos = 0;
    }

    private void acceptLoop() {
        while (!closed) {
            try {
                Socket client = server.accept();
                Thread.ofVirtual().start(() -> serve(client));
            } catch (IOException e) {
                if (closed) return;
            }
        }
    }

    private void serve(Socket client) {
        Socket upstream = null;
        try {
            client.setTcpNoDelay(true);
            upstream = new Socket(targetHost, targetPort);
            upstream.setTcpNoDelay(true);
            open.add(client);
            open.add(upstream);
            Socket up = upstream;
            Thread toTarget = Thread.ofVirtual().start(() -> pump(client, up, false));
            pump(up, client, true); // responses: apply latency
            toTarget.join();
        } catch (IOException | InterruptedException e) {
            // connection ended
        } finally {
            closeQuietly(client);
            closeQuietly(upstream);
        }
    }

    private void pump(Socket from, Socket to, boolean delayed) {
        byte[] buf = new byte[16 * 1024];
        try {
            InputStream in = from.getInputStream();
            OutputStream out = to.getOutputStream();
            int n;
            while ((n = in.read(buf)) >= 0) {
                if (delayed) {
                    long due = System.nanoTime() + latencyNanos;
                    long wait;
                    while ((wait = due - System.nanoTime()) > 0) LockSupport.parkNanos(wait);
                }
                out.write(buf, 0, n);
                out.flush();
            }
        } catch (IOException e) {
            // peer closed
        } finally {
            closeQuietly(from);
            closeQuietly(to);
        }
    }

    private void closeQuietly(Socket s) {
        if (s == null) return;
        open.remove(s);
        try {
            s.close();
        } catch (IOException ignored) {
        }
    }

    @Override
    public void close() throws IOException {
        closed = true;
        server.close();
        for (Socket s : open) closeQuietly(s);
    }
}
