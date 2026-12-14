package dev.distlimiter.bench;

import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;

import static org.junit.jupiter.api.Assertions.*;

class FaultProxyTest {

    /** Echo server on a free port; returns it so the test can close it. */
    private static ServerSocket echo() throws Exception {
        ServerSocket s = new ServerSocket(0);
        Thread.ofPlatform().daemon().start(() -> {
            while (!s.isClosed()) {
                try {
                    Socket c = s.accept();
                    Thread.ofPlatform().daemon().start(() -> {
                        try (c) {
                            InputStream in = c.getInputStream();
                            OutputStream out = c.getOutputStream();
                            byte[] buf = new byte[1024];
                            int n;
                            while ((n = in.read(buf)) > 0) {
                                out.write(buf, 0, n);
                                out.flush();
                            }
                        } catch (Exception ignored) {
                        }
                    });
                } catch (Exception e) {
                    return;
                }
            }
        });
        return s;
    }

    private static long roundTripMillis(Socket c, byte[] msg) throws Exception {
        long t0 = System.nanoTime();
        c.getOutputStream().write(msg);
        c.getOutputStream().flush();
        byte[] got = c.getInputStream().readNBytes(msg.length);
        assertArrayEquals(msg, got);
        return (System.nanoTime() - t0) / 1_000_000L;
    }

    @Test
    void passesBytesThroughAndAddsConfiguredLatency() throws Exception {
        try (ServerSocket target = echo(); FaultProxy proxy = new FaultProxy("127.0.0.1", target.getLocalPort());
             Socket c = new Socket("127.0.0.1", proxy.port())) {
            byte[] msg = "hello".getBytes();
            long fast = roundTripMillis(c, msg);
            assertTrue(fast < 100, "passthrough took " + fast + " ms");

            proxy.setLatencyMillis(200);
            long slow = roundTripMillis(c, msg);
            assertTrue(slow >= 190 && slow < 600, "delayed round trip " + slow + " ms");

            proxy.clearFaults();
            long again = roundTripMillis(c, msg);
            assertTrue(again < 100, "after clear " + again + " ms");
        }
    }
}
