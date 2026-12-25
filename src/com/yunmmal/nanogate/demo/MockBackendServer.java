package com.yunmmal.nanogate.demo;

import java.io.BufferedInputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Lightweight mock HTTP/1.1 upstream node for live demos, failover testing, and benchmarks.
 */
public final class MockBackendServer implements Closeable {
    private final String id;
    private final ServerSocket serverSocket;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicBoolean healthy = new AtomicBoolean(true);
    private final AtomicBoolean return500 = new AtomicBoolean(false);
    private final AtomicLong hits = new AtomicLong();
    private volatile boolean running = true;

    public MockBackendServer(String id, int port) throws IOException {
        this.id = id;
        this.serverSocket = new ServerSocket();
        this.serverSocket.setReuseAddress(true);
        this.serverSocket.bind(new InetSocketAddress("127.0.0.1", port));
    }

    public String id() { return id; }
    public int port() { return serverSocket.getLocalPort(); }
    public long hits() { return hits.get(); }
    public void setHealthy(boolean h) { healthy.set(h); }
    public void setReturn500(boolean fail) { return500.set(fail); }

    public void start() {
        Thread.ofVirtual().name("mock-" + id).start(() -> {
            while (running) {
                try {
                    Socket s = serverSocket.accept();
                    s.setTcpNoDelay(true);
                    executor.submit(() -> serve(s));
                } catch (SocketException se) {
                    if (!running) break;
                } catch (IOException ignored) {
                }
            }
        });
    }

    private void serve(Socket sock) {
        try (Socket s = sock;
             InputStream in = new BufferedInputStream(s.getInputStream(), 4096);
             OutputStream out = s.getOutputStream()) {
            byte[] buf = new byte[2048];
            int n = in.read(buf);
            if (n <= 0) return;
            String req = new String(buf, 0, n, StandardCharsets.US_ASCII);
            int sp1 = req.indexOf(' ');
            int sp2 = sp1 > 0 ? req.indexOf(' ', sp1 + 1) : -1;
            String path = (sp1 > 0 && sp2 > sp1) ? req.substring(sp1 + 1, sp2) : "/";

            if ("/health".equals(path)) {
                int code = healthy.get() ? 200 : 503;
                String body = healthy.get() ? "OK" : "UNHEALTHY";
                writeReply(out, code, body);
                return;
            }

            long hitNo = hits.incrementAndGet();
            if (return500.get()) {
                writeReply(out, 500, "{\"error\":\"simulated_backend_crash\",\"node\":\"" + id + "\"}");
                return;
            }
            String body = String.format(Locale.ROOT, "{\"node\":\"%s\",\"path\":\"%s\",\"hit\":%d}", id, path, hitNo);
            writeReply(out, 200, body);
        } catch (IOException ignored) {
        }
    }

    private static void writeReply(OutputStream out, int code, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        String reason = code == 200 ? "OK" : (code == 503 ? "Service Unavailable" : "Internal Server Error");
        String hdr = "HTTP/1.1 " + code + " " + reason + "\r\nContent-Type: application/json\r\nContent-Length: "
                + bytes.length + "\r\nConnection: close\r\n\r\n";
        out.write(hdr.getBytes(StandardCharsets.US_ASCII));
        out.write(bytes);
        out.flush();
    }

    @Override
    public void close() throws IOException {
        running = false;
        try { serverSocket.close(); } catch (IOException ignored) {}
        executor.shutdownNow();
    }
}
