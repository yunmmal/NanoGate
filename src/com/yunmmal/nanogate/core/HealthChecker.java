package com.yunmmal.nanogate.core;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/**
 * Active HTTP health checker probing each backend's health path on a schedule
 * with fail/rise hysteresis thresholds.
 */
public final class HealthChecker implements Closeable {
    private final Supplier<List<LoadBalancer.UpstreamNode>> nodesSupplier;
    private final String healthPath;
    private final int timeoutMs;
    private final int failThreshold;
    private final int riseThreshold;

    private final ConcurrentHashMap<String, Integer> failCounts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Integer> riseCounts = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "nanogate-health");
        t.setDaemon(true);
        return t;
    });

    public HealthChecker(
            Supplier<List<LoadBalancer.UpstreamNode>> nodesSupplier,
            String healthPath,
            int timeoutMs,
            int failThreshold,
            int riseThreshold) {
        this.nodesSupplier = nodesSupplier;
        this.healthPath = (healthPath != null && !healthPath.isEmpty()) ? healthPath : "/health";
        this.timeoutMs = Math.max(100, timeoutMs);
        this.failThreshold = Math.max(1, failThreshold);
        this.riseThreshold = Math.max(1, riseThreshold);
    }

    public void start(long intervalMs) {
        scheduler.scheduleWithFixedDelay(this::probeAllOnce, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    }

    public void probeAllOnce() {
        List<LoadBalancer.UpstreamNode> nodes = nodesSupplier.get();
        if (nodes == null) return;
        for (LoadBalancer.UpstreamNode node : nodes) {
            boolean ok = probeSingle(node);
            if (ok) {
                failCounts.put(node.id, 0);
                int r = riseCounts.merge(node.id, 1, Integer::sum);
                if (!node.healthy.get() && r >= riseThreshold) {
                    node.healthy.set(true);
                }
            } else {
                riseCounts.put(node.id, 0);
                int f = failCounts.merge(node.id, 1, Integer::sum);
                if (node.healthy.get() && f >= failThreshold) {
                    node.healthy.set(false);
                }
            }
        }
    }

    private boolean probeSingle(LoadBalancer.UpstreamNode node) {
        try (Socket sock = new Socket()) {
            sock.connect(new InetSocketAddress(node.host, node.port), timeoutMs);
            sock.setSoTimeout(timeoutMs);
            OutputStream out = sock.getOutputStream();
            String req = "GET " + healthPath + " HTTP/1.1\r\nHost: " + node.host + "\r\nConnection: close\r\n\r\n";
            out.write(req.getBytes(StandardCharsets.US_ASCII));
            out.flush();

            InputStream in = sock.getInputStream();
            byte[] buf = new byte[64];
            int n = in.read(buf);
            if (n <= 0) return false;
            String line = new String(buf, 0, n, StandardCharsets.US_ASCII);
            return line.startsWith("HTTP/1.") && (line.contains(" 200") || line.contains(" 204"));
        } catch (IOException ex) {
            return false;
        }
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}
