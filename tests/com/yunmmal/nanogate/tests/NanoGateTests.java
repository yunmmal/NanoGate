package com.yunmmal.nanogate.tests;

import com.yunmmal.nanogate.core.CircuitBreaker;
import com.yunmmal.nanogate.core.GatewayConfig;
import com.yunmmal.nanogate.core.HealthChecker;
import com.yunmmal.nanogate.core.LoadBalancer;
import com.yunmmal.nanogate.core.TokenBucketRateLimiter;
import com.yunmmal.nanogate.demo.MockBackendServer;
import com.yunmmal.nanogate.kv.protocol.RespServer;
import com.yunmmal.nanogate.kv.storage.LsmEngine;
import com.yunmmal.nanogate.proxy.HttpReverseProxyServer;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

public final class NanoGateTests {
    private static int passed = 0;
    private static int failed = 0;

    public static void main(String[] args) {
        System.out.println("===========================================================");
        System.out.println("  NanoGate v2.0 Gateway & LogiKV Fusion Verification Suite");
        System.out.println("===========================================================");

        // Gateway Core (14 tests)
        run("LoadBalancer: Nginx Smooth Weighted RR exact 5:3:2 ratio", NanoGateTests::testSmoothWeightedRr);
        run("LoadBalancer: Least-Connections picks lowest in-flight node", NanoGateTests::testLeastConnections);
        run("LoadBalancer: IP-Hash pins client deterministically", NanoGateTests::testIpHashStickiness);
        run("RateLimiter: enforces burst capacity & multi-IP isolation", NanoGateTests::testRateLimiterBurstAndIsolation);
        run("RateLimiter: refills tokens smoothly over time", NanoGateTests::testRateLimiterRefill);
        run("CircuitBreaker: CLOSED -> OPEN -> HALF_OPEN -> CLOSED lifecycle", NanoGateTests::testCircuitBreakerLifecycle);
        run("CircuitBreaker: HALF_OPEN failure trips immediately back to OPEN", NanoGateTests::testCircuitBreakerHalfOpenFail);
        run("HealthChecker: detects unhealthy node & restores on recovery", NanoGateTests::testActiveHealthChecker);
        run("Config: declarative route parsing & longest-prefix match", NanoGateTests::testConfigParsingAndPrefix);
        run("Config Hot-Reload: live config file update swaps routes atomically", NanoGateTests::testConfigHotReload);
        run("Proxy E2E: HTTP forwarding + X-NanoGate headers + SWRR balance", NanoGateTests::testProxyForwarding);
        run("Proxy Failover: retries cleanly around 500-failing backend", NanoGateTests::testProxyFailoverRetry);
        run("Proxy RateLimit: returns HTTP 429 Too Many Requests under flood", NanoGateTests::testProxyReturns429);
        run("Proxy Admin: /_nanogate/ dashboard, JSON metrics & Prometheus", NanoGateTests::testAdminDashboardAndMetrics);

        // Gateway + Embedded LogiKV Fusion (5 tests)
        run("Fusion Cache: GET miss -> backend -> LSM-Tree HIT bypasses backend", NanoGateTests::testFusionLsmResponseCacheHit);
        run("Fusion Cache TTL: expired LSM entry refreshes automatically from backend", NanoGateTests::testFusionCacheTtlRefresh);
        run("Fusion Persistence: gateway restart serves warm cache from LogiKV disk WAL/SST", NanoGateTests::testFusionCacheSurvivesRestart);
        run("Fusion RESP2 Shared: Redis TCP DEL invalidates live HTTP gateway cache", NanoGateTests::testFusionRespSharedInvalidation);
        run("Fusion Admin: /_nanogate/cache/purge, /kv/compact & enriched metrics", NanoGateTests::testFusionAdminEndpoints);

        System.out.println("-----------------------------------------------------------");
        System.out.printf("Result: %d passed, %d failed (Total %d)%n", passed, failed, passed + failed);
        System.exit(failed == 0 ? 0 : 1);
    }

    @FunctionalInterface private interface Case { void run() throws Exception; }
    private static void run(String name, Case c) {
        try { c.run(); passed++; System.out.println("[PASS] " + name); }
        catch (Throwable t) { failed++; System.out.println("[FAIL] " + name + "\n       " + t.getMessage()); }
    }
    private static void check(boolean ok, String msg) { if (!ok) throw new AssertionError(msg); }

    private static void rmDir(Path dir) {
        try (Stream<Path> w = Files.walk(dir)) {
            w.sorted(Comparator.reverseOrder()).forEach(p -> {
                try { Files.deleteIfExists(p); } catch (IOException ignored) {}
            });
        } catch (IOException ignored) {}
    }

    private static void testSmoothWeightedRr() {
        List<LoadBalancer.UpstreamNode> nodes = List.of(
                new LoadBalancer.UpstreamNode("A", "127.0.0.1", 1, 5, new CircuitBreaker(3, 1000, 1)),
                new LoadBalancer.UpstreamNode("B", "127.0.0.1", 2, 3, new CircuitBreaker(3, 1000, 1)),
                new LoadBalancer.UpstreamNode("C", "127.0.0.1", 3, 2, new CircuitBreaker(3, 1000, 1)));
        LoadBalancer lb = new LoadBalancer(LoadBalancer.Strategy.SMOOTH_WEIGHTED_RR, nodes);
        Map<String, Integer> counts = new HashMap<>();
        for (int i = 0; i < 100; i++) counts.merge(lb.select("1.1.1.1", null).id, 1, Integer::sum);
        check(counts.get("A") == 50 && counts.get("B") == 30 && counts.get("C") == 20, "SWRR distribution wrong: " + counts);
    }

    private static void testLeastConnections() {
        var n1 = new LoadBalancer.UpstreamNode("A", "127.0.0.1", 1, 1, new CircuitBreaker(3, 1000, 1));
        var n2 = new LoadBalancer.UpstreamNode("B", "127.0.0.1", 2, 1, new CircuitBreaker(3, 1000, 1));
        n1.inFlight.set(5);
        n2.inFlight.set(1);
        LoadBalancer lb = new LoadBalancer(LoadBalancer.Strategy.LEAST_CONNECTIONS, List.of(n1, n2));
        check("B".equals(lb.select("1.1.1.1", null).id), "Least-connections picked wrong node");
    }

    private static void testIpHashStickiness() {
        List<LoadBalancer.UpstreamNode> nodes = List.of(
                new LoadBalancer.UpstreamNode("A", "127.0.0.1", 1, 1, new CircuitBreaker(3, 1000, 1)),
                new LoadBalancer.UpstreamNode("B", "127.0.0.1", 2, 1, new CircuitBreaker(3, 1000, 1)),
                new LoadBalancer.UpstreamNode("C", "127.0.0.1", 3, 1, new CircuitBreaker(3, 1000, 1)));
        LoadBalancer lb = new LoadBalancer(LoadBalancer.Strategy.IP_HASH, nodes);
        String pinned = lb.select("10.20.30.40", null).id;
        for (int i = 0; i < 20; i++) check(pinned.equals(lb.select("10.20.30.40", null).id), "IP-Hash broke stickiness");
    }

    private static void testRateLimiterBurstAndIsolation() {
        TokenBucketRateLimiter lim = new TokenBucketRateLimiter(5, 1);
        for (int i = 0; i < 5; i++) check(lim.tryAcquire("10.0.0.1"), "Burst token " + i + " denied");
        check(!lim.tryAcquire("10.0.0.1"), "6th burst request should be rejected");
        check(lim.tryAcquire("10.0.0.2"), "Other client IP must not be starved");
    }

    private static void testRateLimiterRefill() throws Exception {
        TokenBucketRateLimiter lim = new TokenBucketRateLimiter(1, 20);
        check(lim.tryAcquire("ip"), "First token");
        check(!lim.tryAcquire("ip"), "Immediate second denied");
        Thread.sleep(75);
        check(lim.tryAcquire("ip"), "Refilled token should be allowed");
    }

    private static void testCircuitBreakerLifecycle() throws Exception {
        CircuitBreaker cb = new CircuitBreaker(2, 120, 2);
        check(cb.state() == CircuitBreaker.State.CLOSED, "Init CLOSED");
        cb.recordFailure();
        cb.recordFailure();
        check(cb.state() == CircuitBreaker.State.OPEN && !cb.allowRequest(), "Should trip OPEN");
        Thread.sleep(150);
        check(cb.allowRequest() && cb.state() == CircuitBreaker.State.HALF_OPEN, "Should enter HALF_OPEN");
        cb.recordSuccess();
        cb.recordSuccess();
        check(cb.state() == CircuitBreaker.State.CLOSED, "Should recover to CLOSED");
    }

    private static void testCircuitBreakerHalfOpenFail() throws Exception {
        CircuitBreaker cb = new CircuitBreaker(1, 100, 2);
        cb.recordFailure();
        Thread.sleep(120);
        check(cb.allowRequest(), "Half-open probe");
        cb.recordFailure();
        check(cb.state() == CircuitBreaker.State.OPEN, "Half-open failure must re-trip OPEN");
    }

    private static void testActiveHealthChecker() throws Exception {
        try (MockBackendServer b = new MockBackendServer("h1", 0)) {
            b.start();
            var node = new LoadBalancer.UpstreamNode("h1", "127.0.0.1", b.port(), 1, new CircuitBreaker(3, 1000, 1));
            try (HealthChecker hc = new HealthChecker(() -> List.of(node), "/health", 500, 2, 2)) {
                b.setHealthy(false);
                hc.probeAllOnce();
                check(node.healthy.get(), "Single fail should wait for failThreshold=2");
                hc.probeAllOnce();
                check(!node.healthy.get(), "Two fails should mark node DOWN");
                b.setHealthy(true);
                hc.probeAllOnce();
                hc.probeAllOnce();
                check(node.healthy.get(), "Two passes should restore node UP");
            }
        }
    }

    private static void testConfigParsingAndPrefix() {
        String txt = """
                strategy = LEAST_CONNECTIONS
                rate.capacity = 50
                rate.refill = 20
                cache.enabled = true
                cache.ttl_ms = 9000
                kv.resp_port = 6379
                route = / | web=127.0.0.1:8001:1
                route = /api/v2 | v2=127.0.0.1:8002:4
                """;
        GatewayConfig cfg = GatewayConfig.parseText(txt);
        check(cfg.strategy == LoadBalancer.Strategy.LEAST_CONNECTIONS, "Strategy mismatch");
        check(cfg.cacheEnabled && cfg.cacheTtlMs == 9000 && cfg.kvRespPort == 6379, "KV cache config parse failed");
        check("v2".equals(cfg.matchRoute("/api/v2/users").loadBalancer().nodes().get(0).id), "Longest prefix failed");
        check("web".equals(cfg.matchRoute("/index.html").loadBalancer().nodes().get(0).id), "Fallback prefix failed");
    }

    private static void testConfigHotReload() throws Exception {
        Path tmp = Files.createTempFile("nanogate_hr_", ".conf");
        try {
            Files.writeString(tmp, "strategy = SMOOTH_WEIGHTED_RR\nroute = / | n1=127.0.0.1:9001:1\n");
            GatewayConfig c1 = GatewayConfig.parseFile(tmp);
            try (HttpReverseProxyServer gw = new HttpReverseProxyServer(0, c1)) {
                gw.enableConfigHotReload(tmp, 60000);
                Thread.sleep(30);
                Files.writeString(tmp, "strategy = IP_HASH\nroute = / | n2=127.0.0.1:9002:3\n");
                check(gw.checkConfigReloadOnce(), "Hot reload did not trigger");
                check(gw.currentConfig().strategy == LoadBalancer.Strategy.IP_HASH && gw.configReloads() == 1, "New strategy not active");
            }
        } finally { Files.deleteIfExists(tmp); }
    }

    private static void testProxyForwarding() throws Exception {
        try (MockBackendServer b1 = new MockBackendServer("n1", 0);
             MockBackendServer b2 = new MockBackendServer("n2", 0)) {
            b1.start(); b2.start();
            GatewayConfig cfg = GatewayConfig.parseText("route = /api | n1=127.0.0.1:" + b1.port() + ":2,n2=127.0.0.1:" + b2.port() + ":1\n");
            try (HttpReverseProxyServer gw = new HttpReverseProxyServer(0, cfg)) {
                gw.startAsync(0);
                for (int i = 0; i < 6; i++) {
                    String resp = httpGet(gw.port(), "/api/item");
                    check(resp.contains("200 OK") && resp.contains("X-NanoGate-Upstream:"), "Proxy reply missing headers");
                }
                check(b1.hits() == 4 && b2.hits() == 2, "Expected 4:2 split, got " + b1.hits() + ":" + b2.hits());
            }
        }
    }

    private static void testProxyFailoverRetry() throws Exception {
        try (MockBackendServer bad = new MockBackendServer("bad", 0);
             MockBackendServer good = new MockBackendServer("good", 0)) {
            bad.setReturn500(true);
            bad.start(); good.start();
            GatewayConfig cfg = GatewayConfig.parseText("retries = 2\nroute = / | bad=127.0.0.1:" + bad.port() + ":5,good=127.0.0.1:" + good.port() + ":1\n");
            try (HttpReverseProxyServer gw = new HttpReverseProxyServer(0, cfg)) {
                gw.startAsync(0);
                String resp = httpGet(gw.port(), "/test");
                check(resp.contains("200 OK") && resp.contains("\"node\":\"good\""), "Failover did not route to good node: " + resp);
                check(gw.retryCount() >= 1, "Expected >=1 retry");
            }
        }
    }

    private static void testProxyReturns429() throws Exception {
        try (MockBackendServer b = new MockBackendServer("n1", 0)) {
            b.start();
            GatewayConfig cfg = GatewayConfig.parseText("rate.capacity = 2\nrate.refill = 0.1\nroute = / | n1=127.0.0.1:" + b.port() + ":1\n");
            try (HttpReverseProxyServer gw = new HttpReverseProxyServer(0, cfg)) {
                gw.startAsync(0);
                check(httpGet(gw.port(), "/a").contains("200 OK"), "Req 1");
                check(httpGet(gw.port(), "/b").contains("200 OK"), "Req 2");
                check(httpGet(gw.port(), "/c").contains("429 Too Many Requests"), "Req 3 must be 429");
                check(gw.status429Count() == 1, "429 metric count mismatch");
            }
        }
    }

    private static void testAdminDashboardAndMetrics() throws Exception {
        GatewayConfig cfg = GatewayConfig.parseText("route = / | n1=127.0.0.1:9999:1\n");
        try (HttpReverseProxyServer gw = new HttpReverseProxyServer(0, cfg)) {
            gw.startAsync(0);
            check(httpGet(gw.port(), "/_nanogate/").contains("NanoGate"), "Dashboard HTML failed");
            check(httpGet(gw.port(), "/_nanogate/metrics").contains("\"upstreams\":["), "Metrics JSON failed");
            check(httpGet(gw.port(), "/_nanogate/prometheus").contains("nanogate_requests_total"), "Prometheus failed");
        }
    }

    private static void testFusionLsmResponseCacheHit() throws Exception {
        Path dir = Files.createTempDirectory("ng_cache_");
        try (MockBackendServer b = new MockBackendServer("origin", 0);
             LsmEngine kv = new LsmEngine(dir, LsmEngine.Config.defaults())) {
            b.start();
            GatewayConfig cfg = GatewayConfig.parseText("route = / | origin=127.0.0.1:" + b.port() + ":1\n");
            try (HttpReverseProxyServer gw = new HttpReverseProxyServer(0, cfg)) {
                gw.attachKvCache(kv, 10_000, 0);
                gw.startAsync(0);

                String r1 = httpGet(gw.port(), "/api/hot");
                check(r1.contains("200 OK") && r1.contains("X-NanoGate-Cache: MISS"), "1st req should be MISS: " + r1);
                for (int i = 0; i < 4; i++) {
                    String r = httpGet(gw.port(), "/api/hot");
                    check(r.contains("200 OK") && r.contains("X-NanoGate-Cache: HIT") && r.contains("logikv-lsm-cache"),
                            "Cached req should HIT LogiKV: " + r);
                }
                check(b.hits() == 1, "Backend should only be hit ONCE, got " + b.hits());
                check(gw.cacheHits() == 4 && gw.cacheMisses() == 1, "Cache counters mismatch");
            }
        } finally { rmDir(dir); }
    }

    private static void testFusionCacheTtlRefresh() throws Exception {
        Path dir = Files.createTempDirectory("ng_ttl_");
        try (MockBackendServer b = new MockBackendServer("origin", 0);
             LsmEngine kv = new LsmEngine(dir, LsmEngine.Config.defaults())) {
            b.start();
            GatewayConfig cfg = GatewayConfig.parseText("route = / | origin=127.0.0.1:" + b.port() + ":1\n");
            try (HttpReverseProxyServer gw = new HttpReverseProxyServer(0, cfg)) {
                gw.attachKvCache(kv, 120, 0);
                gw.startAsync(0);

                check(httpGet(gw.port(), "/api/short").contains("X-NanoGate-Cache: MISS"), "Initial miss");
                check(httpGet(gw.port(), "/api/short").contains("X-NanoGate-Cache: HIT"), "Immediate hit");
                Thread.sleep(180);
                check(httpGet(gw.port(), "/api/short").contains("X-NanoGate-Cache: MISS"), "Expired key must MISS");
                check(b.hits() == 2, "Expected 2 backend hits after TTL expiry, got " + b.hits());
            }
        } finally { rmDir(dir); }
    }

    private static void testFusionCacheSurvivesRestart() throws Exception {
        Path dir = Files.createTempDirectory("ng_persist_");
        try {
            // Phase 1: Populate cache from backend and shut down both gateway & backend
            try (MockBackendServer b = new MockBackendServer("origin", 0);
                 LsmEngine kv1 = new LsmEngine(dir, new LsmEngine.Config(64 * 1024, 4, true))) {
                b.start();
                GatewayConfig cfg = GatewayConfig.parseText("route = / | origin=127.0.0.1:" + b.port() + ":1\n");
                try (HttpReverseProxyServer gw1 = new HttpReverseProxyServer(0, cfg)) {
                    gw1.attachKvCache(kv1, 60_000, 0);
                    gw1.startAsync(0);
                    check(httpGet(gw1.port(), "/api/persistent").contains("X-NanoGate-Cache: MISS"), "Phase 1 miss");
                }
            }
            // Phase 2: Restart gateway pointing at an UNREACHABLE backend; LogiKV WAL still serves warm cache!
            try (LsmEngine kv2 = new LsmEngine(dir, LsmEngine.Config.defaults())) {
                GatewayConfig cfg2 = GatewayConfig.parseText("route = / | dead=127.0.0.1:1:1\n");
                try (HttpReverseProxyServer gw2 = new HttpReverseProxyServer(0, cfg2)) {
                    gw2.attachKvCache(kv2, 60_000, 0);
                    gw2.startAsync(0);
                    String warm = httpGet(gw2.port(), "/api/persistent");
                    check(warm.contains("200 OK") && warm.contains("X-NanoGate-Cache: HIT") && warm.contains("\"node\":\"origin\""),
                            "Restarted gateway failed to serve warm cache from LogiKV WAL: " + warm);
                }
            }
        } finally { rmDir(dir); }
    }

    private static void testFusionRespSharedInvalidation() throws Exception {
        Path dir = Files.createTempDirectory("ng_resp_");
        try (MockBackendServer b = new MockBackendServer("origin", 0);
             LsmEngine kv = new LsmEngine(dir, LsmEngine.Config.defaults());
             RespServer resp = new RespServer(kv, 0)) {
            b.start();
            resp.startAsync();
            GatewayConfig cfg = GatewayConfig.parseText("route = / | origin=127.0.0.1:" + b.port() + ":1\n");
            try (HttpReverseProxyServer gw = new HttpReverseProxyServer(0, cfg)) {
                gw.attachKvCache(kv, 60_000, resp.port());
                gw.startAsync(0);

                check(httpGet(gw.port(), "/api/shared").contains("X-NanoGate-Cache: MISS"), "Initial miss");
                check(httpGet(gw.port(), "/api/shared").contains("X-NanoGate-Cache: HIT"), "Warm hit");

                // Connect via Redis RESP2 TCP protocol to the SAME engine and DEL the cached HTTP entry!
                try (Socket sock = new Socket("127.0.0.1", resp.port())) {
                    OutputStream out = new BufferedOutputStream(sock.getOutputStream());
                    InputStream in = new BufferedInputStream(sock.getInputStream());
                    out.write(RespServer.encodeRespArray("DEL", HttpReverseProxyServer.CACHE_KEY_PREFIX + "/api/shared"));
                    out.flush();
                    StringBuilder line = new StringBuilder();
                    int c;
                    while ((c = in.read()) >= 0 && c != '\n') if (c != '\r') line.append((char) c);
                    check(":1".equals(line.toString()), "RESP2 DEL expected :1, got " + line);
                }

                // Next HTTP GET must now MISS and hit origin backend!
                check(httpGet(gw.port(), "/api/shared").contains("X-NanoGate-Cache: MISS"), "After RESP2 DEL must MISS");
                check(b.hits() == 2, "Expected 2 origin hits after RESP2 invalidation");
            }
        } finally { rmDir(dir); }
    }

    private static void testFusionAdminEndpoints() throws Exception {
        Path dir = Files.createTempDirectory("ng_admin_");
        try (MockBackendServer b = new MockBackendServer("origin", 0);
             LsmEngine kv = new LsmEngine(dir, LsmEngine.Config.defaults())) {
            b.start();
            GatewayConfig cfg = GatewayConfig.parseText("route = / | origin=127.0.0.1:" + b.port() + ":1\n");
            try (HttpReverseProxyServer gw = new HttpReverseProxyServer(0, cfg)) {
                gw.attachKvCache(kv, 60_000, 6379);
                gw.startAsync(0);

                httpGet(gw.port(), "/api/a");
                httpGet(gw.port(), "/api/a");
                String metrics = httpGet(gw.port(), "/_nanogate/metrics");
                check(metrics.contains("\"cache\":{\"enabled\":true") && metrics.contains("\"kv_engine\":{\"attached\":true"),
                        "Enriched metrics missing KV/cache stats: " + metrics);

                String purge = httpGet(gw.port(), "/_nanogate/cache/purge");
                check(purge.contains("\"purged\":1"), "Cache purge expected 1: " + purge);

                String compact = httpGet(gw.port(), "/_nanogate/kv/compact");
                check(compact.contains("\"compacted\":true"), "KV compact failed: " + compact);
            }
        } finally { rmDir(dir); }
    }

    private static String httpGet(int port, String path) throws IOException {
        try (Socket s = new Socket("127.0.0.1", port)) {
            OutputStream out = s.getOutputStream();
            out.write(("GET " + path + " HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").getBytes(StandardCharsets.US_ASCII));
            out.flush();
            InputStream in = s.getInputStream();
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            byte[] buf = new byte[4096];
            int n;
            while ((n = in.read(buf)) >= 0) baos.write(buf, 0, n);
            return baos.toString(StandardCharsets.UTF_8);
        }
    }
}
