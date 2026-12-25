package com.yunmmal.nanogate.bench;

import com.yunmmal.nanogate.core.CircuitBreaker;
import com.yunmmal.nanogate.core.GatewayConfig;
import com.yunmmal.nanogate.core.LoadBalancer;
import com.yunmmal.nanogate.demo.MockBackendServer;
import com.yunmmal.nanogate.proxy.HttpReverseProxyServer;

import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

public final class GatewayBenchmark {
    public static void runAndPrint(int totalRequests, int concurrency) throws Exception {
        int reqs = Math.max(400, totalRequests);
        int conc = Math.max(2, concurrency);
        int perWorker = reqs / conc;
        int actualTotal = perWorker * conc;

        try (MockBackendServer b1 = new MockBackendServer("backend-A", 0);
             MockBackendServer b2 = new MockBackendServer("backend-B", 0);
             MockBackendServer b3 = new MockBackendServer("backend-C", 0)) {
            b1.start(); b2.start(); b3.start();

            List<LoadBalancer.UpstreamNode> nodes = List.of(
                    new LoadBalancer.UpstreamNode("backend-A", "127.0.0.1", b1.port(), 5, new CircuitBreaker(5, 5000, 2)),
                    new LoadBalancer.UpstreamNode("backend-B", "127.0.0.1", b2.port(), 3, new CircuitBreaker(5, 5000, 2)),
                    new LoadBalancer.UpstreamNode("backend-C", "127.0.0.1", b3.port(), 2, new CircuitBreaker(5, 5000, 2)));

            GatewayConfig cfg = new GatewayConfig(
                    LoadBalancer.Strategy.SMOOTH_WEIGHTED_RR,
                    1_000_000, 1_000_000, 5, 5000, 2,
                    List.of(new GatewayConfig.RouteRule("/", new LoadBalancer(LoadBalancer.Strategy.SMOOTH_WEIGHTED_RR, nodes))));

            try (HttpReverseProxyServer gw = new HttpReverseProxyServer(0, cfg)) {
                gw.startAsync(0);
                int gwPort = gw.port();

                long[] latenciesNs = new long[actualTotal];
                AtomicInteger okCount = new AtomicInteger();
                CountDownLatch latch = new CountDownLatch(conc);
                ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor();
                byte[] reqBytes = "GET /api/ping HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".getBytes(StandardCharsets.US_ASCII);

                long t0 = System.nanoTime();
                for (int w = 0; w < conc; w++) {
                    final int wid = w;
                    pool.submit(() -> {
                        byte[] buf = new byte[512];
                        try {
                            for (int i = 0; i < perWorker; i++) {
                                long s = System.nanoTime();
                                try (Socket sock = new Socket("127.0.0.1", gwPort)) {
                                    sock.setTcpNoDelay(true);
                                    OutputStream out = sock.getOutputStream();
                                    out.write(reqBytes);
                                    out.flush();
                                    InputStream in = sock.getInputStream();
                                    int n = in.read(buf);
                                    if (n > 12 && new String(buf, 0, 12, StandardCharsets.US_ASCII).contains("200")) {
                                        okCount.incrementAndGet();
                                    }
                                    while (in.read(buf) >= 0) {}
                                }
                                latenciesNs[wid * perWorker + i] = System.nanoTime() - s;
                            }
                        } catch (Exception ignored) {
                        } finally {
                            latch.countDown();
                        }
                    });
                }
                latch.await();
                long dtNs = System.nanoTime() - t0;
                pool.shutdown();

                Arrays.sort(latenciesNs);
                double qps = okCount.get() * 1e9 / Math.max(1L, dtNs);
                double p50 = latenciesNs[(int) (actualTotal * 0.50)] / 1_000_000.0;
                double p95 = latenciesNs[(int) (actualTotal * 0.95)] / 1_000_000.0;
                double p99 = latenciesNs[(int) (actualTotal * 0.99)] / 1_000_000.0;

                System.out.printf(Locale.ROOT, "NanoGate End-to-End HTTP Reverse Proxy Benchmark (Java %s, %d vThread clients)%n",
                        System.getProperty("java.version"), conc);
                System.out.println("-".repeat(92));
                System.out.printf(Locale.ROOT, "Total Requests : %d (200 OK = %d)%n", actualTotal, okCount.get());
                System.out.printf(Locale.ROOT, "Throughput     : %.0f req/sec%n", qps);
                System.out.printf(Locale.ROOT, "Latency        : P50 = %.2f ms | P95 = %.2f ms | P99 = %.2f ms%n", p50, p95, p99);
                System.out.printf(Locale.ROOT, "SWRR Weights   : backend-A(w=5)=%d | backend-B(w=3)=%d | backend-C(w=2)=%d%n",
                        b1.hits(), b2.hits(), b3.hits());
                System.out.println("-".repeat(92));
            }
        }
    }
}
