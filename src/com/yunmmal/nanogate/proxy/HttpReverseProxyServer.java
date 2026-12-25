package com.yunmmal.nanogate.proxy;

import com.yunmmal.nanogate.core.GatewayConfig;
import com.yunmmal.nanogate.core.HealthChecker;
import com.yunmmal.nanogate.core.LoadBalancer;
import com.yunmmal.nanogate.core.TokenBucketRateLimiter;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * High-concurrency HTTP/1.1 Reverse Proxy & API Gateway powered by Java 21 Virtual Threads.
 * Supports Smooth Weighted Round-Robin, Token Bucket Rate Limiting, 3-State Circuit Breaker,
 * Active Health Checks, Automatic Retry Failover, Zero-Downtime Config Hot-Reload,
 * and an embedded real-time dark Web Monitoring Dashboard at /_nanogate/.
 */
public final class HttpReverseProxyServer implements Closeable {
    private final ServerSocket serverSocket;
    private final AtomicReference<GatewayConfig> configRef = new AtomicReference<>();
    private final AtomicReference<TokenBucketRateLimiter> limiterRef = new AtomicReference<>();
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final HealthChecker healthChecker;

    private final AtomicLong totalRequests = new AtomicLong();
    private final AtomicLong status2xx = new AtomicLong();
    private final AtomicLong status429 = new AtomicLong();
    private final AtomicLong status5xx = new AtomicLong();
    private final AtomicLong retryCount = new AtomicLong();
    private final AtomicLong configReloads = new AtomicLong();

    // Fixed circular latency ring (last 4096 requests) for real-time P50/P95/P99
    private final long[] latencyRingNanos = new long[4096];
    private final AtomicLong latencyIdx = new AtomicLong();

    private final long startedAtMs = System.currentTimeMillis();
    private volatile boolean running = true;
    private Path watchedConfigFile;
    private long lastConfigMtime;
    private ScheduledExecutorService reloadScheduler;

    public HttpReverseProxyServer(int port, GatewayConfig initialConfig) throws IOException {
        this.configRef.set(initialConfig);
        this.limiterRef.set(new TokenBucketRateLimiter(initialConfig.rateCapacity, initialConfig.rateRefillPerSec));
        this.serverSocket = new ServerSocket();
        this.serverSocket.setReuseAddress(true);
        this.serverSocket.bind(new InetSocketAddress("127.0.0.1", port));
        this.healthChecker = new HealthChecker(() -> configRef.get().allUpstreams(), "/health", 800, 2, 2);
    }

    public int port() { return serverSocket.getLocalPort(); }
    public GatewayConfig currentConfig() { return configRef.get(); }
    public HealthChecker healthChecker() { return healthChecker; }
    public long totalRequests() { return totalRequests.get(); }
    public long status429Count() { return status429.get(); }
    public long retryCount() { return retryCount.get(); }
    public long configReloads() { return configReloads.get(); }

    public void enableConfigHotReload(Path configFile, long pollIntervalMs) throws IOException {
        this.watchedConfigFile = configFile;
        this.lastConfigMtime = Files.getLastModifiedTime(configFile).toMillis();
        this.reloadScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "nanogate-hotreload");
            t.setDaemon(true);
            return t;
        });
        this.reloadScheduler.scheduleWithFixedDelay(this::checkConfigReloadOnce, pollIntervalMs, pollIntervalMs, TimeUnit.MILLISECONDS);
    }

    public boolean checkConfigReloadOnce() {
        if (watchedConfigFile == null || !Files.exists(watchedConfigFile)) return false;
        try {
            long mtime = Files.getLastModifiedTime(watchedConfigFile).toMillis();
            if (mtime != lastConfigMtime) {
                GatewayConfig next = GatewayConfig.parseFile(watchedConfigFile);
                configRef.set(next);
                limiterRef.set(new TokenBucketRateLimiter(next.rateCapacity, next.rateRefillPerSec));
                lastConfigMtime = mtime;
                configReloads.incrementAndGet();
                return true;
            }
        } catch (Exception ignored) {
        }
        return false;
    }

    public void startAsync(long healthCheckIntervalMs) {
        if (healthCheckIntervalMs > 0) healthChecker.start(healthCheckIntervalMs);
        Thread.ofVirtual().name("nanogate-accept").start(this::acceptLoop);
    }

    public void startBlocking(long healthCheckIntervalMs) {
        if (healthCheckIntervalMs > 0) healthChecker.start(healthCheckIntervalMs);
        acceptLoop();
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket client = serverSocket.accept();
                client.setTcpNoDelay(true);
                client.setSoTimeout(5000);
                executor.submit(() -> handleConnection(client));
            } catch (SocketException se) {
                if (!running) break;
            } catch (IOException ignored) {
            }
        }
    }

    private record ParsedHttpRequest(String method, String target, String version, Map<String, String> headers, byte[] body) {}

    private void handleConnection(Socket clientSocket) {
        try (Socket s = clientSocket;
             InputStream in = new BufferedInputStream(s.getInputStream(), 16384);
             OutputStream out = new BufferedOutputStream(s.getOutputStream(), 16384)) {

            ParsedHttpRequest req = readHttpRequest(in);
            if (req == null) return;

            if (req.target().equals("/_nanogate") || req.target().equals("/_nanogate/")) {
                writeHttpResponse(out, 200, "OK", "text/html; charset=utf-8", DASHBOARD_HTML.getBytes(StandardCharsets.UTF_8), null);
                out.flush();
                return;
            }
            if (req.target().startsWith("/_nanogate/metrics")) {
                writeHttpResponse(out, 200, "OK", "application/json; charset=utf-8", buildMetricsJson().getBytes(StandardCharsets.UTF_8), null);
                out.flush();
                return;
            }
            if (req.target().startsWith("/_nanogate/prometheus")) {
                writeHttpResponse(out, 200, "OK", "text/plain; version=0.0.4", buildPrometheusText().getBytes(StandardCharsets.UTF_8), null);
                out.flush();
                return;
            }

            long t0 = System.nanoTime();
            totalRequests.incrementAndGet();

            String clientIp = req.headers().getOrDefault("x-forwarded-for",
                    s.getInetAddress() != null ? s.getInetAddress().getHostAddress() : "127.0.0.1");

            // 1. Token Bucket Rate Limit check
            if (!limiterRef.get().tryAcquire(clientIp)) {
                status429.incrementAndGet();
                recordLatency(System.nanoTime() - t0);
                writeHttpResponse(out, 429, "Too Many Requests", "application/json",
                        "{\"error\":\"rate_limit_exceeded\",\"gateway\":\"NanoGate\"}".getBytes(StandardCharsets.UTF_8),
                        Map.of("Retry-After", "1", "X-NanoGate-Status", "RATE_LIMITED"));
                out.flush();
                return;
            }

            // 2. Longest-prefix Route Match + Retry Failover Loop
            GatewayConfig cfg = configRef.get();
            GatewayConfig.RouteRule rule = cfg.matchRoute(req.target());
            if (rule == null) {
                status5xx.incrementAndGet();
                writeHttpResponse(out, 404, "Not Found", "application/json",
                        "{\"error\":\"no_matching_route\"}".getBytes(StandardCharsets.UTF_8), null);
                out.flush();
                return;
            }

            Set<String> tried = new HashSet<>();
            byte[] upstreamReply = null;
            LoadBalancer.UpstreamNode succeededNode = null;
            int maxAttempts = Math.max(1, cfg.maxRetries + 1);

            for (int attempt = 0; attempt < maxAttempts; attempt++) {
                LoadBalancer.UpstreamNode node = rule.loadBalancer().select(clientIp, tried);
                if (node == null) break;
                tried.add(node.id);
                if (attempt > 0) retryCount.incrementAndGet();

                long uStart = System.nanoTime();
                node.inFlight.incrementAndGet();
                node.totalRequests.incrementAndGet();
                try {
                    byte[] resp = forwardToUpstream(node, req, clientIp);
                    long uDt = System.nanoTime() - uStart;
                    node.totalLatencyNanos.addAndGet(uDt);

                    int code = parseStatusCode(resp);
                    if (code >= 500) {
                        node.totalFailures.incrementAndGet();
                        node.circuitBreaker.recordFailure();
                        continue; // Retry next healthy node
                    }
                    node.circuitBreaker.recordSuccess();
                    upstreamReply = resp;
                    succeededNode = node;
                    break;
                } catch (IOException ex) {
                    node.totalFailures.incrementAndGet();
                    node.circuitBreaker.recordFailure();
                } finally {
                    node.inFlight.decrementAndGet();
                }
            }

            long totalDt = System.nanoTime() - t0;
            recordLatency(totalDt);

            if (upstreamReply != null) {
                status2xx.incrementAndGet();
                out.write(injectProxyHeaders(upstreamReply, succeededNode.id, totalDt / 1_000_000.0));
                out.flush();
            } else {
                status5xx.incrementAndGet();
                writeHttpResponse(out, 503, "Service Unavailable", "application/json",
                        "{\"error\":\"no_healthy_upstream\",\"gateway\":\"NanoGate\"}".getBytes(StandardCharsets.UTF_8),
                        Map.of("X-NanoGate-Status", "UPSTREAM_UNAVAILABLE"));
                out.flush();
            }
        } catch (IOException ignored) {
        }
    }

    private byte[] forwardToUpstream(LoadBalancer.UpstreamNode node, ParsedHttpRequest req, String clientIp) throws IOException {
        try (Socket up = new Socket()) {
            up.connect(new InetSocketAddress(node.host, node.port), 1500);
            up.setTcpNoDelay(true);
            up.setSoTimeout(3000);

            OutputStream uOut = new BufferedOutputStream(up.getOutputStream(), 8192);
            StringBuilder hdr = new StringBuilder(256);
            hdr.append(req.method()).append(' ').append(req.target()).append(" HTTP/1.1\r\n");
            for (Map.Entry<String, String> h : req.headers().entrySet()) {
                String k = h.getKey();
                if ("connection".equals(k) || "proxy-connection".equals(k)) continue;
                hdr.append(k).append(": ").append(h.getValue()).append("\r\n");
            }
            hdr.append("X-Forwarded-For: ").append(clientIp).append("\r\n");
            hdr.append("Connection: close\r\n\r\n");
            uOut.write(hdr.toString().getBytes(StandardCharsets.ISO_8859_1));
            if (req.body() != null && req.body().length > 0) uOut.write(req.body());
            uOut.flush();

            InputStream uIn = up.getInputStream();
            ByteArrayOutputStream resp = new ByteArrayOutputStream(1024);
            byte[] buf = new byte[8192];
            int n;
            while ((n = uIn.read(buf)) >= 0) {
                resp.write(buf, 0, n);
            }
            if (resp.size() == 0) throw new IOException("Empty response from upstream " + node.id);
            return resp.toByteArray();
        }
    }

    private static byte[] injectProxyHeaders(byte[] rawResp, String upstreamId, double latencyMs) {
        String s = new String(rawResp, StandardCharsets.ISO_8859_1);
        int idx = s.indexOf("\r\n");
        if (idx < 0) return rawResp;
        String extra = String.format(Locale.ROOT, "\r\nX-NanoGate-Upstream: %s\r\nX-NanoGate-Latency-Ms: %.2f", upstreamId, latencyMs);
        byte[] head = s.substring(0, idx).getBytes(StandardCharsets.ISO_8859_1);
        byte[] mid = extra.getBytes(StandardCharsets.ISO_8859_1);
        byte[] tail = Arrays.copyOfRange(rawResp, idx, rawResp.length);
        byte[] combined = new byte[head.length + mid.length + tail.length];
        System.arraycopy(head, 0, combined, 0, head.length);
        System.arraycopy(mid, 0, combined, head.length, mid.length);
        System.arraycopy(tail, 0, combined, head.length + mid.length, tail.length);
        return combined;
    }

    private static int parseStatusCode(byte[] rawResp) {
        int lim = Math.min(rawResp.length, 32);
        String line = new String(rawResp, 0, lim, StandardCharsets.US_ASCII);
        String[] parts = line.split(" ");
        if (parts.length >= 2) {
            try { return Integer.parseInt(parts[1].trim()); } catch (NumberFormatException ignored) {}
        }
        return 502;
    }

    private static ParsedHttpRequest readHttpRequest(InputStream in) throws IOException {
        String reqLine = readAsciiLine(in);
        if (reqLine == null || reqLine.isEmpty()) return null;
        String[] parts = reqLine.split(" ");
        if (parts.length < 3) return null;

        Map<String, String> headers = new LinkedHashMap<>();
        int contentLength = 0;
        while (true) {
            String line = readAsciiLine(in);
            if (line == null || line.isEmpty()) break;
            int colon = line.indexOf(':');
            if (colon > 0) {
                String k = line.substring(0, colon).trim().toLowerCase(Locale.ROOT);
                String v = line.substring(colon + 1).trim();
                headers.put(k, v);
                if ("content-length".equals(k)) {
                    try { contentLength = Integer.parseInt(v); } catch (NumberFormatException ignored) {}
                }
            }
        }

        byte[] body = new byte[0];
        if (contentLength > 0 && contentLength <= 10 * 1024 * 1024) {
            body = new byte[contentLength];
            int off = 0;
            while (off < contentLength) {
                int n = in.read(body, off, contentLength - off);
                if (n < 0) break;
                off += n;
            }
        }
        return new ParsedHttpRequest(parts[0], parts[1], parts[2], headers, body);
    }

    private static String readAsciiLine(InputStream in) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream(128);
        int b;
        while ((b = in.read()) >= 0) {
            if (b == '\n') break;
            if (b != '\r') baos.write(b);
        }
        if (b < 0 && baos.size() == 0) return null;
        return baos.toString(StandardCharsets.ISO_8859_1);
    }

    private static void writeHttpResponse(
            OutputStream out,
            int code,
            String reason,
            String contentType,
            byte[] body,
            Map<String, String> extraHeaders) throws IOException {
        StringBuilder sb = new StringBuilder();
        sb.append("HTTP/1.1 ").append(code).append(' ').append(reason).append("\r\n");
        sb.append("Content-Type: ").append(contentType).append("\r\n");
        sb.append("Content-Length: ").append(body.length).append("\r\n");
        sb.append("Connection: close\r\n");
        if (extraHeaders != null) {
            for (Map.Entry<String, String> e : extraHeaders.entrySet()) {
                sb.append(e.getKey()).append(": ").append(e.getValue()).append("\r\n");
            }
        }
        sb.append("\r\n");
        out.write(sb.toString().getBytes(StandardCharsets.ISO_8859_1));
        out.write(body);
    }

    private void recordLatency(long nanos) {
        int pos = (int) (latencyIdx.getAndIncrement() & (latencyRingNanos.length - 1));
        latencyRingNanos[pos] = nanos;
    }

    private double[] computeLatencyPercentilesMs() {
        long count = Math.min(latencyIdx.get(), latencyRingNanos.length);
        if (count == 0) return new double[] { 0, 0, 0 };
        long[] copy = Arrays.copyOf(latencyRingNanos, (int) count);
        Arrays.sort(copy);
        return new double[] {
                copy[(int) (count * 0.50)] / 1_000_000.0,
                copy[Math.min((int) count - 1, (int) (count * 0.95))] / 1_000_000.0,
                copy[Math.min((int) count - 1, (int) (count * 0.99))] / 1_000_000.0
        };
    }

    public String buildMetricsJson() {
        double[] lat = computeLatencyPercentilesMs();
        long uptimeSec = Math.max(1, (System.currentTimeMillis() - startedAtMs) / 1000);
        GatewayConfig cfg = configRef.get();
        TokenBucketRateLimiter lim = limiterRef.get();
        StringBuilder sb = new StringBuilder(512);
        sb.append('{');
        sb.append(String.format(Locale.ROOT,
                "\"uptime_sec\":%d,\"strategy\":\"%s\",\"total_requests\":%d,\"status_2xx\":%d,\"status_429\":%d,\"status_5xx\":%d,\"retries\":%d,\"config_reloads\":%d,\"p50_ms\":%.3f,\"p95_ms\":%.3f,\"p99_ms\":%.3f,\"rate_limit\":{\"capacity\":%.0f,\"refill_per_sec\":%.0f,\"rejected\":%d},\"upstreams\":[",
                uptimeSec, cfg.strategy, totalRequests.get(), status2xx.get(), status429.get(), status5xx.get(),
                retryCount.get(), configReloads.get(), lat[0], lat[1], lat[2],
                lim.capacity(), lim.refillPerSecond(), lim.rejectedCount()));

        List<LoadBalancer.UpstreamNode> nodes = cfg.allUpstreams();
        for (int i = 0; i < nodes.size(); i++) {
            if (i > 0) sb.append(',');
            LoadBalancer.UpstreamNode n = nodes.get(i);
            sb.append(String.format(Locale.ROOT,
                    "{\"id\":\"%s\",\"addr\":\"%s\",\"weight\":%d,\"healthy\":%s,\"cb_state\":\"%s\",\"requests\":%d,\"failures\":%d,\"avg_ms\":%.2f}",
                    n.id, n.address(), n.weight, n.healthy.get(), n.circuitBreaker.state(),
                    n.totalRequests.get(), n.totalFailures.get(), n.avgLatencyMs()));
        }
        sb.append("]}");
        return sb.toString();
    }

    private String buildPrometheusText() {
        return String.format(Locale.ROOT,
                "# TYPE nanogate_requests_total counter\nnanogate_requests_total %d\n" +
                "# TYPE nanogate_rate_limited_total counter\nnanogate_rate_limited_total %d\n" +
                "# TYPE nanogate_retries_total counter\nnanogate_retries_total %d\n",
                totalRequests.get(), status429.get(), retryCount.get());
    }

    @Override
    public void close() throws IOException {
        running = false;
        if (reloadScheduler != null) reloadScheduler.shutdownNow();
        healthChecker.close();
        try { serverSocket.close(); } catch (IOException ignored) {}
        executor.shutdownNow();
    }

    private static final String DASHBOARD_HTML = """
<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8"><title>NanoGate 实时流量监控大屏</title>
<style>
  body{margin:0;font-family:'Segoe UI','Microsoft YaHei UI',sans-serif;background:#0b1120;color:#e2e8f0;padding:24px;}
  h1{margin:0 0 6px;font-size:22px;color:#38bdf8;}
  .sub{color:#94a3b8;font-size:13px;margin-bottom:20px;}
  .grid{display:grid;grid-template-columns:repeat(4,1fr);gap:14px;margin-bottom:20px;}
  .card{background:#111c33;border:1px solid #1e293b;border-radius:10px;padding:16px;}
  .label{font-size:12px;color:#94a3b8;margin-bottom:6px;}
  .val{font-size:26px;font-weight:700;color:#f8fafc;}
  .val.green{color:#34d399;}.val.amber{color:#fbbf24;}.val.red{color:#fb7185;}
  table{width:100%;border-collapse:collapse;background:#111c33;border-radius:10px;overflow:hidden;border:1px solid #1e293b;}
  th,td{padding:11px 14px;text-align:left;border-bottom:1px solid #1e293b;font-size:13px;}
  th{background:#16233d;color:#94a3b8;}
  .pill{padding:3px 9px;border-radius:999px;font-size:12px;font-weight:600;}
  .up{background:#064e3b;color:#34d399;}.down{background:#7f1d1d;color:#fca5a5;}.half{background:#78350f;color:#fde68a;}
  button{background:#2563eb;color:#fff;border:none;border-radius:6px;padding:8px 14px;cursor:pointer;font-weight:600;margin-right:8px;}
  button:hover{background:#1d4ed8;}
</style>
</head>
<body>
  <h1>NanoGate — 高并发 API 网关实时监控面板</h1>
  <div class="sub">Java 21 虚拟线程 · 平滑加权轮询 · 令牌桶限流 · 三态熔断器 · 主动健康检查</div>
  <div style="margin-bottom:16px;">
    <button onclick="burst(30)">模拟发送 30 次请求</button>
    <button onclick="burst(250)">压力突发 250 次（触发限流演示）</button>
    <span id="msg" style="color:#94a3b8;font-size:13px;margin-left:8px;"></span>
  </div>
  <div class="grid">
    <div class="card"><div class="label">总请求数</div><div class="val" id="tot">0</div></div>
    <div class="card"><div class="label">成功响应 (2xx)</div><div class="val green" id="ok">0</div></div>
    <div class="card"><div class="label">令牌桶拦截 (429)</div><div class="val amber" id="r429">0</div></div>
    <div class="card"><div class="label">P50 / P99 延迟 (ms)</div><div class="val" id="lat">0 / 0</div></div>
  </div>
  <table>
    <thead><tr><th>节点 ID</th><th>地址</th><th>权重</th><th>健康状态</th><th>熔断器</th><th>请求数</th><th>失败数</th><th>均耗时(ms)</th></tr></thead>
    <tbody id="rows"></tbody>
  </table>
<script>
async function refresh(){
  const d = await (await fetch('/_nanogate/metrics')).json();
  document.getElementById('tot').textContent = d.total_requests;
  document.getElementById('ok').textContent = d.status_2xx;
  document.getElementById('r429').textContent = d.status_429;
  document.getElementById('lat').textContent = d.p50_ms.toFixed(2)+' / '+d.p99_ms.toFixed(2);
  document.getElementById('rows').innerHTML = d.upstreams.map(u => `
    <tr>
      <td><b>${u.id}</b></td><td>${u.addr}</td><td>${u.weight}</td>
      <td><span class="pill ${u.healthy?'up':'down'}">${u.healthy?'UP':'DOWN'}</span></td>
      <td><span class="pill ${u.cb_state==='CLOSED'?'up':(u.cb_state==='OPEN'?'down':'half')}">${u.cb_state}</span></td>
      <td>${u.requests}</td><td>${u.failures}</td><td>${u.avg_ms.toFixed(2)}</td>
    </tr>`).join('');
}
async function burst(n){
  document.getElementById('msg').textContent = '发送中...';
  let ok=0, lim=0;
  await Promise.all(Array.from({length:n}, ()=>fetch('/api/hello').then(r=>{if(r.status===200)ok++;if(r.status===429)lim++;})));
  document.getElementById('msg').textContent = `完成：200 OK=${ok}，429 限流拦截=${lim}`;
  refresh();
}
setInterval(refresh, 1000); refresh();
</script>
</body></html>
""";
}
