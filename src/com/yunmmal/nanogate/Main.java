package com.yunmmal.nanogate;

import com.yunmmal.nanogate.bench.GatewayBenchmark;
import com.yunmmal.nanogate.core.CircuitBreaker;
import com.yunmmal.nanogate.core.GatewayConfig;
import com.yunmmal.nanogate.core.LoadBalancer;
import com.yunmmal.nanogate.demo.MockBackendServer;
import com.yunmmal.nanogate.kv.bench.KvBenchmark;
import com.yunmmal.nanogate.kv.protocol.RespServer;
import com.yunmmal.nanogate.kv.storage.LsmEngine;
import com.yunmmal.nanogate.proxy.HttpReverseProxyServer;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public final class Main {
    public static final String VERSION = "2.0.0";

    public static void main(String[] args) throws Exception {
        String cmd = (args.length == 0) ? "demo" : args[0].toLowerCase(Locale.ROOT);
        switch (cmd) {
            case "-v", "--version", "version" -> System.out.println("NanoGate " + VERSION + " (with embedded LogiKV LSM-Tree)");
            case "-h", "--help", "help" -> printUsage();
            case "benchmark" -> {
                int reqs = Integer.parseInt(getOpt(args, "--requests", "2400"));
                int conc = Integer.parseInt(getOpt(args, "--concurrency", "16"));
                int kvOps = Integer.parseInt(getOpt(args, "--kv-ops", "20000"));
                GatewayBenchmark.runAndPrint(reqs, conc);
                System.out.println();
                List<KvBenchmark.BenchRow> rows = KvBenchmark.runAll(kvOps);
                System.out.print(KvBenchmark.formatTable(rows));
            }
            case "start" -> {
                int port = Integer.parseInt(getOpt(args, "--port", "8080"));
                Path conf = Paths.get(getOpt(args, "--config", "nanogate.conf"));
                GatewayConfig cfg = GatewayConfig.parseFile(conf);
                boolean needKv = cfg.cacheEnabled || cfg.kvRespPort > 0;
                LsmEngine kv = needKv ? new LsmEngine(Paths.get(cfg.kvDataDir), LsmEngine.Config.defaults()) : null;
                RespServer resp = (kv != null && cfg.kvRespPort > 0) ? new RespServer(kv, cfg.kvRespPort) : null;
                try (HttpReverseProxyServer gw = new HttpReverseProxyServer(port, cfg)) {
                    if (kv != null) {
                        gw.attachKvCache(kv, cfg.cacheEnabled ? cfg.cacheTtlMs : 0, resp != null ? resp.port() : 0);
                    }
                    if (resp != null) resp.startAsync();
                    gw.enableConfigHotReload(conf, 1000);
                    System.out.printf("NanoGate v%s listening on http://127.0.0.1:%d (hot-reload: %s)%n", VERSION, gw.port(), conf);
                    System.out.printf("Live Dashboard : http://127.0.0.1:%d/_nanogate/%n", gw.port());
                    if (kv != null) {
                        System.out.printf("Embedded LogiKV: dir=%s | cacheTtl=%dms%s%n",
                                Paths.get(cfg.kvDataDir).toAbsolutePath(),
                                cfg.cacheEnabled ? cfg.cacheTtlMs : 0,
                                resp != null ? (" | Redis RESP2=127.0.0.1:" + resp.port()) : "");
                    }
                    gw.startBlocking(3000);
                } finally {
                    if (resp != null) try { resp.close(); } catch (Exception ignored) {}
                    if (kv != null) try { kv.close(); } catch (Exception ignored) {}
                }
            }
            case "demo" -> {
                int port = Integer.parseInt(getOpt(args, "--port", "8080"));
                int respPort = Integer.parseInt(getOpt(args, "--resp-port", "6379"));
                Path dataDir = Paths.get(getOpt(args, "--dir", "nanogate-data"));
                try (MockBackendServer b1 = new MockBackendServer("api-node-1", 0);
                     MockBackendServer b2 = new MockBackendServer("api-node-2", 0);
                     MockBackendServer b3 = new MockBackendServer("api-node-3", 0);
                     LsmEngine kv = new LsmEngine(dataDir, LsmEngine.Config.defaults());
                     RespServer resp = new RespServer(kv, respPort)) {
                    b1.start(); b2.start(); b3.start();
                    resp.startAsync();
                    List<LoadBalancer.UpstreamNode> nodes = List.of(
                            new LoadBalancer.UpstreamNode("api-node-1", "127.0.0.1", b1.port(), 5, new CircuitBreaker(3, 5000, 2)),
                            new LoadBalancer.UpstreamNode("api-node-2", "127.0.0.1", b2.port(), 3, new CircuitBreaker(3, 5000, 2)),
                            new LoadBalancer.UpstreamNode("api-node-3", "127.0.0.1", b3.port(), 2, new CircuitBreaker(3, 5000, 2)));
                    GatewayConfig cfg = new GatewayConfig(
                            LoadBalancer.Strategy.SMOOTH_WEIGHTED_RR,
                            120, 40, 3, 5000, 2,
                            true, 15000, dataDir.toString(), resp.port(),
                            List.of(new GatewayConfig.RouteRule("/", new LoadBalancer(LoadBalancer.Strategy.SMOOTH_WEIGHTED_RR, nodes))));
                    try (HttpReverseProxyServer gw = new HttpReverseProxyServer(port, cfg)) {
                        gw.attachKvCache(kv, 15000, resp.port());
                        System.out.println("=========================================================================");
                        System.out.printf("  NanoGate v%s 一体化集群已启动（API 网关 + 内置 LogiKV LSM-Tree）！%n", VERSION);
                        System.out.printf("  反向代理入口   : http://127.0.0.1:%d/api/hello  (LSM 缓存 TTL=15s)%n", gw.port());
                        System.out.printf("  实时监控大屏   : http://127.0.0.1:%d/_nanogate/%n", gw.port());
                        System.out.printf("  Redis RESP2 口 : 127.0.0.1:%d  (可用 redis-cli -p %d 直连共享存储)%n", resp.port(), resp.port());
                        System.out.printf("  LSM 持久化目录 : %s%n", dataDir.toAbsolutePath());
                        System.out.printf("  模拟后端节点   : node-1(:%d, w=5) | node-2(:%d, w=3) | node-3(:%d, w=2)%n",
                                b1.port(), b2.port(), b3.port());
                        System.out.println("  按 Ctrl+C 停止服务");
                        System.out.println("=========================================================================");
                        gw.startBlocking(2000);
                    }
                }
            }
            case "kv-server", "server" -> {
                int port = Integer.parseInt(getOpt(args, "--port", "6379"));
                Path dir = Paths.get(getOpt(args, "--dir", "nanogate-data"));
                boolean sync = hasFlag(args, "--sync");
                LsmEngine.Config cfg = new LsmEngine.Config(512 * 1024, 4, sync);
                try (LsmEngine engine = new LsmEngine(dir, cfg);
                     RespServer server = new RespServer(engine, port)) {
                    System.out.printf(Locale.ROOT,
                            "NanoGate v%s (Embedded LogiKV RESP2 Server) listening on 127.0.0.1:%d | dataDir=%s | syncWal=%s%n",
                            VERSION, server.port(), dir.toAbsolutePath(), sync);
                    System.out.println("Connect with `redis-cli -p " + server.port() + "` or press Ctrl+C to stop.");
                    server.startBlocking();
                }
            }
            case "kv-shell", "shell" -> {
                Path dir = Paths.get(getOpt(args, "--dir", "nanogate-data"));
                runKvShell(dir);
            }
            default -> {
                System.err.println("Unknown command: " + cmd);
                printUsage();
                System.exit(1);
            }
        }
    }

    private static void runKvShell(Path dir) throws Exception {
        LsmEngine.Config cfg = new LsmEngine.Config(256 * 1024, 4, false);
        try (LsmEngine engine = new LsmEngine(dir, cfg)) {
            System.out.println("===================================================================");
            System.out.println("  NanoGate v" + VERSION + " — 内置 LogiKV LSM-Tree 持久化数据库交互终端");
            System.out.println("  数据目录: " + dir.toAbsolutePath());
            System.out.println("===================================================================");
            System.out.println("命令示例: SET k v [EX 秒] | GET k | DEL k | SCAN prefix | FLUSH | COMPACT | STATS | BENCH | EXIT");

            BufferedReader br = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            while (true) {
                System.out.print("\nnanogate-kv> ");
                String line = br.readLine();
                if (line == null) break;
                line = line.trim();
                if (line.isEmpty()) continue;

                String[] p = line.split("\\s+");
                String op = p[0].toUpperCase(Locale.ROOT);
                if ("EXIT".equals(op) || "QUIT".equals(op)) break;

                try {
                    switch (op) {
                        case "SET" -> {
                            if (p.length < 3) { System.out.println("用法: SET <key> <value> [EX <sec>]"); break; }
                            long ttlMs = 0;
                            if (p.length >= 5 && "EX".equalsIgnoreCase(p[3])) ttlMs = Long.parseLong(p[4]) * 1000L;
                            engine.put(p[1].getBytes(StandardCharsets.UTF_8), p[2].getBytes(StandardCharsets.UTF_8), ttlMs);
                            System.out.println("OK");
                        }
                        case "GET" -> {
                            if (p.length < 2) { System.out.println("用法: GET <key>"); break; }
                            byte[] v = engine.get(p[1].getBytes(StandardCharsets.UTF_8));
                            System.out.println(v == null ? "(nil)" : "\"" + new String(v, StandardCharsets.UTF_8) + "\"");
                        }
                        case "DEL" -> {
                            if (p.length < 2) { System.out.println("用法: DEL <key>"); break; }
                            engine.delete(p[1].getBytes(StandardCharsets.UTF_8));
                            System.out.println("OK");
                        }
                        case "SCAN" -> {
                            byte[] pref = (p.length >= 2 && !"*".equals(p[1])) ? p[1].getBytes(StandardCharsets.UTF_8) : new byte[0];
                            int limit = p.length >= 3 ? Integer.parseInt(p[2]) : 50;
                            Map<byte[], byte[]> map = engine.scanPrefix(pref, limit);
                            if (map.isEmpty()) System.out.println("(empty)");
                            else map.forEach((k, v) -> System.out.println("  " + new String(k, StandardCharsets.UTF_8) + " = " + new String(v, StandardCharsets.UTF_8)));
                        }
                        case "FLUSH" -> { engine.flushMemTable(); System.out.println("MemTable flushed to L0 SSTable."); }
                        case "COMPACT" -> { engine.compact(); System.out.println("K-Way Merge Compaction completed."); }
                        case "STATS", "INFO" -> {
                            LsmEngine.EngineStats st = engine.stats();
                            System.out.printf(Locale.ROOT,
                                    "PUT=%d | GET=%d | DEL=%d | MemEntries=%d (%d B) | Flushes=%d | Compactions=%d | L0=%d L1=%d (%.1f KB) | BloomSkips=%d | DiskReads=%d%n",
                                    st.puts(), st.gets(), st.deletes(), st.memEntries(), st.memBytes(),
                                    st.memFlushes(), st.compactions(), st.l0Count(), st.l1Count(),
                                    st.totalSstBytes() / 1024.0, st.bloomSkips(), st.diskBlockReads());
                        }
                        case "BENCH", "BENCHMARK" -> {
                            List<KvBenchmark.BenchRow> rows = KvBenchmark.runAll(10000);
                            System.out.print(KvBenchmark.formatTable(rows));
                        }
                        case "HELP" -> printUsage();
                        default -> System.out.println("未知命令: " + op + "（输入 HELP 查看用法）");
                    }
                } catch (Exception ex) {
                    System.out.println("[ERR] " + ex.getMessage());
                }
            }
        }
    }

    private static void printUsage() {
        System.out.println("NanoGate v" + VERSION + " — Java 21 API Gateway + Embedded LogiKV LSM-Tree & Redis RESP2");
        System.out.println("  java -jar nanogate.jar demo [--port 8080] [--resp-port 6379]      Full Gateway + 3 Backends + LSM Cache + RESP2");
        System.out.println("  java -jar nanogate.jar start --config nanogate.conf [--port 8080] Start Gateway from config (hot-reload)");
        System.out.println("  java -jar nanogate.jar kv-server [--port 6379] [--dir ./data]     Start standalone LogiKV Redis RESP2 server");
        System.out.println("  java -jar nanogate.jar kv-shell [--dir ./data]                    Interactive LSM-Tree KV terminal");
        System.out.println("  java -jar nanogate.jar benchmark [--requests 2400] [--kv-ops 20000]");
    }

    private static boolean hasFlag(String[] args, String k) {
        for (String a : args) if (a.equalsIgnoreCase(k)) return true;
        return false;
    }

    private static String getOpt(String[] args, String k, String def) {
        for (int i = 1; i < args.length - 1; i++) if (args[i].equalsIgnoreCase(k)) return args[i + 1];
        return def;
    }
}
