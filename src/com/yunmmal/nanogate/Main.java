package com.yunmmal.nanogate;

import com.yunmmal.nanogate.bench.GatewayBenchmark;
import com.yunmmal.nanogate.core.CircuitBreaker;
import com.yunmmal.nanogate.core.GatewayConfig;
import com.yunmmal.nanogate.core.LoadBalancer;
import com.yunmmal.nanogate.demo.MockBackendServer;
import com.yunmmal.nanogate.proxy.HttpReverseProxyServer;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Locale;

public final class Main {
    public static final String VERSION = "1.0.0";

    public static void main(String[] args) throws Exception {
        String cmd = (args.length == 0) ? "demo" : args[0].toLowerCase(Locale.ROOT);
        switch (cmd) {
            case "-v", "--version" -> System.out.println("NanoGate " + VERSION);
            case "-h", "--help", "help" -> {
                System.out.println("NanoGate v" + VERSION + " — Zero-Dependency Java 21 API Gateway & Reverse Proxy");
                System.out.println("  java -jar nanogate.jar demo [--port 8080]       Start gateway + 3 mock backends + live dashboard");
                System.out.println("  java -jar nanogate.jar start --config nanogate.conf [--port 8080]");
                System.out.println("  java -jar nanogate.jar benchmark [--requests 4000] [--concurrency 16]");
            }
            case "benchmark" -> {
                int reqs = Integer.parseInt(getOpt(args, "--requests", "3000"));
                int conc = Integer.parseInt(getOpt(args, "--concurrency", "16"));
                GatewayBenchmark.runAndPrint(reqs, conc);
            }
            case "start" -> {
                int port = Integer.parseInt(getOpt(args, "--port", "8080"));
                Path conf = Paths.get(getOpt(args, "--config", "nanogate.conf"));
                GatewayConfig cfg = GatewayConfig.parseFile(conf);
                try (HttpReverseProxyServer gw = new HttpReverseProxyServer(port, cfg)) {
                    gw.enableConfigHotReload(conf, 1000);
                    System.out.printf("NanoGate v%s listening on http://127.0.0.1:%d (hot-reload: %s)%n", VERSION, gw.port(), conf);
                    System.out.printf("Live Dashboard: http://127.0.0.1:%d/_nanogate/%n", gw.port());
                    gw.startBlocking(3000);
                }
            }
            case "demo" -> {
                int port = Integer.parseInt(getOpt(args, "--port", "8080"));
                try (MockBackendServer b1 = new MockBackendServer("api-node-1", 0);
                     MockBackendServer b2 = new MockBackendServer("api-node-2", 0);
                     MockBackendServer b3 = new MockBackendServer("api-node-3", 0)) {
                    b1.start(); b2.start(); b3.start();
                    List<LoadBalancer.UpstreamNode> nodes = List.of(
                            new LoadBalancer.UpstreamNode("api-node-1", "127.0.0.1", b1.port(), 5, new CircuitBreaker(3, 5000, 2)),
                            new LoadBalancer.UpstreamNode("api-node-2", "127.0.0.1", b2.port(), 3, new CircuitBreaker(3, 5000, 2)),
                            new LoadBalancer.UpstreamNode("api-node-3", "127.0.0.1", b3.port(), 2, new CircuitBreaker(3, 5000, 2)));
                    GatewayConfig cfg = new GatewayConfig(
                            LoadBalancer.Strategy.SMOOTH_WEIGHTED_RR,
                            120, 40, 3, 5000, 2,
                            List.of(new GatewayConfig.RouteRule("/", new LoadBalancer(LoadBalancer.Strategy.SMOOTH_WEIGHTED_RR, nodes))));
                    try (HttpReverseProxyServer gw = new HttpReverseProxyServer(port, cfg)) {
                        System.out.println("===================================================================");
                        System.out.printf("  NanoGate v%s 演示集群已启动！%n", VERSION);
                        System.out.printf("  反向代理入口 : http://127.0.0.1:%d/api/hello%n", gw.port());
                        System.out.printf("  实时监控大屏 : http://127.0.0.1:%d/_nanogate/%n", gw.port());
                        System.out.printf("  模拟后端节点 : node-1(:%d, w=5) | node-2(:%d, w=3) | node-3(:%d, w=2)%n",
                                b1.port(), b2.port(), b3.port());
                        System.out.println("  按 Ctrl+C 停止服务");
                        System.out.println("===================================================================");
                        gw.startBlocking(2000);
                    }
                }
            }
            default -> {
                System.err.println("Unknown command: " + cmd);
                System.exit(1);
            }
        }
    }

    private static String getOpt(String[] args, String k, String def) {
        for (int i = 1; i < args.length - 1; i++) if (args[i].equalsIgnoreCase(k)) return args[i + 1];
        return def;
    }
}
