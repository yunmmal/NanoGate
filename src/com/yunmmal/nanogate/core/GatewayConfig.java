package com.yunmmal.nanogate.core;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;

/**
 * Declarative routing, resilience & embedded LogiKV cache/RESP2 config with zero-downtime hot-reload.
 * Format (nanogate.conf):
 *   strategy = SMOOTH_WEIGHTED_RR | LEAST_CONNECTIONS | IP_HASH
 *   rate.capacity = 200
 *   rate.refill = 100
 *   cb.failures = 3
 *   cb.cooldown_ms = 5000
 *   retries = 2
 *   cache.enabled = true
 *   cache.ttl_ms = 15000
 *   kv.dir = nanogate-data
 *   kv.resp_port = 6379
 *   route = /api | node1=127.0.0.1:9001:5,node2=127.0.0.1:9002:3,node3=127.0.0.1:9003:2
 */
public final class GatewayConfig {
    public record RouteRule(String pathPrefix, LoadBalancer loadBalancer) {}

    public final LoadBalancer.Strategy strategy;
    public final double rateCapacity;
    public final double rateRefillPerSec;
    public final int cbFailureThreshold;
    public final long cbCooldownMs;
    public final int maxRetries;
    public final boolean cacheEnabled;
    public final long cacheTtlMs;
    public final String kvDataDir;
    public final int kvRespPort;
    public final List<RouteRule> routes;

    public GatewayConfig(
            LoadBalancer.Strategy strategy,
            double rateCapacity,
            double rateRefillPerSec,
            int cbFailureThreshold,
            long cbCooldownMs,
            int maxRetries,
            List<RouteRule> routes) {
        this(strategy, rateCapacity, rateRefillPerSec, cbFailureThreshold, cbCooldownMs, maxRetries,
                false, 0, "nanogate-data", 0, routes);
    }

    public GatewayConfig(
            LoadBalancer.Strategy strategy,
            double rateCapacity,
            double rateRefillPerSec,
            int cbFailureThreshold,
            long cbCooldownMs,
            int maxRetries,
            boolean cacheEnabled,
            long cacheTtlMs,
            String kvDataDir,
            int kvRespPort,
            List<RouteRule> routes) {
        this.strategy = strategy;
        this.rateCapacity = rateCapacity;
        this.rateRefillPerSec = rateRefillPerSec;
        this.cbFailureThreshold = cbFailureThreshold;
        this.cbCooldownMs = cbCooldownMs;
        this.maxRetries = maxRetries;
        this.cacheEnabled = cacheEnabled;
        this.cacheTtlMs = Math.max(0, cacheTtlMs);
        this.kvDataDir = (kvDataDir == null || kvDataDir.isBlank()) ? "nanogate-data" : kvDataDir.trim();
        this.kvRespPort = Math.max(0, kvRespPort);
        List<RouteRule> sorted = new ArrayList<>(routes);
        sorted.sort(Comparator.comparingInt((RouteRule r) -> r.pathPrefix().length()).reversed());
        this.routes = sorted;
    }

    public RouteRule matchRoute(String requestPath) {
        String p = requestPath != null ? requestPath : "/";
        for (RouteRule r : routes) {
            if (p.startsWith(r.pathPrefix())) return r;
        }
        return routes.isEmpty() ? null : routes.get(routes.size() - 1);
    }

    public List<LoadBalancer.UpstreamNode> allUpstreams() {
        List<LoadBalancer.UpstreamNode> all = new ArrayList<>();
        for (RouteRule r : routes) all.addAll(r.loadBalancer().nodes());
        return all;
    }

    public static GatewayConfig parseFile(Path file) throws IOException {
        return parseText(Files.readString(file, StandardCharsets.UTF_8));
    }

    public static GatewayConfig parseText(String text) {
        LoadBalancer.Strategy strat = LoadBalancer.Strategy.SMOOTH_WEIGHTED_RR;
        double rateCap = 500.0;
        double rateRefill = 200.0;
        int cbFail = 3;
        long cbCool = 5000;
        int retries = 2;
        boolean cacheEnabled = false;
        long cacheTtlMs = 15000;
        String kvDir = "nanogate-data";
        int kvRespPort = 0;
        List<String> rawRoutes = new ArrayList<>();

        for (String rawLine : text.replace("\r\n", "\n").split("\n")) {
            String line = rawLine.trim();
            if (line.isEmpty() || line.startsWith("#") || line.startsWith(";")) continue;
            int eq = line.indexOf('=');
            if (eq <= 0) continue;
            String k = line.substring(0, eq).trim().toLowerCase(Locale.ROOT);
            String v = line.substring(eq + 1).trim();

            switch (k) {
                case "strategy" -> strat = LoadBalancer.Strategy.valueOf(v.toUpperCase(Locale.ROOT));
                case "rate.capacity" -> rateCap = Double.parseDouble(v);
                case "rate.refill" -> rateRefill = Double.parseDouble(v);
                case "cb.failures" -> cbFail = Integer.parseInt(v);
                case "cb.cooldown_ms" -> cbCool = Long.parseLong(v);
                case "retries" -> retries = Integer.parseInt(v);
                case "cache.enabled" -> cacheEnabled = Boolean.parseBoolean(v);
                case "cache.ttl_ms" -> cacheTtlMs = Long.parseLong(v);
                case "kv.dir" -> kvDir = v;
                case "kv.resp_port" -> kvRespPort = Integer.parseInt(v);
                case "route" -> rawRoutes.add(v);
            }
        }

        List<RouteRule> parsedRoutes = new ArrayList<>();
        for (String rr : rawRoutes) {
            String[] parts = rr.split("\\|");
            if (parts.length < 2) continue;
            String prefix = parts[0].trim();
            String[] specs = parts[1].split(",");
            List<LoadBalancer.UpstreamNode> nodes = new ArrayList<>();
            for (String spec : specs) {
                String s = spec.trim();
                if (s.isEmpty()) continue;
                String id;
                String addrSpec;
                int eq = s.indexOf('=');
                if (eq > 0) {
                    id = s.substring(0, eq).trim();
                    addrSpec = s.substring(eq + 1).trim();
                } else {
                    id = "node-" + (nodes.size() + 1);
                    addrSpec = s;
                }
                String[] hp = addrSpec.split(":");
                String host = hp[0].trim();
                int port = Integer.parseInt(hp[1].trim());
                int weight = hp.length >= 3 ? Integer.parseInt(hp[2].trim()) : 1;
                nodes.add(new LoadBalancer.UpstreamNode(id, host, port, weight, new CircuitBreaker(cbFail, cbCool, 2)));
            }
            if (!nodes.isEmpty()) {
                parsedRoutes.add(new RouteRule(prefix, new LoadBalancer(strat, nodes)));
            }
        }

        return new GatewayConfig(strat, rateCap, rateRefill, cbFail, cbCool, retries,
                cacheEnabled, cacheTtlMs, kvDir, kvRespPort, parsedRoutes);
    }
}
