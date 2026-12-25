package com.yunmmal.nanogate.core;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Upstream node + LoadBalancer supporting Nginx Smooth Weighted Round-Robin (SWRR),
 * Least-Connections, and IP-Hash stickiness.
 */
public final class LoadBalancer {
    public enum Strategy { SMOOTH_WEIGHTED_RR, LEAST_CONNECTIONS, IP_HASH }

    public static final class UpstreamNode {
        public final String id;
        public final String host;
        public final int port;
        public final int weight;
        public final CircuitBreaker circuitBreaker;

        public final AtomicBoolean healthy = new AtomicBoolean(true);
        public final AtomicInteger inFlight = new AtomicInteger(0);
        public final AtomicLong totalRequests = new AtomicLong(0);
        public final AtomicLong totalFailures = new AtomicLong(0);
        public final AtomicLong totalLatencyNanos = new AtomicLong(0);

        // Guarded by LoadBalancer.swrrLock
        int currentWeight = 0;

        public UpstreamNode(String id, String host, int port, int weight, CircuitBreaker cb) {
            this.id = id;
            this.host = host;
            this.port = port;
            this.weight = Math.max(1, weight);
            this.circuitBreaker = cb;
        }

        public String address() { return host + ":" + port; }

        public double avgLatencyMs() {
            long reqs = totalRequests.get();
            return reqs == 0 ? 0.0 : (totalLatencyNanos.get() / 1_000_000.0) / reqs;
        }
    }

    private final Strategy strategy;
    private final List<UpstreamNode> nodes;
    private final Object swrrLock = new Object();

    public LoadBalancer(Strategy strategy, List<UpstreamNode> nodes) {
        this.strategy = strategy != null ? strategy : Strategy.SMOOTH_WEIGHTED_RR;
        this.nodes = new ArrayList<>(nodes);
    }

    public Strategy strategy() { return strategy; }
    public List<UpstreamNode> nodes() { return nodes; }

    public UpstreamNode select(String clientIp, Set<String> excludedIds) {
        List<UpstreamNode> candidates = new ArrayList<>(nodes.size());
        for (UpstreamNode n : nodes) {
            if (excludedIds != null && excludedIds.contains(n.id)) continue;
            if (!n.healthy.get()) continue;
            if (!n.circuitBreaker.allowRequest()) continue;
            candidates.add(n);
        }
        if (candidates.isEmpty()) return null;
        if (candidates.size() == 1) return candidates.get(0);

        return switch (strategy) {
            case LEAST_CONNECTIONS -> selectLeastConn(candidates);
            case IP_HASH -> selectIpHash(candidates, clientIp);
            case SMOOTH_WEIGHTED_RR -> selectSmoothWeightedRr(candidates);
        };
    }

    private UpstreamNode selectSmoothWeightedRr(List<UpstreamNode> candidates) {
        synchronized (swrrLock) {
            int totalWeight = 0;
            UpstreamNode best = null;
            for (UpstreamNode n : candidates) {
                n.currentWeight += n.weight;
                totalWeight += n.weight;
                if (best == null || n.currentWeight > best.currentWeight) {
                    best = n;
                }
            }
            if (best != null) {
                best.currentWeight -= totalWeight;
            }
            return best;
        }
    }

    private UpstreamNode selectLeastConn(List<UpstreamNode> candidates) {
        UpstreamNode best = candidates.get(0);
        int bestConn = best.inFlight.get();
        for (int i = 1; i < candidates.size(); i++) {
            UpstreamNode c = candidates.get(i);
            int cur = c.inFlight.get();
            if (cur < bestConn || (cur == bestConn && c.totalRequests.get() < best.totalRequests.get())) {
                best = c;
                bestConn = cur;
            }
        }
        return best;
    }

    private UpstreamNode selectIpHash(List<UpstreamNode> candidates, String clientIp) {
        byte[] bytes = (clientIp != null ? clientIp : "127.0.0.1").getBytes(StandardCharsets.UTF_8);
        long h = 0xcbf29ce484222325L;
        for (byte b : bytes) {
            h ^= (b & 0xFFL);
            h *= 0x100000001b3L;
        }
        int idx = (int) Math.floorMod(h, candidates.size());
        return candidates.get(idx);
    }
}
