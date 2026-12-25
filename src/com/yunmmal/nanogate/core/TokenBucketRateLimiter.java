package com.yunmmal.nanogate.core;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe Token Bucket Rate Limiter with per-client IP isolation and automatic stale-bucket eviction.
 */
public final class TokenBucketRateLimiter {
    private static final class Bucket {
        double tokens;
        long lastRefillNanos;
        long lastSeenNanos;

        Bucket(double capacity, long nowNanos) {
            this.tokens = capacity;
            this.lastRefillNanos = nowNanos;
            this.lastSeenNanos = nowNanos;
        }
    }

    private final double capacity;
    private final double refillPerSecond;
    private final ConcurrentHashMap<String, Bucket> buckets = new ConcurrentHashMap<>();
    private final AtomicLong allowedCount = new AtomicLong();
    private final AtomicLong rejectedCount = new AtomicLong();
    private final AtomicLong opsCounter = new AtomicLong();

    public TokenBucketRateLimiter(double capacity, double refillPerSecond) {
        this.capacity = Math.max(1.0, capacity);
        this.refillPerSecond = Math.max(0.1, refillPerSecond);
    }

    public boolean tryAcquire(String clientKey) {
        long now = System.nanoTime();
        Bucket bucket = buckets.computeIfAbsent(clientKey, k -> new Bucket(capacity, now));

        boolean allowed;
        synchronized (bucket) {
            double elapsedSec = (now - bucket.lastRefillNanos) / 1_000_000_000.0;
            if (elapsedSec > 0.0) {
                bucket.tokens = Math.min(capacity, bucket.tokens + elapsedSec * refillPerSecond);
                bucket.lastRefillNanos = now;
            }
            bucket.lastSeenNanos = now;

            if (bucket.tokens >= 1.0) {
                bucket.tokens -= 1.0;
                allowed = true;
            } else {
                allowed = false;
            }
        }

        if (allowed) allowedCount.incrementAndGet();
        else rejectedCount.incrementAndGet();

        // Periodically evict stale IP buckets (idle > 120s) to bound memory
        if ((opsCounter.incrementAndGet() & 4095) == 0 && buckets.size() > 1024) {
            long cutoff = now - 120_000_000_000L;
            buckets.entrySet().removeIf(e -> e.getValue().lastSeenNanos < cutoff);
        }

        return allowed;
    }

    public long allowedCount() { return allowedCount.get(); }
    public long rejectedCount() { return rejectedCount.get(); }
    public int activeClients() { return buckets.size(); }
    public double capacity() { return capacity; }
    public double refillPerSecond() { return refillPerSecond; }
}
