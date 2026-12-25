package com.yunmmal.nanogate.core;

/**
 * 3-State Circuit Breaker (CLOSED -> OPEN -> HALF_OPEN) protecting upstreams from cascading overload.
 */
public final class CircuitBreaker {
    public enum State { CLOSED, OPEN, HALF_OPEN }

    private final int failureThreshold;
    private final long openCooldownMs;
    private final int halfOpenSuccessThreshold;

    private State state = State.CLOSED;
    private int consecutiveFailures = 0;
    private int halfOpenSuccesses = 0;
    private long openedAtMs = 0;
    private long openTransitions = 0;
    private long shortCircuitedCount = 0;

    public CircuitBreaker(int failureThreshold, long openCooldownMs, int halfOpenSuccessThreshold) {
        this.failureThreshold = Math.max(1, failureThreshold);
        this.openCooldownMs = Math.max(100, openCooldownMs);
        this.halfOpenSuccessThreshold = Math.max(1, halfOpenSuccessThreshold);
    }

    public synchronized boolean allowRequest() {
        if (state == State.CLOSED) {
            return true;
        }
        if (state == State.OPEN) {
            long elapsed = System.currentTimeMillis() - openedAtMs;
            if (elapsed >= openCooldownMs) {
                state = State.HALF_OPEN;
                halfOpenSuccesses = 0;
                return true;
            }
            shortCircuitedCount++;
            return false;
        }
        return true; // HALF_OPEN probe
    }

    public synchronized void recordSuccess() {
        consecutiveFailures = 0;
        if (state == State.HALF_OPEN) {
            halfOpenSuccesses++;
            if (halfOpenSuccesses >= halfOpenSuccessThreshold) {
                state = State.CLOSED;
                halfOpenSuccesses = 0;
            }
        }
    }

    public synchronized void recordFailure() {
        if (state == State.HALF_OPEN) {
            tripOpen();
            return;
        }
        consecutiveFailures++;
        if (consecutiveFailures >= failureThreshold) {
            tripOpen();
        }
    }

    private void tripOpen() {
        state = State.OPEN;
        openedAtMs = System.currentTimeMillis();
        consecutiveFailures = 0;
        halfOpenSuccesses = 0;
        openTransitions++;
    }

    public synchronized State state() {
        if (state == State.OPEN && (System.currentTimeMillis() - openedAtMs) >= openCooldownMs) {
            return State.HALF_OPEN;
        }
        return state;
    }

    public synchronized long openTransitions() { return openTransitions; }
    public synchronized long shortCircuitedCount() { return shortCircuitedCount; }
}
