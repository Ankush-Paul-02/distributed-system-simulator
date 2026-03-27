package com.example.distributed_system_simulator.util;


import java.util.concurrent.atomic.AtomicInteger;

public class CircuitBreaker {

    private final AtomicInteger failureCount = new AtomicInteger(0);
    private volatile long lastFailureTime = 0;
    private final int failureThreshold = 3;
    private final long openTimeout = 5000;

    public boolean allowRequest() {
        if (failureCount.get() < failureThreshold) {
            return true;
        }

        long now = System.currentTimeMillis();

        return now - lastFailureTime > openTimeout;
    }

    public void recordSuccess() {
        failureCount.set(0);
    }

    public void recordFailure() {
        failureCount.incrementAndGet();
        lastFailureTime = System.currentTimeMillis();
    }
}
