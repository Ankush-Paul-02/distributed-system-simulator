package com.example.distributed_system_simulator.engine;

import com.example.distributed_system_simulator.model.ServiceNode;
import com.example.distributed_system_simulator.model.SimulationEvent;
import com.example.distributed_system_simulator.model.SimulationRun;
import com.example.distributed_system_simulator.model.SimulationStatus;
import com.example.distributed_system_simulator.redis.RedisPublisher;
import com.example.distributed_system_simulator.service.SimulationPersistenceService;
import com.example.distributed_system_simulator.util.CircuitBreaker;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Service
@RequiredArgsConstructor
public class SimulationEngine {

    private final Random random = new Random();
    private final RedisPublisher publisher;
    private final Map<String, CircuitBreaker> circuitBreakerMap = new ConcurrentHashMap<>();
    private final ExecutorService executor = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());
    private final SimulationPersistenceService persistenceService;

    @Value("${simulation.default-failure-rate}")
    private double defaultFailureRate;
    @Value("${simulation.max-delay}")
    private int maxDelay;

    @PreDestroy
    public void shutDown() {
        executor.shutdown();
    }

    public void execute(List<ServiceNode> nodes) {

        SimulationRun run = persistenceService.createRun();

        // track failure safely
        AtomicBoolean hasFailure = new AtomicBoolean(false);

        List<CompletableFuture<Void>> futures = nodes.stream()
                .map(node -> CompletableFuture.runAsync(() -> {
                    try {
                        process(node, run);
                    } catch (Exception e) {
                        hasFailure.set(true);
                    }
                }, executor))
                .toList();

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

        // final status (single decision point)
        if (hasFailure.get()) {
            persistenceService.markFailed(run);
        } else {
            persistenceService.markCompleted(run);
        }
    }

    private void process(ServiceNode node, SimulationRun run) throws InterruptedException {

        CircuitBreaker circuitBreaker = circuitBreakerMap.computeIfAbsent(
                node.getName(),
                k -> new CircuitBreaker()
        );

        if (!circuitBreaker.allowRequest()) {
            publish(run, node.getName(), SimulationStatus.CIRCUIT_OPEN, 0, 0);
            throw new RuntimeException("Circuit open for " + node.getName());
        }

        int currentAttempts = 0;
        int maxRetries = node.getRetries();

        while (currentAttempts <= maxRetries) {
            currentAttempts++;

            int delay = node.getLatency() > 0
                    ? node.getLatency()
                    : random.nextInt(maxDelay) + 100;

            Thread.sleep(delay);

            double failureRate = node.getFailureRate() > 0
                    ? node.getFailureRate()
                    : defaultFailureRate;

            boolean isFailed = random.nextDouble() < failureRate;

            if (!isFailed) {
                circuitBreaker.recordSuccess();
                publish(run, node.getName(), SimulationStatus.SUCCESS, 0, delay);
                return;
            }

            circuitBreaker.recordFailure();

            if (currentAttempts <= maxRetries) {

                publish(run, node.getName(),
                        SimulationStatus.RETRY,
                        currentAttempts,
                        delay);

                log.info("{} → {}_{}",
                        node.getName(),
                        SimulationStatus.RETRY,
                        currentAttempts
                );

                Thread.sleep(100L * currentAttempts);
            }
        }

        publish(run, node.getName(), SimulationStatus.FAILED, 0, 0);
        throw new RuntimeException(node.getName() + " failed after retries");
    }

    private void publish(SimulationRun run,
                         String service,
                         SimulationStatus status,
                         int retryCount,
                         long delay) {

        publisher.publish(new SimulationEvent(
                service,
                status.name(),
                delay,
                System.currentTimeMillis(),
                retryCount
        ));

        persistenceService.saveEvent(run, service, status, retryCount, delay);

        if (status == SimulationStatus.RETRY) {
            log.info("{} → RETRY_{}", service, retryCount);
        } else {
            log.info("{} → {}", service, status);
        }
    }
}
