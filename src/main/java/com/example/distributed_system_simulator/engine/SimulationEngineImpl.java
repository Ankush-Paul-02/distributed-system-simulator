package com.example.distributed_system_simulator.engine;

import com.example.distributed_system_simulator.data.dto.Edge;
import com.example.distributed_system_simulator.data.dto.ServiceNode;
import com.example.distributed_system_simulator.data.dto.SimulationEvent;
import com.example.distributed_system_simulator.data.dto.SimulationGraphRequest;
import com.example.distributed_system_simulator.data.enums.SimulationStatus;
import com.example.distributed_system_simulator.data.exception.AppInfoException;
import com.example.distributed_system_simulator.data.model.SimulationRun;
import com.example.distributed_system_simulator.redis.RedisPublisher;
import com.example.distributed_system_simulator.repository.SimulationRunRepository;
import com.example.distributed_system_simulator.service.impl.SimulationPersistenceServiceImpl;
import com.example.distributed_system_simulator.util.CircuitBreaker;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Service
@RequiredArgsConstructor
public class SimulationEngineImpl implements SimulationEngine {

    private final Random random = new Random();
    private final RedisPublisher publisher;
    private final Map<String, CircuitBreaker> circuitBreakerMap = new ConcurrentHashMap<>();
    private final ExecutorService executor = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors());
    private final SimulationPersistenceServiceImpl persistenceService;
    private final SimulationRunRepository simulationRunRepository;

    @Value("${simulation.default-failure-rate}")
    private double DEFAULT_FAILURE_RATE;
    @Value("${simulation.max-delay}")
    private int MAX_DELAY;

    @PreDestroy
    private void shutDown() {
        executor.shutdown();
    }

    @Override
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

    @Override
    public void executeGraph(SimulationGraphRequest request) throws JsonProcessingException {
        Map<String, ServiceNode> nodeMap = new ConcurrentHashMap<>();
        for (ServiceNode node : request.getNodes()) {
            nodeMap.put(node.getName(), node);
        }

        Map<String, List<String>> adjList = new HashMap<>();
        Map<String, Integer> inDegree = new HashMap<>();

        for (ServiceNode node : request.getNodes()) {
            adjList.put(node.getName(), new ArrayList<>());
            inDegree.put(node.getName(), 0);
        }

        for (Edge edge : request.getEdges()) {
            adjList.get(edge.getFrom()).add(edge.getTo());
            inDegree.put(edge.getTo(), inDegree.get(edge.getTo()) + 1);
        }

        Queue<String> queue = new LinkedList<>();

        // for initial nodes (no dependencies)
        for (String node : inDegree.keySet()) {
            if (inDegree.get(node) == 0) {
                queue.add(node);
            }
        }

        SimulationRun run = persistenceService.createRun();
        AtomicBoolean hasFailure = new AtomicBoolean(false);

        while (!queue.isEmpty()) {
            int size = queue.size();
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            List<String> executedNodes = new ArrayList<>();

            for (int i = 0; i < size; i++) {
                String current = queue.poll();
                executedNodes.add(current);

                ServiceNode node = nodeMap.get(current);

                futures.add(CompletableFuture.runAsync(() -> {
                    try {
                        process(node, run);
                    } catch (Exception e) {
                        hasFailure.set(true);
                    }
                }, executor));
            }
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

            for (String executed : executedNodes) {
                for (String next : adjList.get(executed)) {
                    inDegree.put(next, inDegree.get(next) - 1);

                    if (inDegree.get(next) == 0) {
                        queue.add(next);
                    }
                }
            }
        }

        if (hasFailure.get()) {
            persistenceService.markFailed(run);
        } else {
            persistenceService.markCompleted(run);
        }

        ObjectMapper objectMapper = new ObjectMapper();
        run.setGraphJson(objectMapper.writeValueAsString(request));
        simulationRunRepository.save(run);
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
                    : random.nextInt(MAX_DELAY) + 100;

            Thread.sleep(delay);

            double failureRate = node.getFailureRate() > 0
                    ? node.getFailureRate()
                    : DEFAULT_FAILURE_RATE;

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
        throw new AppInfoException(node.getName() + " failed after retries", HttpStatus.TOO_MANY_REQUESTS);
    }

    private void publish(SimulationRun run,
                         String service,
                         SimulationStatus status,
                         int retryCount,
                         long delay
    ) {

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
