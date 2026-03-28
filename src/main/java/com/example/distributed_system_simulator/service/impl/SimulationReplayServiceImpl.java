package com.example.distributed_system_simulator.service.impl;

import com.example.distributed_system_simulator.data.dto.Edge;
import com.example.distributed_system_simulator.data.dto.ServiceNode;
import com.example.distributed_system_simulator.data.dto.SimulationEvent;
import com.example.distributed_system_simulator.data.dto.SimulationGraphRequest;
import com.example.distributed_system_simulator.data.model.SimulationEventEntity;
import com.example.distributed_system_simulator.data.model.SimulationRun;
import com.example.distributed_system_simulator.repository.SimulationEventRepository;
import com.example.distributed_system_simulator.repository.SimulationRunRepository;
import com.example.distributed_system_simulator.service.SimulationReplayService;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Slf4j
@Service
@RequiredArgsConstructor
public class SimulationReplayServiceImpl implements SimulationReplayService {

    private final SimulationEventRepository eventRepository;
    private final SimpMessagingTemplate messagingTemplate;
    private final SimulationRunRepository simulationRunRepository;
    private final ExecutorService executor = Executors.newFixedThreadPool(5);

    @Override
    public void replay(String simulationId) {

        List<SimulationEventEntity> events =
                eventRepository.findBySimulationRunIdOrderByTimestampAsc(simulationId);

        log.info("Replaying {} events...", events.size());

        for (SimulationEventEntity event : events) {

            SimulationEvent dto = new SimulationEvent(
                    event.getService(),
                    event.getStatus().name(),
                    event.getDelay(),
                    event.getTimestamp().atZone(java.time.ZoneId.systemDefault()).toInstant().toEpochMilli(),
                    event.getRetryCount()
            );

            log.info("{} → {}{}",
                    dto.getService(),
                    dto.getStatus(),
                    dto.getStatus().equals("RETRY") ? "_" + dto.getRetryCount() : ""
            );

            messagingTemplate.convertAndSend("/topic/simulation", dto);

            try {
                Thread.sleep(event.getDelay());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public void replayDag(String simulationId) {

        // 1. Fetch SimulationRun (for DAG)
        SimulationRun run = simulationRunRepository.findById(simulationId)
                .orElseThrow(() -> new RuntimeException("Simulation not found"));

        if (run.getGraphJson() == null) {
            log.error("No DAG stored for simulation: {}", simulationId);
            return;
        }

        // 2. Parse DAG JSON
        SimulationGraphRequest graphRequest;
        try {
            ObjectMapper mapper = new ObjectMapper();
            graphRequest = mapper.readValue(run.getGraphJson(), SimulationGraphRequest.class);
        } catch (Exception e) {
            throw new RuntimeException("Failed to parse graph JSON", e);
        }

        // 3. Fetch events
        List<SimulationEventEntity> events = eventRepository.findBySimulationRunIdOrderByTimestampAsc(simulationId);

        if (events.isEmpty()) {
            log.warn("No events found for simulation: {}", simulationId);
            return;
        }

        log.info("DAG Replay started for {} events...", events.size());

        // 4. Group events by service
        Map<String, List<SimulationEventEntity>> eventMap = new HashMap<>();
        for (SimulationEventEntity e : events) {
            eventMap.computeIfAbsent(e.getService(), k -> new ArrayList<>()).add(e);
        }

        // 5. Build graph dynamically
        Map<String, List<String>> graph = new HashMap<>();
        Map<String, Integer> inDegree = new HashMap<>();

        // initialize nodes
        for (ServiceNode node : graphRequest.getNodes()) {
            graph.put(node.getName(), new ArrayList<>());
            inDegree.put(node.getName(), 0);
        }

        // build edges
        for (Edge edge : graphRequest.getEdges()) {

            if (!graph.containsKey(edge.getFrom()) || !graph.containsKey(edge.getTo())) {
                log.warn("Invalid edge: {} -> {}", edge.getFrom(), edge.getTo());
                continue;
            }

            graph.get(edge.getFrom()).add(edge.getTo());
            inDegree.put(edge.getTo(), inDegree.get(edge.getTo()) + 1);
        }

        // 6. Find starting nodes
        Queue<String> queue = new LinkedList<>();
        for (String node : inDegree.keySet()) {
            if (inDegree.get(node) == 0) {
                queue.add(node);
            }
        }

        int processedCount = 0;

        // 7. DAG execution (level-wise parallel)
        while (!queue.isEmpty()) {

            int size = queue.size();
            processedCount += size;

            List<CompletableFuture<Void>> futures = new ArrayList<>();
            List<String> executed = new ArrayList<>();

            for (int i = 0; i < size; i++) {
                String service = queue.poll();
                executed.add(service);

                List<SimulationEventEntity> serviceEvents = eventMap.get(service);

                futures.add(CompletableFuture.runAsync(() -> {

                    if (serviceEvents == null) return;

                    for (SimulationEventEntity event : serviceEvents) {

                        SimulationEvent dto = new SimulationEvent(
                                event.getService(),
                                event.getStatus().name(),
                                event.getDelay(),
                                event.getTimestamp()
                                        .atZone(java.time.ZoneId.systemDefault())
                                        .toInstant()
                                        .toEpochMilli(),
                                event.getRetryCount()
                        );

                        // logging
                        if ("RETRY".equals(dto.getStatus())) {
                            log.info("{} → RETRY_{}", dto.getService(), dto.getRetryCount());
                        } else {
                            log.info("{} → {}", dto.getService(), dto.getStatus());
                        }

                        // send via WebSocket
                        messagingTemplate.convertAndSend("/topic/simulation", dto);

                        try {
                            Thread.sleep(event.getDelay());
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }

                }, executor)); // shared executor
            }

            // wait for current level
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

            // reduce dependencies
            for (String done : executed) {
                for (String next : graph.get(done)) {
                    inDegree.put(next, inDegree.get(next) - 1);

                    if (inDegree.get(next) == 0) {
                        queue.add(next);
                    }
                }
            }
        }

        // 8. cycle detection
        if (processedCount != graph.size()) {
            throw new RuntimeException("Cycle detected in graph");
        }

        log.info("DAG Replay completed for simulation: {}", simulationId);
    }

}