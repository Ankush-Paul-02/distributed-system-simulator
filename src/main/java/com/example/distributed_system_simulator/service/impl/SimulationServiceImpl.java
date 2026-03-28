package com.example.distributed_system_simulator.service.impl;

import com.example.distributed_system_simulator.data.dto.ServiceNode;
import com.example.distributed_system_simulator.data.dto.SimulationMetricsResponse;
import com.example.distributed_system_simulator.data.model.SimulationEventEntity;
import com.example.distributed_system_simulator.engine.SimulationEngine;
import com.example.distributed_system_simulator.repository.SimulationEventRepository;
import com.example.distributed_system_simulator.service.SimulationService;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
@RequiredArgsConstructor
public class SimulationServiceImpl implements SimulationService {

    private final ExecutorService executorService = Executors.newFixedThreadPool(5);
    private final SimulationEventRepository simulationEventRepository;
    private SimulationEngine simulationEngine;

    @Override
    public void startSimulation(List<ServiceNode> nodes) {
        executorService.submit(() -> simulationEngine.execute(nodes));
    }

    @Override
    public SimulationMetricsResponse getMetrics(String simulationId) {
        List<SimulationEventEntity> events = simulationEventRepository.findBySimulationRunIdOrderByTimestampAsc(simulationId);

        int total = events.size();
        int success = 0;
        int failed = 0;
        int retry = 0;
        int circuitOpen = 0;

        for (SimulationEventEntity event : events) {
            switch (event.getStatus()) {
                case SUCCESS -> success++;
                case FAILED -> failed++;
                case RETRY -> retry++;
                case CIRCUIT_OPEN -> circuitOpen++;
            }
        }

        double successRate = total == 0 ? 0 : (success * 100.0) / total;
        double failureRate = total == 0 ? 0 : (failed * 100.0) / total;
        long totalDelay = events.stream().mapToLong(SimulationEventEntity::getDelay).sum();
        double avgLatency = total == 0 ? 0 : totalDelay / (double) total;

        return SimulationMetricsResponse.builder()
                .totalEvents(total)
                .successCount(success)
                .failureCount(failed)
                .retryCount(retry)
                .circuitOpenCount(circuitOpen)
                .successRate(successRate)
                .failureRate(failureRate)
                .avgLatency(avgLatency)
                .build();
    }
}
