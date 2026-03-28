package com.example.distributed_system_simulator.service;

import com.example.distributed_system_simulator.data.dto.ServiceNode;
import com.example.distributed_system_simulator.data.dto.SimulationMetricsResponse;

import java.util.List;

public interface SimulationService {
    void startSimulation(List<ServiceNode> nodes);

    SimulationMetricsResponse getMetrics(String simulationId);
}
