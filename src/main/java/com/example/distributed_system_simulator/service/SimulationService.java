package com.example.distributed_system_simulator.service;

import com.example.distributed_system_simulator.engine.SimulationEngine;
import com.example.distributed_system_simulator.model.ServiceNode;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
public class SimulationService {

    @Autowired
    private SimulationEngine simulationEngine;

    private final ExecutorService executorService = Executors.newFixedThreadPool(5);

    public void startSimulation(List<ServiceNode> nodes) {
        executorService.submit(() -> simulationEngine.execute(nodes));
    }
}
