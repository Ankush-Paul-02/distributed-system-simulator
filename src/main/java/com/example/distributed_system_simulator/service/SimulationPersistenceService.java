package com.example.distributed_system_simulator.service;

import com.example.distributed_system_simulator.data.enums.SimulationStatus;
import com.example.distributed_system_simulator.data.model.SimulationRun;

public interface SimulationPersistenceService {

    SimulationRun createRun();

    void markCompleted(SimulationRun run);

    void markFailed(SimulationRun run);

    void saveEvent(SimulationRun run,
                   String service,
                   SimulationStatus status,
                   int retryCount,
                   long delay);
}
