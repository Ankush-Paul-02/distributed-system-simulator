package com.example.distributed_system_simulator.service.impl;

import com.example.distributed_system_simulator.data.enums.SimulationStatus;
import com.example.distributed_system_simulator.data.enums.Status;
import com.example.distributed_system_simulator.data.model.SimulationEventEntity;
import com.example.distributed_system_simulator.data.model.SimulationRun;
import com.example.distributed_system_simulator.repository.SimulationEventRepository;
import com.example.distributed_system_simulator.repository.SimulationRunRepository;
import com.example.distributed_system_simulator.service.SimulationPersistenceService;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;

@Service
@RequiredArgsConstructor
public class SimulationPersistenceServiceImpl implements SimulationPersistenceService {

    private final SimulationRunRepository simulationRunRepository;
    private final SimulationEventRepository simulationEventRepository;

    @Override
    public SimulationRun createRun() {
        return simulationRunRepository.save(new SimulationRun());
    }

    @Override
    public void markCompleted(SimulationRun run) {
        run.setStatus(Status.COMPLETED);
        run.setEndedAt(java.time.LocalDateTime.now());
        simulationRunRepository.save(run);
    }

    @Override
    public void markFailed(SimulationRun run) {
        run.setStatus(Status.FAILED);
        run.setEndedAt(java.time.LocalDateTime.now());
        simulationRunRepository.save(run);
    }

    @Override
    public void saveEvent(SimulationRun run,
                          String service,
                          SimulationStatus status,
                          int retryCount,
                          long delay) {
        SimulationEventEntity event = SimulationEventEntity.builder()
                .simulationRun(run)
                .service(service)
                .status(status)
                .delay(delay)
                .retryCount(retryCount)
                .timestamp(LocalDateTime.now())
                .build();

        simulationEventRepository.save(event);
    }
}
