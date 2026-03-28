package com.example.distributed_system_simulator.repository;

import com.example.distributed_system_simulator.data.model.SimulationEventEntity;
import lombok.NonNull;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface SimulationEventRepository extends JpaRepository<@NonNull SimulationEventEntity, @NonNull Long> {

    List<SimulationEventEntity> findBySimulationRunIdOrderByTimestampAsc(String id);
}
