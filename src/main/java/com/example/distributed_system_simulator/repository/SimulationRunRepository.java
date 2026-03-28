package com.example.distributed_system_simulator.repository;

import com.example.distributed_system_simulator.data.model.SimulationRun;
import lombok.NonNull;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface SimulationRunRepository extends JpaRepository<@NonNull SimulationRun, @NonNull String> {
}
