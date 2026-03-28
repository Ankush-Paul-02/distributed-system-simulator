package com.example.distributed_system_simulator.data.model;

import com.example.distributed_system_simulator.data.enums.Status;
import jakarta.persistence.*;
import lombok.*;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Data
@Entity
@NoArgsConstructor
@Table(name = "simulation_runs")
public class SimulationRun {

    @Id
    private String id;

    private LocalDateTime startedAt;
    private LocalDateTime endedAt;

    @Enumerated(EnumType.STRING)
    private Status status;

    @OneToMany(mappedBy = "simulationRun", cascade = CascadeType.ALL, orphanRemoval = true)
    private List<SimulationEventEntity> events = new ArrayList<>();

    @Column(columnDefinition = "TEXT")
    private String graphJson;

    @PrePersist
    public void prePersist() {
        this.id = UUID.randomUUID().toString();
        this.startedAt = LocalDateTime.now();
        this.status = Status.RUNNING;
    }
}
