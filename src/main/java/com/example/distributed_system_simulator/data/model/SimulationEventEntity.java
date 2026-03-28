package com.example.distributed_system_simulator.data.model;

import com.example.distributed_system_simulator.data.enums.SimulationStatus;
import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@Entity
@Builder
@AllArgsConstructor
@NoArgsConstructor
@Table(name = "simulation_events")
public class SimulationEventEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private String service;

    @Enumerated(EnumType.STRING)
    private SimulationStatus status;

    private long delay;

    private int retryCount;

    private LocalDateTime timestamp;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "simulation_id", nullable = false)
    private SimulationRun simulationRun;

    @PrePersist
    public void prePersist() {
        this.timestamp = LocalDateTime.now();
    }
}
