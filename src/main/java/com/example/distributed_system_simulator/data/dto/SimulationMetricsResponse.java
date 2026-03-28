package com.example.distributed_system_simulator.data.dto;

import lombok.Builder;
import lombok.Data;

@Data
@Builder
public class SimulationMetricsResponse {

    private int totalEvents;
    private int successCount;
    private int failureCount;
    private int retryCount;
    private int circuitOpenCount;

    private double successRate;
    private double failureRate;
    private double avgLatency;
}
