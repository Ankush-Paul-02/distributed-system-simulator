package com.example.distributed_system_simulator.data.dto;

import jakarta.validation.constraints.NotNull;
import lombok.Data;

@Data
public class ServiceNode {
    private Integer retries = 2;

    @NotNull(message = "Name is required!")
    private String name;

    @NotNull(message = "Latency is required!")
    private Integer latency;

    @NotNull(message = "Failure Rate is required!")
    private Double failureRate;
}