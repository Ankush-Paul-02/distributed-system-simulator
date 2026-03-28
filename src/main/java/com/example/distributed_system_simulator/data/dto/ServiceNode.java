package com.example.distributed_system_simulator.data.dto;

import lombok.Data;

@Data
public class ServiceNode {
    private Integer retries = 2;
    private String name;
    private Integer latency;
    private Double failureRate;
}