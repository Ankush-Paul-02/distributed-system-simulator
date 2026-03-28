package com.example.distributed_system_simulator.data.dto;

import lombok.Data;

import java.util.List;

@Data
public class SimulationRequest {
    private List<ServiceNode> services;
}
