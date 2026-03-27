package com.example.distributed_system_simulator.model;

import lombok.Data;

import java.util.List;

@Data
public class SimulationRequest {
    private List<ServiceNode> services;
}
