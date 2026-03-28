package com.example.distributed_system_simulator.engine;

import com.example.distributed_system_simulator.data.dto.ServiceNode;
import com.example.distributed_system_simulator.data.dto.SimulationGraphRequest;
import com.fasterxml.jackson.core.JsonProcessingException;

import java.util.List;

public interface SimulationEngine {

    void execute(List<ServiceNode> nodes);

    void executeGraph(SimulationGraphRequest request) throws JsonProcessingException;
}
