package com.example.distributed_system_simulator.service;

public interface SimulationReplayService {
    void replay(String simulationId);

    void replayDag(String simulationId);
}