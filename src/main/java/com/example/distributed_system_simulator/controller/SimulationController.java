package com.example.distributed_system_simulator.controller;

import com.example.distributed_system_simulator.data.dto.SimulationGraphRequest;
import com.example.distributed_system_simulator.data.dto.SimulationMetricsResponse;
import com.example.distributed_system_simulator.data.dto.SimulationRequest;
import com.example.distributed_system_simulator.engine.SimulationEngine;
import com.example.distributed_system_simulator.service.SimulationReplayService;
import com.example.distributed_system_simulator.service.SimulationService;
import com.fasterxml.jackson.core.JsonProcessingException;
import jakarta.validation.Valid;
import lombok.NonNull;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/simulate")
@RequiredArgsConstructor
public class SimulationController {

    private final SimulationService service;
    private final SimulationReplayService replayService;
    private final SimulationEngine simulationEngineImpl;


    @PostMapping("/start")
    public ResponseEntity<@NonNull String> simulate(@Valid @RequestBody SimulationRequest request) {
        if (request.getServices() == null || request.getServices().isEmpty()) {
            return ResponseEntity.badRequest().body("No services provided");
        }
        service.startSimulation(request.getServices());
        return ResponseEntity.ok("Simulation started...");
    }

    @PostMapping("/{id}/replay")
    public String replay(@PathVariable String id) {
        replayService.replay(id);
        return "Replay started for simulation: " + id;
    }

    @PostMapping("/{id}/graph-replay")
    public String replayDag(@PathVariable String id) {
        replayService.replayDag(id);
        return "Replay started for simulation: " + id;
    }

    @PostMapping("/graph")
    public ResponseEntity<@NonNull String> simulateGraph(@RequestBody SimulationGraphRequest request) throws JsonProcessingException {
        if (request.getNodes() == null || request.getNodes().isEmpty()) {
            return ResponseEntity.badRequest().body("No services provided");
        }
        simulationEngineImpl.executeGraph(request);
        return ResponseEntity.ok("Graph simulation started");
    }

    @GetMapping("/{id}/metrics")
    public SimulationMetricsResponse getMetrics(@PathVariable String id) {
        return service.getMetrics(id);
    }
}
