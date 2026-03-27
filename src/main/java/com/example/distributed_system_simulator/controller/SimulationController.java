package com.example.distributed_system_simulator.controller;

import com.example.distributed_system_simulator.model.SimulationRequest;
import com.example.distributed_system_simulator.service.SimulationReplayService;
import com.example.distributed_system_simulator.service.SimulationService;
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


    @PostMapping("/start")
    public ResponseEntity<@NonNull String> simulate(@RequestBody SimulationRequest request) {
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
}
