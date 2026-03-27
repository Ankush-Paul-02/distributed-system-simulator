package com.example.distributed_system_simulator.service;

import com.example.distributed_system_simulator.model.SimulationEvent;
import com.example.distributed_system_simulator.model.SimulationEventEntity;
import com.example.distributed_system_simulator.repository.SimulationEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class SimulationReplayService {

    private final SimulationEventRepository eventRepository;
    private final SimpMessagingTemplate messagingTemplate;

    public void replay(String simulationId) {

        List<SimulationEventEntity> events =
                eventRepository.findBySimulationRunIdOrderByTimestampAsc(simulationId);

        log.info("Replaying {} events...", events.size());

        for (SimulationEventEntity event : events) {

            SimulationEvent dto = new SimulationEvent(
                    event.getService(),
                    event.getStatus().name(),
                    event.getDelay(),
                    event.getTimestamp().atZone(java.time.ZoneId.systemDefault()).toInstant().toEpochMilli(),
                    event.getRetryCount()
            );

            log.info("{} → {}{}",
                    dto.getService(),
                    dto.getStatus(),
                    dto.getStatus().equals("RETRY") ? "_" + dto.getRetryCount() : ""
            );

            messagingTemplate.convertAndSend("/topic/simulation", dto);

            try {
                Thread.sleep(event.getDelay());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}