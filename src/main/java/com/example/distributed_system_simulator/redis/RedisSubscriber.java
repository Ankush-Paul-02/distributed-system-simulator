package com.example.distributed_system_simulator.redis;

import com.example.distributed_system_simulator.data.dto.SimulationEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.messaging.simp.SimpMessagingTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class RedisSubscriber {

    private final SimpMessagingTemplate messagingTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public RedisSubscriber(SimpMessagingTemplate messagingTemplate) {
        this.messagingTemplate = messagingTemplate;
    }

    public void handle(String message) {
        try {
            SimulationEvent event = objectMapper.readValue(message, SimulationEvent.class);
            log.info("{} → {}", event.getService(), event.getStatus());
            messagingTemplate.convertAndSend("/topic/simulation", event);
        } catch (Exception e) {
            log.error("Error processing Redis message", e);
        }
    }
}