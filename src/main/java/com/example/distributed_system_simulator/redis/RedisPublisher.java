package com.example.distributed_system_simulator.redis;

import com.example.distributed_system_simulator.data.dto.SimulationEvent;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

@Service
public class RedisPublisher {

    private final RedisTemplate<String, SimulationEvent> redisTemplate;

    public RedisPublisher(RedisTemplate<String, SimulationEvent> redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public void publish(SimulationEvent event) {
        redisTemplate.convertAndSend("simulation-events", event);
    }
}