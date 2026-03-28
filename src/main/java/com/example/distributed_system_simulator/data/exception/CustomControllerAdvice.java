package com.example.distributed_system_simulator.data.exception;

import com.example.distributed_system_simulator.data.dto.DefaultResponseDto;
import lombok.NonNull;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ControllerAdvice;
import org.springframework.web.bind.annotation.ExceptionHandler;

@ControllerAdvice
public class CustomControllerAdvice {

    @ExceptionHandler(AppInfoException.class)
    public ResponseEntity<@NonNull DefaultResponseDto> handleAppInfoException(AppInfoException e) {
        DefaultResponseDto response = new DefaultResponseDto(DefaultResponseDto.Status.FAILED, e.getMessage());
        return ResponseEntity.status(e.getHttpStatus()).body(response);
    }
}
