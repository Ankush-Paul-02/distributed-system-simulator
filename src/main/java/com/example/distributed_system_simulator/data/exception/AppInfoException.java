package com.example.distributed_system_simulator.data.exception;

import lombok.Getter;
import org.springframework.http.HttpStatus;

@Getter
public class AppInfoException extends RuntimeException {
    private final HttpStatus httpStatus;

    public AppInfoException(String message, HttpStatus httpStatus) {
        super(message);
        this.httpStatus = httpStatus;
    }
}
