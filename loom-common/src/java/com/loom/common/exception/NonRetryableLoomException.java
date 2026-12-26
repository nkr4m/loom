package com.loom.common.exception;

public class NonRetryableLoomException extends LoomException {

    public NonRetryableLoomException(String message) {
        super(message);
    }

    public NonRetryableLoomException(String message, Throwable cause) {
        super(message, cause);
    }
}