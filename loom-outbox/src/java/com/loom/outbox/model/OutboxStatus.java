package com.loom.outbox.model;

public enum OutboxStatus {
    PENDING,
    IN_FLIGHT,
    SENT,
    FAILED,
    DEAD
}