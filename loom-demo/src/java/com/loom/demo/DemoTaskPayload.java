package com.loom.demo;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

public final class DemoTaskPayload {

    private static final ObjectMapper JSON = new ObjectMapper();

    private DemoTaskPayload() {
    }

    public static <T> T read(String payload, Class<T> type) {
        try {
            return JSON.readValue(payload, type);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid demo task payload for " + type.getSimpleName(), e);
        }
    }

    public static String write(Object payload) {
        try {
            return JSON.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialize demo task payload", e);
        }
    }

    public record Order(String orderId) {
        public Order {
            requireText(orderId, "orderId");
        }
    }

    public record Payment(String orderId, String paymentId) {
        public Payment {
            requireText(orderId, "orderId");
            requireText(paymentId, "paymentId");
        }
    }

    public record Item(String orderId, String sku, String warehouse, int quantity) {
        public Item {
            requireText(orderId, "orderId");
            requireText(sku, "sku");
            requireText(warehouse, "warehouse");
            if (quantity < 1) {
                throw new IllegalArgumentException("quantity must be positive");
            }
        }
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }
}
