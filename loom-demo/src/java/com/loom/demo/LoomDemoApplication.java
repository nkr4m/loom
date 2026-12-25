package com.loom.demo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@SpringBootApplication(scanBasePackages = {"com.loom.saga", "com.loom.demo"})
@EntityScan(basePackages = "com.loom.saga.model")
@EnableJpaRepositories(basePackages = "com.loom.saga.repository")
public class LoomDemoApplication {

    public static void main(String[] args) {
        SpringApplication.run(LoomDemoApplication.class, args);
    }
}