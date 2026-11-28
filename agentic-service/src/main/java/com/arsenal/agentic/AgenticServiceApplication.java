package com.arsenal.agentic;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * Phase 1 of distributed-system-arsenal: an agentic service where Claude routes each request
 * to the right capability (RAG, MCP tools over Cloud SQL / GCS, or direct reasoning), plus a
 * synthetic-data pipeline built to absorb heavy concurrent load.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class AgenticServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(AgenticServiceApplication.class, args);
    }
}
