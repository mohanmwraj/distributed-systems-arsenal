package com.arsenal.agentic.config;

import com.arsenal.agentic.rag.HashingEmbeddingModel;

import org.springframework.ai.embedding.EmbeddingModel;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Offline embeddings for the {@code local} profile. Activated by
 * {@code arsenal.embedding.provider=local-hashing}; the same profile sets
 * {@code spring.ai.model.embedding.text=none} so the Vertex AI auto-configuration backs off.
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "arsenal.embedding.provider", havingValue = "local-hashing")
public class LocalEmbeddingConfiguration {

    @Bean
    EmbeddingModel hashingEmbeddingModel(@Value("${spring.ai.vectorstore.pgvector.dimensions:768}") int dimensions) {
        return new HashingEmbeddingModel(dimensions);
    }
}
