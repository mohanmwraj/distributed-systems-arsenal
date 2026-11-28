package com.arsenal.agentic.config;

import java.io.IOException;
import java.io.InputStream;

import com.arsenal.agentic.data.DocumentStore;
import com.arsenal.agentic.data.GcsDocumentStore;
import com.arsenal.agentic.data.ObjectNamePolicy;
import com.google.cloud.NoCredentials;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.BucketInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.core.io.Resource;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;
import org.springframework.util.StringUtils;

/**
 * Object storage wiring.
 *
 * <p>In GCP, {@code spring-cloud-gcp-starter-storage} auto-configures {@link Storage} from
 * Application Default Credentials (Workload Identity on GKE / Cloud Run). Locally, the
 * {@code emulatorStorage} bean points the same client at fake-gcs-server; because the
 * auto-configuration is {@code @ConditionalOnMissingBean}, defining it simply wins.
 */
@Configuration(proxyBeanMethods = false)
public class StorageConfiguration {

    private static final Logger log = LoggerFactory.getLogger(StorageConfiguration.class);

    @Bean
    @ConditionalOnProperty(name = "arsenal.storage.emulator-host")
    Storage emulatorStorage(ArsenalProperties properties,
            @Value("${spring.cloud.gcp.project-id:}") String projectId) {
        return StorageOptions.newBuilder()
                .setHost(properties.storage().emulatorHost())
                .setProjectId(StringUtils.hasText(projectId) ? projectId : "local-project")
                .setCredentials(NoCredentials.getInstance())
                .build()
                .getService();
    }

    @Bean
    DocumentStore documentStore(Storage storage, ArsenalProperties properties) {
        return new GcsDocumentStore(storage, properties.storage().bucket());
    }

    @Bean
    ObjectNamePolicy objectNamePolicy(ArsenalProperties properties) {
        return new ObjectNamePolicy(properties.tools().allowedDocumentPrefixes());
    }

    /** Local profile only: create the bucket and upload the sample documents in seed-docs/. */
    @Bean
    @Profile("local")
    ApplicationRunner localStorageBootstrap(Storage storage, ArsenalProperties properties) {
        return args -> {
            String bucket = properties.storage().bucket();
            if (storage.get(bucket) == null) {
                storage.create(BucketInfo.of(bucket));
                log.info("Created local bucket {}", bucket);
            }
            Resource[] seeds = new PathMatchingResourcePatternResolver().getResources("classpath:seed-docs/*.md");
            for (Resource seed : seeds) {
                String name = "docs/" + seed.getFilename();
                try (InputStream in = seed.getInputStream()) {
                    storage.create(BlobInfo.newBuilder(bucket, name).setContentType("text/markdown").build(),
                            in.readAllBytes());
                } catch (IOException e) {
                    throw new IllegalStateException("Could not upload seed document " + name, e);
                }
            }
            log.info("Uploaded {} seed documents to gs://{}/docs/", seeds.length, bucket);
        };
    }
}
