package com.arsenal.agentic.api;

import java.net.URI;
import java.util.UUID;

import com.arsenal.agentic.synthetic.BatchResult;
import com.arsenal.agentic.synthetic.GenerationJob;
import com.arsenal.agentic.synthetic.GenerationSpec;
import com.arsenal.agentic.synthetic.SyntheticDataGenerator;
import jakarta.validation.Valid;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriComponentsBuilder;

/**
 * Small datasets come back synchronously; large ones use the async job pattern
 * ({@code 202 Accepted} + {@code Location}, then poll), so no HTTP request is held open for
 * minutes and no load balancer timeout can kill a half-written dataset.
 */
@RestController
@RequestMapping("/api/v1/synthetic")
public class SyntheticDataController {

    private final SyntheticDataGenerator generator;

    public SyntheticDataController(SyntheticDataGenerator generator) {
        this.generator = generator;
    }

    @PostMapping("/batches")
    public BatchResult generate(@Valid @RequestBody GenerationSpec spec) {
        return generator.generate(spec);
    }

    @PostMapping("/jobs")
    public ResponseEntity<GenerationJob.Snapshot> submit(@Valid @RequestBody GenerationSpec spec,
            UriComponentsBuilder uris) {
        GenerationJob.Snapshot job = generator.submit(spec);
        URI location = uris.path("/api/v1/synthetic/jobs/{id}").buildAndExpand(job.id()).toUri();
        return ResponseEntity.accepted().location(location).body(job);
    }

    @GetMapping("/jobs/{id}")
    public GenerationJob.Snapshot get(@PathVariable UUID id) {
        return generator.get(id);
    }

    @DeleteMapping("/jobs/{id}")
    public GenerationJob.Snapshot cancel(@PathVariable UUID id) {
        return generator.cancel(id);
    }
}
