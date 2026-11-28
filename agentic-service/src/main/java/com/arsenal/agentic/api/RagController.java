package com.arsenal.agentic.api;

import com.arsenal.agentic.rag.DocumentIngestionService;
import com.arsenal.agentic.rag.DocumentIngestionService.IngestionReport;
import com.arsenal.agentic.rag.RagAnswer;
import com.arsenal.agentic.rag.RagOrchestrator;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/** Direct access to the RAG pipeline, bypassing the router (useful for evals and debugging). */
@RestController
@RequestMapping("/api/v1/rag")
public class RagController {

    public record IngestRequest(@NotBlank @Size(max = 512) String prefix) {
    }

    public record AskRequest(@NotBlank @Size(max = 8000) String question) {
    }

    private final DocumentIngestionService ingestion;
    private final RagOrchestrator rag;

    public RagController(DocumentIngestionService ingestion, RagOrchestrator rag) {
        this.ingestion = ingestion;
        this.rag = rag;
    }

    @PostMapping("/ingest")
    public IngestionReport ingest(@Valid @RequestBody IngestRequest request) {
        return ingestion.ingest(request.prefix());
    }

    @PostMapping("/ask")
    public RagAnswer ask(@Valid @RequestBody AskRequest request) {
        return rag.answer(request.question());
    }
}
