-- =====================================================================================
-- V3: pgvector store for RAG, in the same Cloud SQL instance as the system of record.
--
-- Schema matches Spring AI's PgVectorStore (id uuid, content text, metadata json,
-- embedding vector(N)) with spring.ai.vectorstore.pgvector.initialize-schema=false, so the
-- application never runs DDL at startup. On Cloud SQL, CREATE EXTENSION requires the
-- cloudsqlsuperuser role: run migrations with a migration user, serve with an app user.
-- =====================================================================================

CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS hstore;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

CREATE TABLE IF NOT EXISTS vector_store (
    id        UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
    content   TEXT,
    metadata  JSON,
    embedding VECTOR(768)   -- Vertex AI text-embedding-005
);

-- HNSW: better recall/latency trade-off than IVFFlat and no training step, at the cost of
-- slower builds and more memory. Cosine ops match distance-type COSINE_DISTANCE.
CREATE INDEX IF NOT EXISTS vector_store_embedding_hnsw
    ON vector_store USING hnsw (embedding vector_cosine_ops);

-- Ingestion deletes stale chunks with "source == X AND generation != G"; this expression index
-- keeps that lookup an index scan instead of a sequential scan over every chunk.
CREATE INDEX IF NOT EXISTS vector_store_source_idx
    ON vector_store ((metadata::jsonb ->> 'source'));
