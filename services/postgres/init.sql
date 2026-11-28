CREATE EXTENSION IF NOT EXISTS vector;

-- RAG knowledge base -------------------------------------------------------
CREATE TABLE documents (
    id          BIGSERIAL PRIMARY KEY,
    job_id      TEXT        NOT NULL UNIQUE,   -- idempotency key for at-least-once ingestion
    title       TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE chunks (
    id          BIGSERIAL PRIMARY KEY,
    document_id BIGINT      NOT NULL REFERENCES documents(id) ON DELETE CASCADE,
    chunk_index INT         NOT NULL,
    content     TEXT        NOT NULL,
    embedding_model TEXT    NOT NULL,          -- vectors from different models are not comparable
    embedding   vector(768) NOT NULL
);
CREATE INDEX chunks_document_idx ON chunks (document_id);
-- Approximate nearest-neighbour index: O(log n) search instead of a full scan.
CREATE INDEX chunks_embedding_hnsw ON chunks USING hnsw (embedding vector_cosine_ops);

-- L2 semantic response cache -------------------------------------------------
CREATE TABLE semantic_cache (
    id          BIGSERIAL PRIMARY KEY,
    model       TEXT        NOT NULL,
    max_tokens  INT         NOT NULL,
    prompt      TEXT        NOT NULL,
    response    JSONB       NOT NULL,
    embedding_model TEXT    NOT NULL,
    embedding   vector(768) NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX semantic_cache_hnsw ON semantic_cache USING hnsw (embedding vector_cosine_ops);
