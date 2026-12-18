CREATE EXTENSION IF NOT EXISTS vector;
CREATE SCHEMA IF NOT EXISTS domain;

CREATE TABLE IF NOT EXISTS knowledge_chunks (
    id BIGSERIAL PRIMARY KEY,
    document_id TEXT NOT NULL,
    version INT NOT NULL,
    chunk_id INT NOT NULL,
    title TEXT NOT NULL,
    text TEXT NOT NULL,
    scope TEXT NOT NULL,
    tenant_id TEXT,
    status TEXT NOT NULL,
    source_kind TEXT NOT NULL,
    is_current BOOLEAN NOT NULL DEFAULT TRUE,
    embedding vector({DIM}),
    embedding_model TEXT NOT NULL,
    indexed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (document_id, version, chunk_id)
);

CREATE TABLE IF NOT EXISTS dialogs (
    dialog_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS agent_requests (
    request_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    dialog_id TEXT NOT NULL REFERENCES dialogs (dialog_id),
    user_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    state TEXT NOT NULL,
    error TEXT,
    revision TEXT NOT NULL,
    config_name TEXT NOT NULL,
    text TEXT,
    sources JSONB,
    tools JSONB,
    proposal JSONB,
    ttft_ms INT,
    duration_ms INT,
    trace JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    UNIQUE (dialog_id, kind, idempotency_key)
);

CREATE TABLE IF NOT EXISTS messages (
    id BIGSERIAL PRIMARY KEY,
    dialog_id TEXT NOT NULL REFERENCES dialogs (dialog_id),
    role TEXT NOT NULL,
    text TEXT NOT NULL,
    request_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS memory_facts (
    fact_id BIGSERIAL PRIMARY KEY,
    owner_user_id TEXT NOT NULL,
    key TEXT NOT NULL,
    value TEXT NOT NULL,
    version INT NOT NULL DEFAULT 1,
    deleted_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (owner_user_id, key)
);

CREATE TABLE IF NOT EXISTS memory_index (
    fact_id BIGINT NOT NULL,
    version INT NOT NULL,
    owner_user_id TEXT NOT NULL,
    embedding vector({DIM}),
    PRIMARY KEY (fact_id, version)
);

CREATE TABLE IF NOT EXISTS proposals (
    proposal_id TEXT PRIMARY KEY,
    dialog_id TEXT NOT NULL REFERENCES dialogs (dialog_id),
    user_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    payload JSONB NOT NULL,
    status TEXT NOT NULL,
    ticket_id TEXT,
    request_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS proposal_pending ON proposals (dialog_id) WHERE status = 'pending';

CREATE TABLE IF NOT EXISTS confirmations (
    proposal_id TEXT NOT NULL REFERENCES proposals (proposal_id),
    idempotency_key TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    ticket_id TEXT,
    request_id TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (proposal_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS faults (
    name TEXT PRIMARY KEY,
    armed BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS domain.accounts (
    tenant_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    plan TEXT NOT NULL,
    region TEXT NOT NULL,
    storage_used_gib INT NOT NULL,
    storage_limit_gib INT NOT NULL
);

CREATE TABLE IF NOT EXISTS domain.statuses (
    service_id TEXT NOT NULL,
    region TEXT NOT NULL,
    status TEXT NOT NULL,
    incident_id TEXT,
    description TEXT NOT NULL,
    PRIMARY KEY (service_id, region)
);

CREATE TABLE IF NOT EXISTS domain.tickets (
    ticket_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    user_id TEXT NOT NULL,
    service_id TEXT NOT NULL,
    subject TEXT NOT NULL,
    description TEXT NOT NULL,
    priority TEXT NOT NULL,
    status TEXT NOT NULL,
    write_key TEXT,
    fingerprint TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS tickets_write_key ON domain.tickets (tenant_id, user_id, write_key) WHERE write_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS domain.faults (
    name TEXT PRIMARY KEY,
    armed BOOLEAN NOT NULL DEFAULT FALSE
);
