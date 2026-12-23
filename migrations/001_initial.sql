-- Needed to combine "=" and range overlap in chunk_task's exclusion constraint.
CREATE EXTENSION IF NOT EXISTS btree_gist;

-- One row per unique file.
CREATE TABLE document (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    sha256      text NOT NULL UNIQUE CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    file_uri    text NOT NULL,
    page_count  integer CHECK (page_count > 0),  -- null until the planner has counted
    doc_type    text NOT NULL DEFAULT 'invoice',
    status      text NOT NULL DEFAULT 'RECEIVED'
                CHECK (status IN ('RECEIVED', 'PROCESSING', 'ACCEPTED', 'NEEDS_REVIEW', 'FAILED')),
    error       text,
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- The work queue: one row per range of pages to send to a provider.
CREATE TABLE chunk_task (
    id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    document_id       uuid NOT NULL REFERENCES document (id),
    -- Set when this task re-sends only the pages that failed in another task.
    parent_task_id    bigint REFERENCES chunk_task (id),
    provider          text NOT NULL,
    operation         text NOT NULL,  -- e.g. 'parse', 'extract_basic', 'extract_advanced'
    schema_version    text NOT NULL,
    page_from         integer NOT NULL CHECK (page_from >= 1),
    page_to           integer NOT NULL,
    status            text NOT NULL DEFAULT 'PENDING'
                      CHECK (status IN ('PENDING', 'CLAIMED', 'SUBMITTED', 'POLLING', 'DONE', 'FAILED')),
    lease_owner       text,
    -- Goes up by one on every claim. Updates must match it, so a worker whose
    -- lease expired cannot change a task that someone else has reclaimed.
    lease_token       bigint NOT NULL DEFAULT 0,
    lease_expires_at  timestamptz,
    attempts          integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    -- moved forward for backoff
    next_attempt_at   timestamptz NOT NULL DEFAULT now(),  
    created_at        timestamptz NOT NULL DEFAULT now(),

    CHECK (page_to >= page_from),
    -- A task has a lease exactly while a worker is responsible for it.
    CHECK ((status IN ('CLAIMED', 'SUBMITTED', 'POLLING')) = (lease_owner IS NOT NULL)),
    -- If lease owner is null, then lease expires at timestamp HAS to be null too.
    CHECK ((lease_owner IS NULL) = (lease_expires_at IS NULL)),
    UNIQUE (document_id, provider, operation, schema_version, page_from, page_to),
    -- Stops a changed chunk size from planning (and paying for) the same page twice.
    CONSTRAINT chunk_task_no_page_overlap EXCLUDE USING gist (
        document_id WITH =,
        provider WITH =,
        operation WITH =,
        schema_version WITH =,
        int4range(page_from, page_to, '[]') WITH &&
    ) WHERE (parent_task_id IS NULL)
);

CREATE INDEX chunk_task_ready ON chunk_task (next_attempt_at, id) WHERE status = 'PENDING';
CREATE INDEX chunk_task_leased ON chunk_task (lease_expires_at)
    WHERE status IN ('CLAIMED', 'SUBMITTED', 'POLLING');

-- One row per provider job we try to create, written before the request is sent.
-- Re-sending the same request after a crash or timeout reuses the row and its key.
CREATE TABLE provider_attempt (
    id                uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    chunk_task_id     bigint NOT NULL REFERENCES chunk_task (id),
    provider          text NOT NULL,
    provider_job_id   text,
    idempotency_key   text NOT NULL,
    request_hash      text NOT NULL,
    state             text NOT NULL DEFAULT 'SUBMITTING'
                      CHECK (state IN ('SUBMITTING', 'SUBMITTED', 'COMPLETED', 'PARTIAL', 'FAILED')),
    raw_output_uri    text,
    -- Estimated cost held against the budget cap until the real cost is known.
    reserved_credits  numeric(12, 4) NOT NULL CHECK (reserved_credits >= 0),
    pages_billed      integer CHECK (pages_billed >= 0),
    cost_credits      numeric(12, 4) CHECK (cost_credits >= 0),
    latency_ms        integer CHECK (latency_ms >= 0),
    error             text,
    created_at        timestamptz NOT NULL DEFAULT now(),
    finished_at       timestamptz,

    UNIQUE (provider, idempotency_key),
    UNIQUE (provider, provider_job_id),
    CHECK (state IN ('SUBMITTING', 'FAILED') OR provider_job_id IS NOT NULL),
    CHECK ((state IN ('SUBMITTING', 'SUBMITTED')) = (finished_at IS NULL)),
    -- An attempt only finishes once its cost is known.
    CHECK (finished_at IS NULL OR (pages_billed IS NOT NULL AND cost_credits IS NOT NULL)),
    -- A result only counts once its raw output is safely stored.
    CHECK (state NOT IN ('COMPLETED', 'PARTIAL') OR raw_output_uri IS NOT NULL)
);

-- A task can never have two paid jobs in progress.
CREATE UNIQUE INDEX provider_attempt_one_open ON provider_attempt (chunk_task_id)
    WHERE state IN ('SUBMITTING', 'SUBMITTED');
CREATE INDEX provider_attempt_by_task ON provider_attempt (chunk_task_id);

-- The stitched result for one document, provider, operation and schema version.
CREATE TABLE extraction_result (
    id                 bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    document_id        uuid NOT NULL REFERENCES document (id),
    provider           text NOT NULL,
    operation          text NOT NULL,
    schema_version     text NOT NULL,
    result_json        jsonb NOT NULL,
    confidence_json    jsonb NOT NULL,
    validation_status  text NOT NULL DEFAULT 'PENDING'
                       CHECK (validation_status IN ('PENDING', 'PASSED', 'NEEDS_REVIEW')),
    created_at         timestamptz NOT NULL DEFAULT now(),

    UNIQUE (document_id, provider, operation, schema_version),
    UNIQUE (id, document_id)  -- target of review_item's foreign key
);

-- One row per failed check. Corrections are stored here; result_json keeps the original.
CREATE TABLE review_item (
    id                    bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    document_id           uuid NOT NULL,
    extraction_result_id  bigint NOT NULL,
    field                 text NOT NULL,
    reason                text NOT NULL,
    resolved_by           text,
    resolved_value        jsonb,
    resolved_at           timestamptz,
    created_at            timestamptz NOT NULL DEFAULT now(),

    FOREIGN KEY (extraction_result_id, document_id) REFERENCES extraction_result (id, document_id),
    UNIQUE (extraction_result_id, field, reason),  -- re-running the validator adds nothing
    CHECK ((resolved_by IS NULL) = (resolved_at IS NULL)),
    CHECK (resolved_value IS NULL OR resolved_by IS NOT NULL)
);

CREATE INDEX review_item_open ON review_item (created_at) WHERE resolved_at IS NULL;

-- Empty in phase 1; the phase 2 benchmark scores results against it.
CREATE TABLE ground_truth (
    document_id  uuid NOT NULL REFERENCES document (id),
    field        text NOT NULL,
    value        jsonb NOT NULL,
    PRIMARY KEY (document_id, field)
);
