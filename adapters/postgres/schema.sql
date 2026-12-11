-- SPDX-License-Identifier: MIT OR Apache-2.0
-- PostgreSQL 14+ durable Spool adapter schema.
-- All state transitions below are transactional. The unique effect key is the
-- idempotency boundary: a committed effect can never be reserved twice.

CREATE TABLE IF NOT EXISTS spool_workflows (
    tenant_id              BIGINT NOT NULL CHECK (tenant_id > 0),
    workflow_id            BIGINT NOT NULL CHECK (workflow_id > 0),
    effect_key             BIGINT NOT NULL CHECK (effect_key > 0),
    state                  SMALLINT NOT NULL CHECK (state BETWEEN 0 AND 7),
    due_at_ms              BIGINT NOT NULL,
    retry_at_ms            BIGINT NOT NULL,
    timeout_ms             BIGINT NOT NULL CHECK (timeout_ms > 0),
    attempts               INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts           INTEGER NOT NULL CHECK (max_attempts > 0),
    lease_token            BIGINT NOT NULL DEFAULT 0 CHECK (lease_token >= 0),
    lease_generation       BIGINT NOT NULL DEFAULT 0 CHECK (lease_generation >= 0),
    lease_expires_at_ms    BIGINT NOT NULL DEFAULT 0,
    effect_state           SMALLINT NOT NULL DEFAULT 0 CHECK (effect_state BETWEEN 0 AND 2),
    commit_sequence        BIGINT NOT NULL DEFAULT 0 CHECK (commit_sequence >= 0),
    last_error             BIGINT NOT NULL DEFAULT 0,
    metered_units          BIGINT NOT NULL DEFAULT 0 CHECK (metered_units >= 0),
    created_at             TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant_id, workflow_id),
    UNIQUE (tenant_id, workflow_id, effect_key)
);

CREATE INDEX IF NOT EXISTS spool_workflows_ready_idx
    ON spool_workflows (retry_at_ms, tenant_id, workflow_id)
    WHERE state IN (0, 1, 3, 7);

CREATE TABLE IF NOT EXISTS spool_effects (
    tenant_id              BIGINT NOT NULL CHECK (tenant_id > 0),
    effect_key             BIGINT NOT NULL CHECK (effect_key > 0),
    workflow_id            BIGINT NOT NULL,
    status                 SMALLINT NOT NULL CHECK (status IN (1, 2)),
    lease_token            BIGINT NOT NULL CHECK (lease_token > 0),
    lease_generation       BIGINT NOT NULL CHECK (lease_generation > 0),
    commit_sequence        BIGINT NOT NULL DEFAULT 0 CHECK (commit_sequence >= 0),
    created_at             TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    committed_at           TIMESTAMPTZ,
    PRIMARY KEY (tenant_id, effect_key),
    UNIQUE (tenant_id, workflow_id, effect_key),
    FOREIGN KEY (tenant_id, workflow_id, effect_key)
        REFERENCES spool_workflows (tenant_id, workflow_id, effect_key)
);

CREATE TABLE IF NOT EXISTS spool_wal_events (
    sequence               BIGSERIAL PRIMARY KEY,
    tenant_id              BIGINT NOT NULL CHECK (tenant_id > 0),
    workflow_id            BIGINT NOT NULL CHECK (workflow_id > 0),
    effect_key             BIGINT NOT NULL CHECK (effect_key > 0),
    record_kind            SMALLINT NOT NULL CHECK (record_kind IN (1, 2, 3)),
    lease_token            BIGINT NOT NULL CHECK (lease_token > 0),
    lease_generation       BIGINT NOT NULL CHECK (lease_generation > 0),
    commit_sequence        BIGINT NOT NULL DEFAULT 0 CHECK (commit_sequence >= 0),
    committed_at           TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (tenant_id, workflow_id, effect_key, record_kind, lease_generation, commit_sequence)
);

CREATE UNIQUE INDEX IF NOT EXISTS spool_wal_committed_effect_idx
    ON spool_wal_events (tenant_id, workflow_id, effect_key)
    WHERE record_kind = 2;

CREATE OR REPLACE FUNCTION spool_claim_workflow(
    p_tenant_id BIGINT,
    p_lease_token BIGINT,
    p_now_ms BIGINT,
    p_lease_timeout_ms BIGINT
) RETURNS TABLE (workflow_id BIGINT, effect_key BIGINT, lease_generation BIGINT)
LANGUAGE plpgsql AS $$
BEGIN
    IF p_tenant_id <= 0 OR p_lease_token <= 0 OR p_lease_timeout_ms <= 0 THEN
        RETURN;
    END IF;
    RETURN QUERY
    WITH candidate AS (
        SELECT w.tenant_id, w.workflow_id
        FROM spool_workflows AS w
        WHERE w.tenant_id = p_tenant_id
          AND w.state IN (0, 1, 3, 7)
          AND w.retry_at_ms <= p_now_ms
          AND (w.lease_expires_at_ms <= p_now_ms OR w.lease_token = 0)
        ORDER BY w.retry_at_ms, w.workflow_id
        FOR UPDATE SKIP LOCKED
        LIMIT 1
    )
    UPDATE spool_workflows AS w
       SET state = 2,
           attempts = w.attempts + 1,
           lease_token = p_lease_token,
           lease_generation = w.lease_generation + 1,
           lease_expires_at_ms = p_now_ms + p_lease_timeout_ms,
           updated_at = clock_timestamp()
      FROM candidate AS c
     WHERE w.tenant_id = c.tenant_id AND w.workflow_id = c.workflow_id
    RETURNING w.workflow_id, w.effect_key, w.lease_generation;
END;
$$;

CREATE OR REPLACE FUNCTION spool_reserve_effect(
    p_tenant_id BIGINT,
    p_workflow_id BIGINT,
    p_effect_key BIGINT,
    p_lease_token BIGINT,
    p_lease_generation BIGINT
) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE inserted_count INTEGER;
BEGIN
    PERFORM 1 FROM spool_workflows
     WHERE tenant_id = p_tenant_id AND workflow_id = p_workflow_id
       AND effect_key = p_effect_key AND state = 2
       AND lease_token = p_lease_token AND lease_generation = p_lease_generation
     FOR UPDATE;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    INSERT INTO spool_effects
        (tenant_id, effect_key, workflow_id, status, lease_token, lease_generation)
    VALUES
        (p_tenant_id, p_effect_key, p_workflow_id, 1, p_lease_token, p_lease_generation)
    ON CONFLICT (tenant_id, effect_key) DO NOTHING;
    GET DIAGNOSTICS inserted_count = ROW_COUNT;
    IF inserted_count = 0 THEN RETURN FALSE; END IF;
    INSERT INTO spool_wal_events
        (tenant_id, workflow_id, effect_key, record_kind, lease_token, lease_generation)
    VALUES (p_tenant_id, p_workflow_id, p_effect_key, 1, p_lease_token, p_lease_generation)
    ON CONFLICT DO NOTHING;
    RETURN TRUE;
END;
$$;

CREATE OR REPLACE FUNCTION spool_commit_effect(
    p_tenant_id BIGINT,
    p_workflow_id BIGINT,
    p_effect_key BIGINT,
    p_lease_token BIGINT,
    p_lease_generation BIGINT,
    p_commit_sequence BIGINT,
    p_now_ms BIGINT
) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE updated_count INTEGER;
BEGIN
    IF p_commit_sequence <= 0 THEN RETURN FALSE; END IF;
    PERFORM 1 FROM spool_workflows
     WHERE tenant_id = p_tenant_id AND workflow_id = p_workflow_id
       AND effect_key = p_effect_key AND state = 2
       AND lease_token = p_lease_token AND lease_generation = p_lease_generation
       AND lease_expires_at_ms > p_now_ms
     FOR UPDATE;
    IF NOT FOUND THEN RETURN FALSE; END IF;
    UPDATE spool_effects
       SET status = 2, commit_sequence = p_commit_sequence, committed_at = clock_timestamp()
     WHERE tenant_id = p_tenant_id AND effect_key = p_effect_key
       AND workflow_id = p_workflow_id AND status = 1
       AND lease_token = p_lease_token AND lease_generation = p_lease_generation;
    GET DIAGNOSTICS updated_count = ROW_COUNT;
    IF updated_count = 0 THEN RETURN FALSE; END IF;
    INSERT INTO spool_wal_events
        (tenant_id, workflow_id, effect_key, record_kind, lease_token, lease_generation, commit_sequence)
    VALUES (p_tenant_id, p_workflow_id, p_effect_key, 2, p_lease_token, p_lease_generation, p_commit_sequence)
    ON CONFLICT DO NOTHING;
    UPDATE spool_workflows
       SET state = 4, effect_state = 2, commit_sequence = p_commit_sequence,
           lease_token = 0, lease_expires_at_ms = 0, updated_at = clock_timestamp()
     WHERE tenant_id = p_tenant_id AND workflow_id = p_workflow_id
       AND state = 2 AND lease_token = p_lease_token
       AND lease_generation = p_lease_generation AND lease_expires_at_ms > p_now_ms;
    RETURN TRUE;
END;
$$;

CREATE OR REPLACE FUNCTION spool_recover_expired(p_now_ms BIGINT)
RETURNS BIGINT LANGUAGE plpgsql AS $$
DECLARE recovered BIGINT;
BEGIN
    DELETE FROM spool_effects AS e
     USING spool_workflows AS w
     WHERE e.tenant_id = w.tenant_id AND e.workflow_id = w.workflow_id
       AND e.effect_key = w.effect_key AND e.status = 1
       AND w.state = 2 AND w.lease_expires_at_ms <= p_now_ms;
    UPDATE spool_workflows
       SET state = CASE WHEN attempts >= max_attempts THEN 5 ELSE 3 END,
           retry_at_ms = p_now_ms, lease_token = 0, lease_expires_at_ms = 0,
           effect_state = 0, updated_at = clock_timestamp()
     WHERE state = 2 AND lease_expires_at_ms <= p_now_ms AND effect_state <> 2;
    GET DIAGNOSTICS recovered = ROW_COUNT;
    RETURN recovered;
END;
$$;
