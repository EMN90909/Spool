-- SPDX-License-Identifier: MIT OR Apache-2.0
INSERT INTO spool_workflows
    (tenant_id, workflow_id, effect_key, state, due_at_ms, retry_at_ms, timeout_ms, max_attempts)
VALUES (7, 501, 88, 0, 0, 0, 1000, 3), (7, 502, 89, 0, 0, 0, 1000, 3);

DO $$
DECLARE claim RECORD;
BEGIN
    SELECT * INTO claim FROM spool_claim_workflow(7, 9001, 0, 1000);
    IF claim.workflow_id IS NULL THEN RAISE EXCEPTION 'claim failed'; END IF;
    IF NOT spool_reserve_effect(7, claim.workflow_id, claim.effect_key, 9001, claim.lease_generation) THEN
        RAISE EXCEPTION 'reserve failed';
    END IF;
    IF NOT spool_commit_effect(7, claim.workflow_id, claim.effect_key, 9001, claim.lease_generation, 1, 1) THEN
        RAISE EXCEPTION 'commit failed';
    END IF;
    IF spool_commit_effect(7, claim.workflow_id, claim.effect_key, 9001, claim.lease_generation, 2, 1) THEN
        RAISE EXCEPTION 'duplicate commit accepted';
    END IF;
END;
$$;

DO $$
DECLARE claim RECORD;
BEGIN
    SELECT * INTO claim FROM spool_claim_workflow(7, 9002, 0, 1000);
    IF claim.workflow_id IS NULL THEN RAISE EXCEPTION 'second claim failed'; END IF;
    IF spool_reserve_effect(7, claim.workflow_id, claim.effect_key, 9001, claim.lease_generation) THEN
        RAISE EXCEPTION 'stale lease reserved effect';
    END IF;
    PERFORM spool_recover_expired(2000);
END;
$$;

DO $$
DECLARE committed_count BIGINT;
BEGIN
    SELECT count(*) INTO committed_count FROM spool_workflows WHERE state = 4;
    IF committed_count <> 1 THEN RAISE EXCEPTION 'unexpected committed count: %', committed_count; END IF;
END;
$$;

TRUNCATE spool_wal_events, spool_effects, spool_workflows;
