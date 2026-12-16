-- Routing policy, caps and reporting: the routing policy a job was submitted with.
--
-- Additive: one new, append-only table. job_routing_policies holds at most one policy
-- per job, written in the job's own submission transaction (P2-5), so a job never
-- exists without the policy it was submitted with. policy is the canonical policy
-- document (orqestra.calls.route_policy), compared by jsonb equality on an idempotent
-- resubmission; policy_sha256 is a label over its canonical text, never the comparison.
-- A job without a policy has no row and behaves exactly as before. No existing row,
-- column, constraint or index changes, and no trigger here reads tasks (DEC-036).
--
-- The only reference to an engine table is job_routing_policies -> jobs, ON DELETE
-- RESTRICT. Adding it needs SHARE ROW EXCLUSIVE on jobs, the weakest mode that can:
-- it conflicts only with sessions writing jobs, not with plain readers. Like 0002 to
-- 0007, the lock is taken first and with NOWAIT, so the migration fails at once,
-- changing nothing, instead of waiting behind a writer. It never locks or alters tasks.
--
-- Rollout: stop workers, apply this migration, then start workers on code from this
-- slice or later. A worker's startup check requires the database's migration history
-- to match its code exactly (DEC-051), so code that does not match refuses to start.
-- A worker already running from before this slice is not stopped by that check: it
-- would serve a policy job's task with its own cap. The ledger still records every
-- call, and the budget check reports a stored bound that was passed as exceeded.

DO $$
BEGIN
    LOCK TABLE jobs IN SHARE ROW EXCLUSIVE MODE NOWAIT;
EXCEPTION WHEN lock_not_available THEN
    RAISE EXCEPTION 'migration 0008 could not lock jobs because another session is writing it; '
        'stop application processes and end open transactions, then retry'
        USING ERRCODE = 'lock_not_available';
END
$$;

CREATE TABLE job_routing_policies (
    job_id          uuid        NOT NULL,
    policy          jsonb       NOT NULL,
    policy_sha256   text        NOT NULL,
    recorded_at     timestamptz NOT NULL DEFAULT statement_timestamp(),
    CONSTRAINT job_routing_policies_pkey PRIMARY KEY (job_id),
    CONSTRAINT job_routing_policies_job_fk
        FOREIGN KEY (job_id) REFERENCES jobs (id) ON DELETE RESTRICT,
    CONSTRAINT job_routing_policies_policy_object CHECK (jsonb_typeof(policy) = 'object'),
    CONSTRAINT job_routing_policies_policy_sha256_shape
        CHECK (policy_sha256 ~ '^[0-9a-f]{64}$')
);

-- 0005's append-only refusal, by table name.
CREATE TRIGGER job_routing_policies_immutable
    BEFORE UPDATE OR DELETE ON job_routing_policies
    FOR EACH ROW EXECUTE FUNCTION provider_usage_refuse_change();
CREATE TRIGGER job_routing_policies_immutable_truncate
    BEFORE TRUNCATE ON job_routing_policies
    FOR EACH STATEMENT EXECUTE FUNCTION provider_usage_refuse_change();
