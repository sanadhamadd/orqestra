-- Shared job data: one JSON object a job carries for every task, written once, never changed.
--
-- Additive: one new, append-only table. job_shared_data holds at most one object per
-- job, written in the job's own submission transaction, so a job never exists without
-- the shared data it was submitted with, and a claimed task's job either has its row
-- already or never will. A job without shared data has no row and behaves exactly as
-- before. No existing row, column, constraint or index changes, and no trigger here
-- reads tasks (DEC-036).
--
-- The size has one measure and one bound, both here. The measure is PostgreSQL's
-- rendering of the stored jsonb, the same expression as the stage barrier's result
-- bound (orqestra.persistence.stages.result_size('data'), pinned by a test); it is kept as a generated column so a reader learns
-- the size without detoasting the value. The bound is 1 MiB, provisional:
-- orqestra.domain.shared.MAX_SHARED_DATA_BYTES holds the same literal and a test pins
-- the two equal. Raising it is a new migration.
--
-- The only reference to an engine table is job_shared_data -> jobs, ON DELETE RESTRICT.
-- Adding it needs SHARE ROW EXCLUSIVE on jobs, the weakest mode that can: it conflicts
-- only with sessions writing jobs, not with plain readers. Like 0002 to 0008, the lock
-- is taken first and with NOWAIT, so the migration fails at once, changing nothing,
-- instead of waiting behind a writer. It never locks or alters tasks. The table is new
-- and empty, so the foreign key's check scans nothing.
--
-- Rollout: stop all application processes, apply this migration, then start only code
-- from this slice or later. A worker from before this slice does not know the table
-- and would run a task of a job with shared data without it: register kinds that
-- receive shared data only on workers from this slice or later.

DO $$
BEGIN
    LOCK TABLE jobs IN SHARE ROW EXCLUSIVE MODE NOWAIT;
EXCEPTION WHEN lock_not_available THEN
    RAISE EXCEPTION 'migration 0009 could not lock jobs because another session is writing it; '
        'stop application processes and end open transactions, then retry'
        USING ERRCODE = 'lock_not_available';
END
$$;

CREATE TABLE job_shared_data (
    job_id      uuid        NOT NULL,
    data        jsonb       NOT NULL,
    size_bytes  integer     GENERATED ALWAYS AS (octet_length((data)::jsonb::text)) STORED,
    recorded_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    CONSTRAINT job_shared_data_pkey PRIMARY KEY (job_id),
    CONSTRAINT job_shared_data_job_fk
        FOREIGN KEY (job_id) REFERENCES jobs (id) ON DELETE RESTRICT,
    CONSTRAINT job_shared_data_is_object CHECK (jsonb_typeof(data) = 'object'),
    CONSTRAINT job_shared_data_size CHECK (octet_length((data)::jsonb::text) <= 1048576)
);

-- 0005's append-only refusal, by table name: job_shared_data_immutable.
CREATE TRIGGER job_shared_data_immutable
    BEFORE UPDATE OR DELETE ON job_shared_data
    FOR EACH ROW EXECUTE FUNCTION provider_usage_refuse_change();
CREATE TRIGGER job_shared_data_immutable_truncate
    BEFORE TRUNCATE ON job_shared_data
    FOR EACH STATEMENT EXECUTE FUNCTION provider_usage_refuse_change();
